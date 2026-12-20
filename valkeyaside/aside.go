package valkeyaside

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/valkey-io/valkey-go"
)

type ClientOption struct {
	// ClientBuilder can be used to modify valkey.Client used by Locker
	ClientBuilder func(option valkey.ClientOption) (valkey.Client, error)
	ClientOption  valkey.ClientOption
	ClientTTL     time.Duration // TTL for the client marker, refreshed every 1/2 TTL. Defaults to 10s. The marker allows other clients to know if this client is still alive.
	// UseLuaLock acquires placeholder locks with a Lua script instead of SET NX GET PX.
	// Note: on servers without Lua, setkey (and acquireLock when UseLuaLock is true) still
	// fails with a scripting error; delkey falls back to WATCH/MULTI/DEL/EXEC so placeholders
	// are not stranded and stale-placeholder cleanup does not loop.
	UseLuaLock bool
}

type CacheAsideClient interface {
	Get(ctx context.Context, ttl time.Duration, key string, fn func(ctx context.Context, key string) (val string, err error)) (val string, err error)
	Del(ctx context.Context, key string) error
	Client() valkey.Client
	Close()
}

func NewClient(option ClientOption) (cc CacheAsideClient, err error) {
	if option.ClientTTL <= 0 {
		option.ClientTTL = 10 * time.Second
	}
	semSize := option.ClientOption.BlockingPoolSize
	if semSize <= 0 {
		semSize = valkey.DefaultPoolSize
	}
	ca := &Client{
		waits:      make(map[string]chan struct{}),
		flights:    make(map[string]chan struct{}),
		delSem:     make(chan struct{}, semSize),
		ttl:        option.ClientTTL,
		useLuaLock: option.UseLuaLock,
	}
	option.ClientOption.PipelineMultiplex = -1 // ensure lock and cleanup commands use the same connection.
	option.ClientOption.DisableAutoPipelining = false
	option.ClientOption.OnInvalidations = ca.onInvalidation
	if option.ClientBuilder != nil {
		ca.client, err = option.ClientBuilder(option.ClientOption)
	} else {
		ca.client, err = valkey.NewClient(option.ClientOption)
	}
	if err != nil {
		return nil, err
	}
	ca.ctx, ca.cancel = context.WithCancel(context.Background())
	return ca, nil
}

type Client struct {
	client     valkey.Client
	ctx        context.Context
	waits      map[string]chan struct{}
	flights    map[string]chan struct{}
	delSem     chan struct{}
	cancel     context.CancelFunc
	id         string
	ttl        time.Duration
	mu         sync.Mutex
	useLuaLock bool
}

func (c *Client) onInvalidation(messages []valkey.ValkeyMessage) {
	var id string
	c.mu.Lock()
	if messages == nil {
		id = c.id
		c.id = ""
		for _, ch := range c.waits {
			close(ch)
		}
		c.waits = make(map[string]chan struct{})
	} else {
		for _, m := range messages {
			key, _ := m.ToString()
			if ch := c.waits[key]; ch != nil {
				close(ch)
				delete(c.waits, key)
			}
		}
	}
	c.mu.Unlock()
	if id != "" {
		go c.client.Do(context.Background(), c.client.B().Del().Key(id).Build())
	}
}

func (c *Client) register(key string) (ch chan struct{}) {
	c.mu.Lock()
	if ch = c.waits[key]; ch == nil {
		ch = make(chan struct{})
		c.waits[key] = ch
	}
	c.mu.Unlock()
	return
}

func (c *Client) refresh(id string) {
	for interval := c.ttl / 2; ; {
		select {
		case <-time.After(interval):
			c.mu.Lock()
			id2 := c.id
			c.mu.Unlock()
			if id2 != id {
				return // client id has changed, abort this goroutine
			}
			c.client.Do(c.ctx, c.client.B().Set().Key(id).Value("").Px(c.ttl).Build())
		case <-c.ctx.Done():
			return
		}
	}
}

func (c *Client) keepalive() (id string, err error) {
	c.mu.Lock()
	id = c.id
	c.mu.Unlock()
	if id == "" {
		id = PlaceholderPrefix + randStr()
		if err = c.client.Do(c.ctx, c.client.B().Set().Key(id).Value("").Px(c.ttl).Build()).Error(); err == nil {
			c.mu.Lock()
			if c.id == "" {
				c.id = id
				go c.refresh(id)
			} else {
				id = c.id
			}
			c.mu.Unlock()
		}
	}
	return id, err
}

// randStr generates a 24-byte long, random string.
func randStr() string {
	b := make([]byte, 24)
	binary.LittleEndian.PutUint64(b[12:], rand.Uint64())
	binary.LittleEndian.PutUint32(b[20:], rand.Uint32())
	hex.Encode(b, b[12:])

	return unsafe.String(unsafe.SliceData(b), len(b))
}

func (c *Client) Get(ctx context.Context, ttl time.Duration, key string, fn func(ctx context.Context, key string) (val string, err error)) (string, error) {
	if d, ok := ctx.Deadline(); !ok || time.Until(d) > ttl {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, ttl)
		defer cancel()
	}

retry:
	wait := c.register(key)
	resp := c.client.DoCache(ctx, c.client.B().Get().Key(key).Cache(), ttl)
	val, err := resp.ToString()

	if valkey.IsValkeyNil(err) && fn != nil { // cache miss, prepare to populate the value by fn()
		f, leader := c.beginFlight(key)
		if !leader {
			select {
			case <-f:
				goto retry
			case <-ctx.Done():
				return "", ctx.Err()
			case <-c.ctx.Done():
				return "", c.ctx.Err()
			}
		}
		val, err = c.populate(ctx, ttl, key, fn, f)
	}

	if err != nil {
		return val, err
	}

	if strings.HasPrefix(val, PlaceholderPrefix) {
		ph := c.register(val)
		err = c.client.DoCache(ctx, c.client.B().Get().Key(val).Cache(), c.ttl).Error()
		if valkey.IsValkeyNil(err) {
			// the client who held the lock has gone, release the lock.
			if err = c.deletePlaceholder(ctx, key, val); err != nil {
				return "", err
			}
			goto retry
		}
		val = ""
		if err == nil {
			select {
			case <-ph:
			case <-wait:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			goto retry
		}
	}

	return val, err
}

func (c *Client) beginFlight(key string) (f chan struct{}, leader bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if f = c.flights[key]; f != nil {
		return f, false
	}
	f = make(chan struct{})
	c.flights[key] = f
	return f, true
}

func (c *Client) finishFlight(key string, f chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.flights[key] == f {
		delete(c.flights, key)
		close(f)
	}
}

func (c *Client) populate(
	ctx context.Context,
	ttl time.Duration,
	key string,
	fn func(ctx context.Context, key string) (val string, err error),
	f chan struct{},
) (val string, err error) {
	defer c.finishFlight(key, f)

	id, err := c.keepalive()
	if err != nil {
		return "", err
	}

	cleanup := true
	defer func() {
		if cleanup {
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer ccancel()
			_ = c.deletePlaceholder(cctx, key, id)
		}
	}()

	if c.useLuaLock {
		val, err = acquireLock.Exec(ctx, c.client, []string{key}, []string{id, strconv.FormatInt(ttl.Milliseconds(), 10)}).ToString()
	} else {
		val, err = c.client.Do(ctx, c.client.B().Set().Key(key).Value(id).Nx().Get().Px(ttl).Build()).ToString()
	}
	if err == nil {
		cleanup = false
		return val, nil
	}
	if !valkey.IsValkeyNil(err) {
		if c.useLuaLock && isLuaUnavailable(err) {
			cleanup = false // acquireLock failed before creating any placeholder.
		}
		return val, err
	}

	ctx = context.WithValue(ctx, ttlKey, &ttl)
	if val, err = fn(ctx, key); err == nil {
		err = setkey.Exec(ctx, c.client, []string{key}, []string{id, val, strconv.FormatInt(ttl.Milliseconds(), 10)}).Error()
	}
	if err == nil {
		cleanup = false
	}
	return val, err
}

func (c *Client) Del(ctx context.Context, key string) error {
	return c.client.Do(ctx, c.client.B().Del().Key(key).Build()).Error()
}

// Client exports the underlying valkey.Client
func (c *Client) Client() valkey.Client {
	return c.client
}

func (c *Client) Close() {
	c.cancel()
	c.mu.Lock()
	id := c.id
	c.mu.Unlock()
	if id != "" {
		c.client.Do(context.Background(), c.client.B().Del().Key(id).Build())
	}
	c.client.Close()
}

const PlaceholderPrefix = "valkeyid:"

type ctxKey struct{}

var ttlKey = ctxKey{}

// OverrideCacheTTL sets a custom TTL for the cache entry being populated in the current context.
// It can be called in the callback function passed to CacheAsideClient.Get() to customize
// the TTL based on the data being cached.
func OverrideCacheTTL(ctx context.Context, ttl time.Duration) {
	if p, ok := ctx.Value(ttlKey).(*time.Duration); ok {
		*p = ttl
	}
}

func isLuaUnavailable(err error) bool {
	re, ok := valkey.IsValkeyErr(err)
	if !ok {
		return false
	}
	if re.IsNoScript() {
		return true
	}
	msg := re.Error()
	return strings.Contains(msg, "Could not find scripting engine") ||
		strings.HasPrefix(msg, "unknown command")
}

func (c *Client) deletePlaceholder(ctx context.Context, key, expected string) error {
	err := delkey.Exec(ctx, c.client, []string{key}, []string{expected}).Error()
	if err == nil || !isLuaUnavailable(err) {
		return err
	}
	return c.delIfMatch(ctx, key, expected)
}

func (c *Client) delIfMatch(ctx context.Context, key, expected string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Bound concurrent fallback goroutines to the pool size since Dedicated takes no context.
	if c.delSem != nil {
		select {
		case c.delSem <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan error, 1)
	go func() {
		if c.delSem != nil {
			defer func() { <-c.delSem }()
		}
		done <- c.client.Dedicated(func(dc valkey.DedicatedClient) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			closed := false
			unwatch := func() {
				if closed {
					return
				}
				uctx, ucancel := context.WithTimeout(context.Background(), time.Second)
				defer ucancel()
				if err := dc.Do(uctx, dc.B().Unwatch().Build()).Error(); err != nil {
					dc.Close()
					closed = true
				}
			}
			discard := func() {
				dctx, dcancel := context.WithTimeout(context.Background(), time.Second)
				defer dcancel()
				if err := dc.Do(dctx, dc.B().Discard().Build()).Error(); err != nil {
					if re, ok := valkey.IsValkeyErr(err); !ok || re.Error() != "DISCARD without MULTI" {
						dc.Close()
						closed = true
					}
				}
			}
			if err := dc.Do(ctx, dc.B().Watch().Key(key).Build()).Error(); err != nil {
				if _, isVErr := valkey.IsValkeyErr(err); !isVErr && !errors.Is(err, valkey.ErrNoSlot) && !errors.Is(err, valkey.ErrClosing) {
					unwatch()
				}
				return err
			}
			val, err := dc.Do(ctx, dc.B().Get().Key(key).Build()).ToString()
			if err != nil {
				unwatch()
				if valkey.IsValkeyNil(err) {
					return nil
				}
				return err
			}
			if val != expected {
				unwatch()
				return nil
			}
			// Send MULTI before DEL+EXEC so a failed MULTI never executes DEL outside a transaction.
			if err := dc.Do(ctx, dc.B().Multi().Build()).Error(); err != nil {
				if _, isVErr := valkey.IsValkeyErr(err); !isVErr {
					discard()
				}
				unwatch()
				return err
			}
			resps := dc.DoMulti(ctx,
				dc.B().Del().Key(key).Build(),
				dc.B().Exec().Build(),
			)
			var firstErr error
			needDiscard := false
			for _, r := range resps {
				if r.NonValkeyError() != nil {
					needDiscard = true
				}
				if err := r.Error(); err != nil {
					if !valkey.IsValkeyNil(err) && firstErr == nil {
						firstErr = err
					}
					continue
				}
				// Valkey reports queued-command denials (e.g., ACL changes) as elements of the EXEC array.
				if arr, err := r.ToArray(); err == nil {
					for _, elem := range arr {
						if err := elem.Error(); err != nil && !valkey.IsValkeyNil(err) && firstErr == nil {
							firstErr = err
						}
					}
				}
			}
			if needDiscard {
				discard()
			}
			return firstErr
		})
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

var (
	delkey      = valkey.NewLuaScript(`if redis.call("GET",KEYS[1]) == ARGV[1] then return redis.call("DEL",KEYS[1]) else return 0 end`)
	setkey      = valkey.NewLuaScript(`if redis.call("GET",KEYS[1]) == ARGV[1] then return redis.call("SET",KEYS[1],ARGV[2],"PX",ARGV[3]) else return 0 end`)
	acquireLock = valkey.NewLuaScript(`if redis.call("SET", KEYS[1], ARGV[1], "NX", "PX", ARGV[2]) then return nil else return redis.call("GET", KEYS[1]) end`)
)
