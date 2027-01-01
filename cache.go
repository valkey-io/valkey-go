package valkey

import (
	"context"
	"sync"
	"time"
)

// NewCacheStoreFn can be provided in ClientOption for using a custom CacheStore implementation
type NewCacheStoreFn func(CacheStoreOption) CacheStore

// CacheStoreOption will be passed to NewCacheStoreFn
type CacheStoreOption struct {
	// CacheSizeEachConn is valkey client side cache size that bind to each TCP connection to a single valkey instance.
	// The default is DefaultCacheBytes.
	CacheSizeEachConn int
}

// CacheStore is the store interface for the client side caching
// More detailed interface requirement can be found in cache_test.go
type CacheStore interface {
	// Flight is called when DoCache and DoMultiCache, with the requested client side ttl and the current time.
	// DoMultiCache calls Flights instead if the store is a BatchedCacheStore.
	// It should look up the store in a single-flight manner and return one of the following three combinations:
	// Case 1: (empty ValkeyMessage, nil CacheEntry)     <- when cache missed, and valkey will send the request to valkey.
	// Case 2: (empty ValkeyMessage, non-nil CacheEntry) <- when cache missed, and valkey will use CacheEntry.Wait to wait for response.
	// Case 3: (non-empty ValkeyMessage, nil CacheEntry) <- when cache hit
	Flight(key, cmd string, ttl time.Duration, now time.Time) (v ValkeyMessage, e CacheEntry)
	// Update is called when receiving the response of the request sent by the above Flight Case 1 from valkey.
	// It should not only update the store but also deliver the response to all CacheEntry.Wait and return a desired client side PXAT of the response.
	// Note that the server side expire time can be retrieved from ValkeyMessage.CachePXAT.
	Update(key, cmd string, val ValkeyMessage) (pxat int64)
	// Cancel is called when the request sent by the above Flight Case 1 failed.
	// It should not only deliver the error to all CacheEntry.Wait but also remove the CacheEntry from the store.
	Cancel(key, cmd string, err error)
	// Delete is called when receiving invalidation notifications from valkey.
	// If the keys are nil, then it should delete all non-pending cached entries under all keys.
	// If the keys are not nil, then it should delete all non-pending cached entries under those keys.
	Delete(keys []ValkeyMessage)
	// Close is called when the connection between valkey is broken.
	// It should flush all cached entries and deliver the error to all pending CacheEntry.Wait.
	Close(err error)
}

// FlightRequest is one command of a DoMultiCache batch, with the arguments of Flight.
type FlightRequest struct {
	Key, Cmd string
	TTL      time.Duration
}

// FlightResponse is what Flight returns for one command: a cache hit has a non-empty Value,
// a pending response has an Entry to Wait on, and a cache miss has neither.
type FlightResponse struct {
	Value ValkeyMessage
	Entry CacheEntry
}

// BatchedCacheStore is a CacheStore that can look up a whole DoMultiCache batch in one call.
// If the store from NewCacheStoreFn implements it, DoMultiCache calls Flights once per batch instead of
// calling Flight once per command.
//
// A store that wraps another store must forward Flights itself, otherwise it silently loses batching.
type BatchedCacheStore interface {
	CacheStore
	// Flights is Flight for a whole batch, called by DoMultiCache with the current time.
	// Like Flight, it may be called concurrently.
	//
	// For each i, look up reqs[i] in a single-flight manner, as Flight does, and fill resps[i] with what
	// Flight(reqs[i].Key, reqs[i].Cmd, reqs[i].TTL, now) would return, which is one of the following three cases:
	// Case 1: leave resps[i] empty                      <- when cache missed, and valkey will send the request to valkey.
	//                                                      The store keeps a pending CacheEntry for it, as in Flight Case 1.
	// Case 2: set resps[i].Entry to a non-nil CacheEntry <- when cache missed, and valkey will use CacheEntry.Wait to wait for response.
	// Case 3: set resps[i].Value to a non-empty message  <- when cache hit.
	//
	// resps has the length of reqs and starts zeroed, so a slot that Flights leaves untouched is Case 1.
	// The requests should be looked up in order, so that a command repeated in the batch finds the pending
	// CacheEntry that its first occurrence left.
	//
	// Do not retain reqs or resps: the client reuses them once Flights returns.
	Flights(now time.Time, reqs []FlightRequest, resps []FlightResponse)
}

// CacheEntry should be used to wait for a single-flight response when cache missed.
type CacheEntry interface {
	Wait(ctx context.Context) (ValkeyMessage, error)
}

// SimpleCache is an alternative interface should be paired with NewSimpleCacheAdapter to construct a CacheStore
type SimpleCache interface {
	Get(key string) ValkeyMessage
	Set(key string, val ValkeyMessage)
	Del(key string)
	Flush()
}

// NewSimpleCacheAdapter converts a SimpleCache into CacheStore.
// The returned store is also a BatchedCacheStore: DoMultiCache looks up a whole batch with one Flights call.
func NewSimpleCacheAdapter(store SimpleCache) CacheStore {
	return &adapter{store: store, flights: make(map[string]map[string]CacheEntry)}
}

type adapter struct {
	store   SimpleCache
	flights map[string]map[string]CacheEntry
	mu      sync.RWMutex
}

func (a *adapter) Flight(key, cmd string, ttl time.Duration, now time.Time) (ValkeyMessage, CacheEntry) {
	a.mu.RLock()
	if v := a.store.Get(key + cmd); v.typ != 0 && v.relativePTTL(now) > 0 {
		a.mu.RUnlock()
		return v, nil
	}
	flight := a.flights[key][cmd]
	a.mu.RUnlock()
	if flight != nil {
		return ValkeyMessage{}, flight
	}
	a.mu.Lock()
	entries := a.flights[key]
	if entries == nil && a.flights != nil {
		entries = make(map[string]CacheEntry, 1)
		a.flights[key] = entries
	}
	if flight = entries[cmd]; flight == nil && entries != nil {
		entries[cmd] = &adapterEntry{ch: make(chan struct{}), xat: now.Add(ttl).UnixMilli()}
	}
	a.mu.Unlock()
	return ValkeyMessage{}, flight
}

var _ BatchedCacheStore = (*adapter)(nil)

// Flights is Flight for a batch. It finds the hits and the pending entries of the whole batch under one read lock,
// then registers the misses, in order, under one write lock, so a command repeated in the batch finds the pending
// entry that its first occurrence left. It re-checks the pending entries under the write lock, as Flight does.
func (a *adapter) Flights(now time.Time, reqs []FlightRequest, resps []FlightResponse) {
	missed := false
	a.mu.RLock()
	for i, r := range reqs {
		if v := a.store.Get(r.Key + r.Cmd); v.typ != 0 && v.relativePTTL(now) > 0 {
			resps[i].Value = v
		} else if flight := a.flights[r.Key][r.Cmd]; flight != nil {
			resps[i].Entry = flight
		} else {
			missed = true
		}
	}
	a.mu.RUnlock()
	if !missed {
		return
	}
	a.mu.Lock()
	for i, r := range reqs {
		if resps[i].Value.typ != 0 || resps[i].Entry != nil {
			continue
		}
		entries := a.flights[r.Key]
		if entries == nil && a.flights != nil {
			entries = make(map[string]CacheEntry, 1)
			a.flights[r.Key] = entries
		}
		if flight := entries[r.Cmd]; flight != nil {
			resps[i].Entry = flight
		} else if entries != nil {
			entries[r.Cmd] = &adapterEntry{ch: make(chan struct{}), xat: now.Add(r.TTL).UnixMilli()}
		}
	}
	a.mu.Unlock()
}

func (a *adapter) Update(key, cmd string, val ValkeyMessage) (sxat int64) {
	a.mu.Lock()
	entries := a.flights[key]
	if flight, ok := entries[cmd].(*adapterEntry); ok {
		sxat = val.getExpireAt()
		if flight.xat < sxat || sxat == 0 {
			sxat = flight.xat
			val.setExpireAt(sxat)
		}
		a.store.Set(key+cmd, val)
		flight.set(val, nil)
		entries[cmd] = nil
	}
	a.mu.Unlock()
	return
}

func (a *adapter) Cancel(key, cmd string, err error) {
	a.mu.Lock()
	entries := a.flights[key]
	if flight, ok := entries[cmd].(*adapterEntry); ok {
		flight.set(ValkeyMessage{}, err)
		entries[cmd] = nil
	}
	a.mu.Unlock()
}

func (a *adapter) del(key string) {
	entries := a.flights[key]
	for cmd, e := range entries {
		if e == nil {
			a.store.Del(key + cmd)
			delete(entries, cmd)
		}
	}
	if len(entries) == 0 {
		delete(a.flights, key)
	}
}

func (a *adapter) Delete(keys []ValkeyMessage) {
	a.mu.Lock()
	if keys == nil {
		for key := range a.flights {
			a.del(key)
		}
	} else {
		for _, k := range keys {
			a.del(k.string())
		}
	}
	a.mu.Unlock()
}

func (a *adapter) Close(err error) {
	a.mu.Lock()
	flights := a.flights
	a.flights = nil
	a.store.Flush()
	a.mu.Unlock()
	for _, entries := range flights {
		for _, e := range entries {
			if e != nil {
				e.(*adapterEntry).set(ValkeyMessage{}, err)
			}
		}
	}
}

type adapterEntry struct {
	err error
	ch  chan struct{}
	val ValkeyMessage
	xat int64
}

func (a *adapterEntry) set(val ValkeyMessage, err error) {
	a.err, a.val = err, val
	close(a.ch)
}

func (a *adapterEntry) Wait(ctx context.Context) (ValkeyMessage, error) {
	select {
	case <-ctx.Done():
		return ValkeyMessage{}, ctx.Err()
	case <-a.ch:
		return a.val, a.err
	}
}
