package valkeyaside

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go"
)

type fakeAsideServer struct {
	mu           sync.Mutex
	kv           map[string]string
	conns        map[net.Conn]*sync.Mutex
	luaEnabled   bool
	watchErr     string
	watchDelay   time.Duration
	onWatch      func()
	unwatchErr   string
	discardErr   string
	multiErr     string
	multiDelay   time.Duration
	onMulti      func()
	execErr      string
	execDelay    time.Duration
	onExec       func()
	execElemErr  string
	evalErr      string
	execAbort    bool
	watchCalls   int
	unwatchCalls int
	discardCalls int
	acceptCalls  int
	delCalls     int
	evalCalls    int
	onAfterGet   func(key string, kv map[string]string)
}

func newFakeAsideServer(t *testing.T, luaEnabled bool) (*fakeAsideServer, string) {
	t.Helper()
	s := &fakeAsideServer{
		kv:         map[string]string{},
		conns:      map[net.Conn]*sync.Mutex{},
		luaEnabled: luaEnabled,
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.acceptCalls++
			s.mu.Unlock()
			go s.serveConn(conn)
		}
	}()
	return s, ln.Addr().String()
}

func readRESP(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, n)
	for i := range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(strings.TrimSuffix(hdr, "\n"), "\r")
		sz, err := strconv.Atoi(strings.TrimPrefix(hdr, "$"))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:sz])
	}
	return args, nil
}

func (s *fakeAsideServer) broadcastInvalidate(keys []string) {
	if len(keys) == 0 {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, ">2\r\n$10\r\ninvalidate\r\n*%d\r\n", len(keys))
	for _, k := range keys {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(k), k)
	}
	msg := b.String()
	s.mu.Lock()
	conns := make([]struct {
		c  net.Conn
		mu *sync.Mutex
	}, 0, len(s.conns))
	for c, mu := range s.conns {
		conns = append(conns, struct {
			c  net.Conn
			mu *sync.Mutex
		}{c, mu})
	}
	s.mu.Unlock()
	for _, cm := range conns {
		cm.mu.Lock()
		_, _ = io.WriteString(cm.c, msg)
		cm.mu.Unlock()
	}
}

func (s *fakeAsideServer) serveConn(c net.Conn) {
	wmu := &sync.Mutex{}
	s.mu.Lock()
	s.conns[c] = wmu
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		_ = c.Close()
	}()
	write := func(data string) {
		wmu.Lock()
		_, _ = io.WriteString(c, data)
		wmu.Unlock()
	}
	r := bufio.NewReader(c)
	inMulti := false
	var queued [][]string
	for {
		args, err := readRESP(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		if inMulti && cmd != "EXEC" && cmd != "DISCARD" {
			queued = append(queued, args)
			write("+QUEUED\r\n")
			continue
		}
		switch cmd {
		case "PING":
			write("+PONG\r\n")
		case "HELLO":
			write("%2\r\n$5\r\nproto\r\n:3\r\n$7\r\nversion\r\n$5\r\n9.2.2\r\n")
		case "CLIENT":
			write("+OK\r\n")
		case "GET":
			s.mu.Lock()
			v, ok := s.kv[args[1]]
			cb := s.onAfterGet
			if cb != nil {
				cb(args[1], s.kv)
				s.onAfterGet = nil
			}
			s.mu.Unlock()
			if !ok {
				write("_\r\n")
			} else {
				write(fmt.Sprintf("$%d\r\n%s\r\n", len(v), v))
			}
		case "SET":
			key, val := args[1], args[2]
			nx, get := false, false
			for i := 3; i < len(args); i++ {
				switch strings.ToUpper(args[i]) {
				case "NX":
					nx = true
				case "GET":
					get = true
				case "PX":
					i++
				}
			}
			s.mu.Lock()
			prev, exists := s.kv[key]
			if !nx || !exists {
				s.kv[key] = val
			}
			s.mu.Unlock()
			if get {
				if !exists {
					write("_\r\n")
				} else {
					write(fmt.Sprintf("$%d\r\n%s\r\n", len(prev), prev))
				}
			} else {
				write("+OK\r\n")
			}
		case "DEL":
			s.mu.Lock()
			s.delCalls++
			var deletedKeys []string
			for _, k := range args[1:] {
				if _, ok := s.kv[k]; ok {
					delete(s.kv, k)
					deletedKeys = append(deletedKeys, k)
				}
			}
			s.mu.Unlock()
			write(fmt.Sprintf(":%d\r\n", len(deletedKeys)))
			s.broadcastInvalidate(deletedKeys)
		case "WATCH":
			s.mu.Lock()
			s.watchCalls++
			werr := s.watchErr
			wdelay := s.watchDelay
			cb := s.onWatch
			s.onWatch = nil
			s.mu.Unlock()
			if cb != nil {
				cb()
			}
			if wdelay > 0 {
				time.Sleep(wdelay)
			}
			if werr != "" {
				write("-" + werr + "\r\n")
			} else {
				write("+OK\r\n")
			}
		case "UNWATCH":
			s.mu.Lock()
			s.unwatchCalls++
			uerr := s.unwatchErr
			s.unwatchErr = ""
			s.mu.Unlock()
			if uerr != "" {
				write("-" + uerr + "\r\n")
			} else {
				write("+OK\r\n")
			}
		case "MULTI":
			s.mu.Lock()
			merr := s.multiErr
			mdelay := s.multiDelay
			cb := s.onMulti
			s.onMulti = nil
			s.mu.Unlock()
			if cb != nil {
				cb()
			}
			if mdelay > 0 {
				time.Sleep(mdelay)
			}
			if merr != "" {
				write("-" + merr + "\r\n")
			} else {
				inMulti = true
				queued = nil
				write("+OK\r\n")
			}
		case "DISCARD":
			s.mu.Lock()
			s.discardCalls++
			derr := s.discardErr
			s.discardErr = ""
			s.mu.Unlock()
			if derr != "" {
				write("-" + derr + "\r\n")
				continue
			}
			inMulti = false
			queued = nil
			write("+OK\r\n")
		case "EXEC":
			inMulti = false
			s.mu.Lock()
			edelay := s.execDelay
			cb := s.onExec
			s.onExec = nil
			s.mu.Unlock()
			if cb != nil {
				cb()
			}
			if edelay > 0 {
				time.Sleep(edelay)
			}
			s.mu.Lock()
			eerr := s.execErr
			s.execErr = ""
			abort := s.execAbort
			s.execAbort = false
			if eerr != "" {
				s.mu.Unlock()
				queued = nil
				write("-" + eerr + "\r\n")
				continue
			}
			if abort {
				s.mu.Unlock()
				write("_\r\n")
				queued = nil
				continue
			}
			var out strings.Builder
			var deletedKeys []string
			fmt.Fprintf(&out, "*%d\r\n", len(queued))
			for _, q := range queued {
				switch strings.ToUpper(q[0]) {
				case "DEL":
					if s.execElemErr != "" {
						out.WriteString("-" + s.execElemErr + "\r\n")
						s.execElemErr = ""
						continue
					}
					s.delCalls++
					deleted := 0
					for _, k := range q[1:] {
						if _, ok := s.kv[k]; ok {
							delete(s.kv, k)
							deletedKeys = append(deletedKeys, k)
							deleted++
						}
					}
					fmt.Fprintf(&out, ":%d\r\n", deleted)
				case "GET":
					v, ok := s.kv[q[1]]
					if !ok {
						out.WriteString("_\r\n")
					} else {
						fmt.Fprintf(&out, "$%d\r\n%s\r\n", len(v), v)
					}
				case "PTTL":
					if _, ok := s.kv[q[1]]; !ok {
						out.WriteString(":-2\r\n")
					} else {
						out.WriteString(":5000\r\n")
					}
				default:
					out.WriteString("+OK\r\n")
				}
			}
			s.mu.Unlock()
			queued = nil
			write(out.String())
			s.broadcastInvalidate(deletedKeys)
		case "EVALSHA":
			write("-NOSCRIPT No matching script.\r\n")
		case "EVAL":
			s.mu.Lock()
			s.evalCalls++
			enabled := s.luaEnabled
			customErr := s.evalErr
			s.mu.Unlock()
			if customErr != "" {
				write("-" + customErr + "\r\n")
				continue
			}
			if !enabled {
				write("-ERR Could not find scripting engine 'lua'\r\n")
				continue
			}
			script := args[1]
			key := args[3]
			expected := args[4]
			s.mu.Lock()
			cur, ok := s.kv[key]
			deleted := 0
			var deletedKeys []string
			if strings.Contains(script, "DEL") && ok && cur == expected {
				delete(s.kv, key)
				deletedKeys = append(deletedKeys, key)
				deleted = 1
			}
			s.mu.Unlock()
			write(fmt.Sprintf(":%d\r\n", deleted))
			s.broadcastInvalidate(deletedKeys)
		default:
			write("+OK\r\n")
		}
	}
}

func TestAside_NoLuaReleasesPlaceholderAndAvoidsStaleLoop(t *testing.T) {
	srv, addr := newFakeAsideServer(t, false)
	c, err := NewClient(ClientOption{
		ClientOption: valkey.ClientOption{
			InitAddress:       []string{addr},
			ForceSingleClient: true,
			DisableRetry:      true,
		},
		ClientTTL: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// 1. Failed populate (setkey hits no-Lua) must release the placeholder key without Lua.
	for i := range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = c.Get(ctx, time.Minute, "k1", func(context.Context, string) (string, error) {
			return "v1", nil
		})
		cancel()
		if err == nil || !strings.Contains(err.Error(), "Could not find scripting engine 'lua'") {
			t.Fatalf("caller %d: got err=%v, want scripting engine error", i+1, err)
		}
		srv.mu.Lock()
		_, stillThere := srv.kv["k1"]
		srv.mu.Unlock()
		if stillThere {
			t.Fatalf("caller %d: placeholder key k1 was stranded after no-Lua failure", i+1)
		}
	}

	// 2. Callback error on no-Lua server must also release placeholder cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = c.Get(ctx, time.Minute, "k-fn-err", func(context.Context, string) (string, error) {
		return "", fmt.Errorf("callback boom")
	})
	cancel()
	if err == nil || !strings.Contains(err.Error(), "callback boom") {
		t.Fatalf("callback error: got %v, want callback boom", err)
	}
	srv.mu.Lock()
	_, fnErrLeft := srv.kv["k-fn-err"]
	srv.mu.Unlock()
	if fnErrLeft {
		t.Fatalf("placeholder key k-fn-err was stranded after callback error")
	}

	// 3. Stale placeholder (expired owner marker) must clean up via delIfMatch and retry cleanly.
	srv.mu.Lock()
	srv.kv["stale"] = PlaceholderPrefix + "dead-owner"
	srv.mu.Unlock()
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, err = c.Get(ctx, time.Minute, "stale", func(context.Context, string) (string, error) {
		return "fresh", nil
	})
	cancel()
	if err == nil || !strings.Contains(err.Error(), "Could not find scripting engine 'lua'") {
		t.Fatalf("stale placeholder: got err=%v, want scripting engine error after cleanup+retry", err)
	}
	srv.mu.Lock()
	_, stillStale := srv.kv["stale"]
	srv.mu.Unlock()
	if stillStale {
		t.Fatalf("stale placeholder was not cleaned up")
	}

	// 4. Stale placeholder cleanup returns error instead of looping forever if WATCH fails.
	srv.mu.Lock()
	srv.kv["stale-err"] = PlaceholderPrefix + "dead-owner"
	srv.watchErr = "NOPERM no watch"
	srv.mu.Unlock()
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, err = c.Get(ctx, time.Minute, "stale-err", func(context.Context, string) (string, error) {
		return "never", nil
	})
	cancel()
	if err == nil || !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("stale cleanup error: got %v, want NOPERM", err)
	}
}

func TestAside_DelIfMatchEdgeCases(t *testing.T) {
	t.Run("mismatch leaves key and unwatches", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "other"
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).delIfMatch(context.Background(), "k", "expected"); err != nil {
			t.Fatalf("delIfMatch: %v", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.kv["k"] != "other" || srv.unwatchCalls != 1 || srv.delCalls != 0 {
			t.Fatalf("kv[k]=%q unwatch=%d del=%d", srv.kv["k"], srv.unwatchCalls, srv.delCalls)
		}
	})

	t.Run("missing key returns nil and unwatches", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).delIfMatch(context.Background(), "missing", "expected"); err != nil {
			t.Fatalf("delIfMatch: %v", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.unwatchCalls != 1 {
			t.Fatalf("expected 1 UNWATCH, got %d", srv.unwatchCalls)
		}
	})

	t.Run("concurrent write abort on EXEC returns nil without deleting", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		srv.onAfterGet = func(key string, kv map[string]string) {
			kv[key] = "new-owner"
			srv.execAbort = true
		}
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).delIfMatch(context.Background(), "k", "expected"); err != nil {
			t.Fatalf("delIfMatch: %v", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.kv["k"] != "new-owner" {
			t.Fatalf("kv[k]=%q, want new-owner", srv.kv["k"])
		}
	})

	t.Run("MULTI error sends UNWATCH without deleting key", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		srv.multiErr = "ERR multi failed"
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).delIfMatch(context.Background(), "k", "expected"); err == nil || !strings.Contains(err.Error(), "multi failed") {
			t.Fatalf("delIfMatch: got %v, want multi failed", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.unwatchCalls != 1 || srv.delCalls != 0 || srv.kv["k"] != "expected" {
			t.Fatalf("unwatch=%d del=%d kv[k]=%q, want 1/0/expected", srv.unwatchCalls, srv.delCalls, srv.kv["k"])
		}
	})

	t.Run("EXEC error is returned", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		srv.execErr = "EXECABORT Transaction discarded"
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).delIfMatch(context.Background(), "k", "expected"); err == nil || !strings.Contains(err.Error(), "EXECABORT") {
			t.Fatalf("delIfMatch: got %v, want EXECABORT", err)
		}
	})

	t.Run("EXEC array element error is returned without deleting key", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		srv.execElemErr = "NOPERM denied at exec"
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).delIfMatch(context.Background(), "k", "expected"); err == nil || !strings.Contains(err.Error(), "NOPERM") {
			t.Fatalf("delIfMatch: got %v, want NOPERM", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.kv["k"] != "expected" || srv.delCalls != 0 {
			t.Fatalf("kv[k]=%q delCalls=%d, want expected/0", srv.kv["k"], srv.delCalls)
		}
	})

	t.Run("WATCH cancel sends UNWATCH", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		srv.watchDelay = 100 * time.Millisecond
		srv.onWatch = cancel
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		err = c.(*Client).delIfMatch(ctx, "k", "expected")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v, want context.Canceled", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			srv.mu.Lock()
			uw := srv.unwatchCalls
			srv.mu.Unlock()
			if uw >= 1 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("expected UNWATCH after WATCH cancel")
	})

	t.Run("MULTI cancel sends DISCARD and UNWATCH", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		srv.multiDelay = 100 * time.Millisecond
		srv.onMulti = cancel
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		err = c.(*Client).delIfMatch(ctx, "k", "expected")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v, want context.Canceled", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			srv.mu.Lock()
			dc, uw := srv.discardCalls, srv.unwatchCalls
			srv.mu.Unlock()
			if dc >= 1 && uw >= 1 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("expected DISCARD and UNWATCH after MULTI cancel")
	})

	t.Run("EXEC cancel sends DISCARD", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		srv.execDelay = 100 * time.Millisecond
		srv.onExec = cancel
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		err = c.(*Client).delIfMatch(ctx, "k", "expected")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v, want context.Canceled", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			srv.mu.Lock()
			dc := srv.discardCalls
			srv.mu.Unlock()
			if dc >= 1 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("expected DISCARD after EXEC cancel")
	})

	t.Run("canceled context does not block on exhausted pool or full semaphore", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		c := &Client{
			delSem: make(chan struct{}, 1),
			client: &blockingDedicatedClient{
				entered: entered,
				release: release,
				done:    done,
			},
		}
		ctx1, cancel1 := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- c.delIfMatch(ctx1, "k", "expected")
		}()
		<-entered
		// A second live caller must block on delSem (without spawning another goroutine) and exit on timeout.
		ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel2()
		if err := c.delIfMatch(ctx2, "k", "expected"); !errors.Is(err, context.DeadlineExceeded) {
			close(release)
			<-done
			t.Fatalf("second caller got err=%v, want context.DeadlineExceeded", err)
		}
		cancel1()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("got err=%v, want context.Canceled", err)
			}
		case <-time.After(time.Second):
			close(release)
			t.Fatalf("delIfMatch blocked past canceled context")
		}
		close(release)
		<-done
	})

	t.Run("unknown command triggers WATCH fallback", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		srv.evalErr = "ERR unknown command 'EVAL', with args beginning with:"
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).deletePlaceholder(context.Background(), "k", "expected"); err != nil {
			t.Fatalf("deletePlaceholder: %v", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if _, exists := srv.kv["k"]; exists || srv.watchCalls != 1 {
			t.Fatalf("exists=%v watch=%d, want deleted via WATCH fallback", exists, srv.watchCalls)
		}
	})

	t.Run("UNWATCH NOPERM closes dedicated connection", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "other"
		srv.unwatchErr = "NOPERM unwatch denied"
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		srv.mu.Lock()
		baseConns := len(srv.conns)
		srv.mu.Unlock()
		if err := c.(*Client).delIfMatch(context.Background(), "k", "expected"); err != nil {
			t.Fatalf("delIfMatch: %v", err)
		}
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			srv.mu.Lock()
			n, acc := len(srv.conns), srv.acceptCalls
			srv.mu.Unlock()
			if acc >= baseConns+1 && n <= baseConns {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("expected dedicated connection to close after UNWATCH NOPERM")
	})

	t.Run("DISCARD NOPERM closes dedicated connection", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		srv.discardErr = "NOPERM discard denied"
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		srv.execDelay = 100 * time.Millisecond
		srv.onExec = cancel
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		srv.mu.Lock()
		baseConns := len(srv.conns)
		srv.mu.Unlock()
		err = c.(*Client).delIfMatch(ctx, "k", "expected")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v, want context.Canceled", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			srv.mu.Lock()
			dc, n, acc := srv.discardCalls, len(srv.conns), srv.acceptCalls
			srv.mu.Unlock()
			if dc >= 1 && acc >= baseConns+1 && n <= baseConns {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("expected dedicated connection to close after DISCARD NOPERM")
	})

	t.Run("DISCARD without MULTI keeps dedicated connection open", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, false)
		srv.kv["k"] = "expected"
		srv.multiErr = "ERR simulated drop before MULTI"
		srv.discardErr = "ERR DISCARD without MULTI"
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		srv.multiDelay = 100 * time.Millisecond
		srv.onMulti = cancel
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableRetry: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		srv.mu.Lock()
		baseConns := len(srv.conns)
		srv.mu.Unlock()
		err = c.(*Client).delIfMatch(ctx, "k", "expected")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v, want context.Canceled", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			srv.mu.Lock()
			dc, uw, n := srv.discardCalls, srv.unwatchCalls, len(srv.conns)
			srv.mu.Unlock()
			if dc >= 1 && uw >= 1 {
				if n != baseConns+1 {
					t.Fatalf("expected dedicated connection to stay open (conns=%d, want %d)", n, baseConns+1)
				}
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("expected UNWATCH to run after DISCARD without MULTI")
	})

	t.Run("Lua-enabled server skips WATCH fallback", func(t *testing.T) {
		srv, addr := newFakeAsideServer(t, true)
		srv.kv["k"] = "expected"
		c, err := NewClient(ClientOption{
			ClientOption: valkey.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		if err := c.(*Client).deletePlaceholder(context.Background(), "k", "expected"); err != nil {
			t.Fatalf("deletePlaceholder: %v", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if _, exists := srv.kv["k"]; exists || srv.watchCalls != 0 || srv.evalCalls != 1 {
			t.Fatalf("exists=%v watch=%d eval=%d", exists, srv.watchCalls, srv.evalCalls)
		}
	})
}

type blockingDedicatedClient struct {
	valkey.Client
	entered chan struct{}
	release chan struct{}
	done    chan struct{}
}

func (b *blockingDedicatedClient) Dedicated(fn func(valkey.DedicatedClient) error) error {
	defer close(b.done)
	close(b.entered)
	<-b.release
	return fn(nil)
}
