package valkeylock

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go"
)

func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array header, got %q", line)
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
		if !strings.HasPrefix(hdr, "$") {
			return nil, fmt.Errorf("expected bulk header, got %q", hdr)
		}
		sz, err := strconv.Atoi(hdr[1:])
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

func startFakeLockServer(t *testing.T, evalErr func(cmd, script string) string) string {
	t.Helper()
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
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				for {
					args, err := readRESPArray(r)
					if err != nil {
						return
					}
					if len(args) == 0 {
						continue
					}
					cmd := strings.ToUpper(args[0])
					switch cmd {
					case "PING":
						_, _ = io.WriteString(c, "+PONG\r\n")
					case "HELLO":
						_, _ = io.WriteString(c, "%2\r\n$5\r\nproto\r\n:3\r\n$7\r\nversion\r\n$5\r\n9.2.2\r\n")
					case "CLIENT":
						_, _ = io.WriteString(c, "+OK\r\n")
					case "SELECT":
						_, _ = io.WriteString(c, "+OK\r\n")
					case "EVALSHA":
						_, _ = io.WriteString(c, "-NOSCRIPT No matching script.\r\n")
					case "EVAL":
						script := ""
						if len(args) > 1 {
							script = args[1]
						}
						if msg := evalErr(cmd, script); msg != "" {
							_, _ = io.WriteString(c, "-"+msg+"\r\n")
						} else if strings.Contains(script, "DEL") {
							_, _ = io.WriteString(c, ":1\r\n")
						} else {
							_, _ = io.WriteString(c, "+OK\r\n")
						}
					default:
						_, _ = io.WriteString(c, "+OK\r\n")
					}
				}
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func TestIsFatalServerErr(t *testing.T) {
	if isFatalServerErr(nil) || isFatalServerErr(ErrNotLocked) || isFatalServerErr(context.DeadlineExceeded) {
		t.Fatalf("non-Valkey errors must not be fatal")
	}

	cases := []struct {
		reply string
		fatal bool
	}{
		{"ERR Could not find scripting engine 'lua'", true},
		{"ERR unknown command 'EVAL', with args beginning with:", true},
		{"NOAUTH Authentication required.", true},
		{"WRONGPASS invalid username-password pair or user is disabled.", true},
		{"NOPERM User default has no permissions to run the 'eval' command", true},
		{"NOSCRIPT No matching script.", true},
		{"LOADING Valkey is loading the dataset in memory", false},
		{"TRYAGAIN Multiple keys request during rehashing of slot", false},
		{"CLUSTERDOWN The cluster is down", false},
		{"MOVED 123 127.0.0.1:7001", false},
		{"ASK 123 127.0.0.1:7002", false},
		{"READONLY You can't write against a read only replica.", false},
		{"BUSY Valkey is busy running a script.", false},
		{"MASTERDOWN Link with MASTER is down", false},
		{"OOM command not allowed when used memory > 'maxmemory'.", false},
	}

	for _, tc := range cases {
		t.Run(tc.reply, func(t *testing.T) {
			addr := startFakeLockServer(t, func(string, string) string { return tc.reply })
			c, err := valkey.NewClient(valkey.ClientOption{
				InitAddress:       []string{addr},
				ForceSingleClient: true,
				DisableCache:      true,
				DisableRetry:      true,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			gotErr := c.Do(context.Background(), c.B().Eval().Script("return 1").Numkeys(0).Build()).Error()
			if gotErr == nil {
				t.Fatalf("expected error for %q", tc.reply)
			}
			if got := isFatalServerErr(gotErr); got != tc.fatal {
				t.Fatalf("isFatalServerErr(%q) = %v, want %v", gotErr, got, tc.fatal)
			}
		})
	}
}

func TestLocker_WithContext_NoLuaFailsFast(t *testing.T) {
	const noLuaReply = "ERR Could not find scripting engine 'lua'"
	for _, tc := range []struct {
		nocsc    bool
		majority int32
	}{
		{nocsc: false, majority: 2},
		{nocsc: true, majority: 2},
		{nocsc: false, majority: 1},
		{nocsc: true, majority: 1},
	} {
		t.Run(fmt.Sprintf("nocsc=%v/majority=%d", tc.nocsc, tc.majority), func(t *testing.T) {
			addr := startFakeLockServer(t, func(string, string) string { return noLuaReply })
			l, err := NewLocker(LockerOption{
				ClientOption: valkey.ClientOption{
					InitAddress:       []string{addr},
					ForceSingleClient: true,
					DisableCache:      tc.nocsc,
				},
				KeyMajority: tc.majority,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			start := time.Now()
			_, lcancel, err := l.WithContext(ctx, "nolua-key")
			if lcancel != nil {
				lcancel()
			}
			elapsed := time.Since(start)
			if err == nil || !strings.Contains(err.Error(), "Could not find scripting engine 'lua'") {
				t.Fatalf("WithContext err = %v, want scripting engine error", err)
			}
			if elapsed > 4*time.Second {
				t.Fatalf("WithContext took %v, expected fast failure", elapsed)
			}

			impl := l.(*locker)
			impl.mu.Lock()
			gateCount := len(impl.gates)
			impl.mu.Unlock()
			if gateCount != 0 {
				t.Fatalf("expected 0 remaining gates, got %d", gateCount)
			}
		})
	}
}

func TestLocker_WithContext_TransientErrorRetries(t *testing.T) {
	var acqCalls atomic.Int32
	addr := startFakeLockServer(t, func(_, script string) string {
		// Distinguish acquisition scripts (SET) from cleanup scripts (DEL) so all 3 keys
		// fail on attempt #1 and retry must succeed on attempt #2.
		if strings.Contains(script, "SET") && acqCalls.Add(1) <= 3 {
			return "BUSY Valkey is busy running a script."
		}
		return ""
	})
	l, err := NewLocker(LockerOption{
		ClientOption: valkey.ClientOption{
			InitAddress:       []string{addr},
			ForceSingleClient: true,
			DisableCache:      true,
			DisableRetry:      true,
		},
		TryNextAfter: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, lcancel, err := l.WithContext(ctx, "retry-key")
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WithContext timed out instead of retrying transient BUSY: %v", err)
		}
		t.Fatalf("WithContext unexpected err: %v", err)
	}
	lcancel()
	if acqCalls.Load() < 5 {
		t.Fatalf("expected >= 5 acquire EVAL calls (3 BUSY on attempt 1 + >=2 on attempt 2), got %d", acqCalls.Load())
	}
}

func TestLocker_RenewalFatalErrorStillDeletesAcquiredKey(t *testing.T) {
	var delCalls atomic.Int32
	addr := startFakeLockServer(t, func(_, script string) string {
		if strings.Contains(script, "PEXPIREAT") {
			return "NOPERM renewal denied"
		}
		if strings.Contains(script, "DEL") {
			delCalls.Add(1)
		}
		return ""
	})
	l, err := NewLocker(LockerOption{
		ClientOption: valkey.ClientOption{
			InitAddress:       []string{addr},
			ForceSingleClient: true,
			DisableCache:      true,
			DisableRetry:      true,
		},
		KeyMajority:    1,
		KeyValidity:    300 * time.Millisecond,
		ExtendInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	lctx, lcancel, err := l.WithContext(context.Background(), "renew-fatal")
	if err != nil {
		t.Fatalf("WithContext failed: %v", err)
	}
	select {
	case <-lctx.Done():
	case <-time.After(2 * time.Second):
		lcancel()
		t.Fatalf("expected lock ctx cancellation after fatal renewal error")
	}
	lcancel()
	if delCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 delkey cleanup after renewal fatal error on acquired key, got %d", delCalls.Load())
	}
}
