package valkey

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

func TestMuxDialWaiterContext(t *testing.T) {
	for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(want.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started, release := make(chan struct{}), make(chan struct{})
				var dials atomic.Int32
				deliveries := make(chan string, 2)
				w := &mockWire{DoFn: func(cmd Completed) ValkeyResult {
					deliveries <- cmd.Commands()[1]
					return ValkeyResult{}
				}}
				m := newMux("", &ClientOption{}, (*mockWire)(nil), (*mockWire)(nil), func(context.Context) wire {
					if dials.Add(1) == 1 {
						close(started)
					}
					<-release
					return w
				}, nil)
				defer m.Close()
				owner := make(chan error, 1)
				go func() { owner <- m.Dial() }()
				<-started
				get := func(ctx context.Context, key string) <-chan error {
					done := make(chan error, 1)
					go func() { done <- m.Do(ctx, cmds.NewBuilder(cmds.NoSlot).Get().Key(key).Build()).Error() }()
					return done
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				waiter := get(ctx, "cancel")
				live := get(t.Context(), "live")
				synctest.Wait()
				if want == context.Canceled {
					cancel()
				} else {
					<-ctx.Done()
				}
				synctest.Wait()
				select {
				case err := <-waiter:
					if err != want {
						t.Errorf("waiter error = %v, want %v", err, want)
					}
				default:
					t.Error("waiter still blocked on dial after context ended")
				}
				if len(live) != 0 || len(deliveries) != 0 {
					t.Error("live GET completed before dial")
				}
				close(release)
				if err := <-owner; err != nil {
					t.Fatal(err)
				}
				if err := <-live; err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if dials.Load() != 1 || len(deliveries) != 1 || <-deliveries != "live" {
					t.Errorf("expected a single dial and only the live GET")
				}
			})
		})
	}
}

func TestMuxDialWaiterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		failure := errors.New("dial failed")
		dead := &mockWire{ErrorFn: func() error { return failure }, DoFn: func(Completed) ValkeyResult { return NewErrorResult(failure) }}
		var dials atomic.Int32
		m := newMux("", &ClientOption{}, (*mockWire)(nil), dead, func(context.Context) wire {
			if dials.Add(1) == 1 {
				close(started)
				<-release
				return dead
			}
			return &mockWire{}
		}, nil)
		defer m.Close()
		owner := make(chan error, 1)
		go func() { owner <- m.Dial() }()
		<-started
		waiter := make(chan error, 1)
		go func() { waiter <- m.Do(t.Context(), cmds.PingCmd).Error() }()
		synctest.Wait()
		close(release)
		if a, b := <-owner, <-waiter; a != failure || b != failure {
			t.Fatalf("dial errors: owner=%v waiter=%v", a, b)
		}
		if err := m.Do(t.Context(), cmds.PingCmd).Error(); err != nil || dials.Load() != 2 {
			t.Fatalf("retry: err=%v dials=%d", err, dials.Load())
		}
	})
}

func TestMuxDialWaiterOperations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		m := newMux("", &ClientOption{}, (*pipe)(nil), deadFn(), func(context.Context) wire {
			close(started)
			<-release
			return epipeFn(ErrClosing)
		}, nil)
		defer m.Close()
		owner := make(chan error, 1)
		go func() { owner <- m.Dial() }()
		defer func() {
			close(release)
			if err := <-owner; err != nil {
				t.Errorf("dial: %v", err)
			}
		}()
		<-started
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		b := cmds.NewBuilder(cmds.NoSlot)
		a, bkey := b.Get().Key("a").Cache(), b.Get().Key("b").Cache()
		if err := m.DoCache(ctx, a, time.Minute).Error(); err != context.Canceled {
			t.Errorf("DoCache: %v", err)
		}
		if err := m.Receive(ctx, b.Subscribe().Channel("a").Build(), nil); err != context.Canceled {
			t.Errorf("Receive: %v", err)
		}
		for name, rs := range map[string]*valkeyresults{
			"DoMulti":      m.DoMulti(ctx, Completed(a), Completed(bkey)),
			"DoMultiCache": m.DoMultiCache(ctx, CT(a, time.Minute), CT(bkey, time.Minute)),
		} {
			if len(rs.s) != 2 || rs.s[0].Error() != context.Canceled || rs.s[1].Error() != context.Canceled {
				t.Errorf("%s: expected cancellation for both results, got %v", name, rs.s)
			}
		}
	})
}

func TestMuxDialOwnerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	m := makeMux("", &ClientOption{}, func(ctx context.Context, _ string, _ *ClientOption) (net.Conn, error) {
		close(started)
		<-ctx.Done()
		return nil, errors.New("dial failed after cancellation")
	})
	defer m.Close()
	result := make(chan error, 1)
	go func() { result <- m.Do(ctx, cmds.NewBuilder(cmds.NoSlot).Get().Key("a").Build()).Error() }()
	<-started
	cancel()
	if err := <-result; err != context.Canceled {
		t.Fatalf("owner error = %v, want context.Canceled", err)
	}
}
