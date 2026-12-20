package valkey

import (
	"bufio"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

func expectAuthRefreshHandshake(mock *valkeyMock) {
	mock.Expect("HELLO", "3", "AUTH", "ua", "pa").
		Reply(slicemsg('%', []ValkeyMessage{strmsg('+', "proto"), {typ: ':', intlen: 3}}))
	mock.Expect("CLIENT", "TRACKING", "ON", "OPTIN").ReplyString("OK")
	mock.Expect("CLIENT", "SETINFO", "LIB-NAME", LibName).ReplyError("UNKNOWN COMMAND")
	mock.Expect("CLIENT", "SETINFO", "LIB-VER", LibVer).ReplyError("UNKNOWN COMMAND")
}

func waitAuthRefreshAt(t *testing.T, ctx context.Context, p *pipe, at time.Time) {
	t.Helper()
	for got := p.authRefreshAt.Load(); !got.Equal(at); got = p.authRefreshAt.Load() {
		select {
		case <-ctx.Done():
			t.Fatal("auth refresh did not finish")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// The server may never reply to a refresh AUTH: Redis 7.2+ and Valkey before 8.1.3 drop a
// rejected AUTH's error when the connection has other replies pending (redis/redis#15640), and
// a module auth may leave an AUTH on a subscribed RESP3 connection unanswered
// (valkey-io/valkey#4862). Later replies must still reach their own callers.
func TestAuthRefreshReplyMayNeverCome(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())
	builder := cmds.NewBuilder(cmds.NoSlot)
	// A replica with replica-serve-stale-data no and its primary link down still runs AUTH,
	// which has the STALE flag, but rejects the hidden PING.
	const masterDown = "-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'."
	for _, tc := range []struct {
		name  string
		reply string // the refresh AUTH's reply, none if empty
		ping  string // the PING's reply, +PONG if empty
	}{
		{name: "Unanswered"},
		{name: "Answered", reply: "+OK"},
		{name: "Rejected", reply: "-WRONGPASS invalid username-password pair or user is disabled."},
		{name: "Unanswered On Stale Replica", ping: masterDown},
		{name: "Answered On Stale Replica", reply: "+OK", ping: masterDown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n1, n2 := net.Pipe()
			mock := &valkeyMock{buf: bufio.NewReader(n2), conn: n2, t: t}
			authSent := make(chan struct{})
			go func() {
				expectAuthRefreshHandshake(mock)
				for {
					m, err := mock.ReadMessage()
					if err != nil {
						return
					}
					args := m.values()
					var reply ValkeyMessage
					switch args[0].string() {
					case "AUTH":
						close(authSent)
						if tc.reply == "" {
							continue
						}
						reply = strmsg(tc.reply[0], tc.reply[1:])
					case "PING":
						reply = strmsg('+', "PONG")
						if tc.ping != "" {
							reply = strmsg(tc.ping[0], tc.ping[1:])
						}
					case "GET":
						reply = strmsg('$', "value-of-"+args[1].string())
					case "SUBSCRIBE":
						reply = slicemsg('>', []ValkeyMessage{strmsg('+', "subscribe"), strmsg('+', args[1].string()), {typ: ':', intlen: 1}})
					default:
						reply = strmsg('-', "ERR unknown command")
					}
					if write(n2, reply) != nil {
						return
					}
				}
			}()
			far := time.Now().Add(time.Hour)
			var calls atomic.Int64
			p, err := newPipe(context.Background(), func(ctx context.Context) (net.Conn, error) { return n1, nil }, &ClientOption{
				AlwaysPipelining: true,
				AuthCredentialsFn: func(AuthCredentialsContext) (AuthCredentials, error) {
					if calls.Add(1) == 1 {
						return AuthCredentials{Username: "ua", Password: "pa", RefreshAfter: time.Now().Add(10 * time.Millisecond)}, nil
					}
					return AuthCredentials{Username: "ua", Password: "pa2", RefreshAfter: far}, nil
				},
			})
			if err != nil {
				t.Fatalf("pipe setup failed: %v", err)
			}
			defer func() {
				p.Close()
				mock.Close()
				n1.Close()
				n2.Close()
			}()
			select {
			case <-authSent:
			case <-time.After(time.Second):
				t.Fatal("auth refresh was not sent")
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			for _, k := range []string{"k1", "k2"} {
				if v, err := p.Do(ctx, builder.Get().Key(k).Build()).ToString(); err != nil || v != "value-of-"+k {
					t.Fatalf("GET %s = %q, %v", k, v, err)
				}
			}
			if err := p.Do(ctx, builder.Subscribe().Channel("b").Build()).Error(); err != nil {
				t.Fatalf("SUBSCRIBE b = %v", err)
			}
			if v, err := p.Do(ctx, builder.Get().Key("k3").Build()).ToString(); err != nil || v != "value-of-k3" {
				t.Fatalf("GET k3 after SUBSCRIBE = %q, %v", v, err)
			}
			waitAuthRefreshAt(t, ctx, p, far)
			if err := p.Error(); err != nil {
				t.Fatalf("pipe closed: %v", err)
			}
		})
	}
}

// A refresh can land between a dedicated client's MULTI and EXEC. The server then queues the
// AUTH and its hidden PING, and both reply QUEUED.
func TestAuthRefreshInsideMulti(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())
	builder := cmds.NewBuilder(cmds.NoSlot)
	n1, n2 := net.Pipe()
	mock := &valkeyMock{buf: bufio.NewReader(n2), conn: n2, t: t}
	inMulti := make(chan struct{})
	go func() {
		expectAuthRefreshHandshake(mock)
		mock.Expect("MULTI").ReplyString("OK")
		mock.Expect("AUTH", "ua", "pa2").ReplyString("QUEUED")
		mock.Expect("PING").ReplyString("QUEUED")
		mock.Expect("SET", "k", "v").ReplyString("QUEUED")
		mock.Expect("EXEC").Reply(slicemsg('*', []ValkeyMessage{strmsg('+', "OK"), strmsg('+', "PONG"), strmsg('+', "OK")}))
	}()
	far := time.Now().Add(time.Hour)
	var calls atomic.Int64
	p, err := newPipe(context.Background(), func(ctx context.Context) (net.Conn, error) { return n1, nil }, &ClientOption{
		AlwaysPipelining: true,
		AuthCredentialsFn: func(AuthCredentialsContext) (AuthCredentials, error) {
			if calls.Add(1) == 1 {
				return AuthCredentials{Username: "ua", Password: "pa", RefreshAfter: time.Now().Add(10 * time.Millisecond)}, nil
			}
			<-inMulti
			return AuthCredentials{Username: "ua", Password: "pa2", RefreshAfter: far}, nil
		},
	})
	if err != nil {
		t.Fatalf("pipe setup failed: %v", err)
	}
	defer func() {
		p.Close()
		mock.Close()
		n1.Close()
		n2.Close()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Do(ctx, builder.Multi().Build()).Error(); err != nil {
		t.Fatalf("MULTI = %v", err)
	}
	close(inMulti)
	waitAuthRefreshAt(t, ctx, p, far)
	if v, err := p.Do(ctx, builder.Set().Key("k").Value("v").Build()).ToString(); err != nil || v != "QUEUED" {
		t.Fatalf("SET = %q, %v", v, err)
	}
	if vs, err := p.Do(ctx, builder.Exec().Build()).ToArray(); err != nil || len(vs) != 3 {
		t.Fatalf("EXEC = %v, %v", vs, err)
	}
	if err := p.Error(); err != nil {
		t.Fatalf("pipe closed: %v", err)
	}
}

// A refresh whose RefreshAfter is already due sends the next AUTH as soon as the previous AUTH's
// reply is read, which can be before the reply of the previous hidden PING. Inside a MULTI, both
// replies are QUEUED, so the reader must take the PING's reply before the waiting AUTH's.
func TestAuthRefreshBackToBackInsideMulti(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())
	builder := cmds.NewBuilder(cmds.NoSlot)
	n1, n2 := net.Pipe()
	mock := &valkeyMock{buf: bufio.NewReader(n2), conn: n2, t: t}
	inMulti := make(chan struct{})
	go func() {
		expectAuthRefreshHandshake(mock)
		mock.Expect("MULTI").ReplyString("OK")
		mock.Expect("AUTH", "ua", "pa2").ReplyString("QUEUED")
		mock.Expect("PING")
		mock.Expect("AUTH", "ua", "pa3")
		mock.Expect("PING").ReplyString("QUEUED", "QUEUED", "QUEUED") // the first PING, the second AUTH and PING
		mock.Expect("SET", "k", "v").ReplyString("QUEUED")
		mock.Expect("EXEC").Reply(slicemsg('*', []ValkeyMessage{
			strmsg('+', "OK"), strmsg('+', "PONG"), strmsg('+', "OK"), strmsg('+', "PONG"), strmsg('+', "OK"),
		}))
	}()
	far := time.Now().Add(time.Hour)
	var calls atomic.Int64
	p, err := newPipe(context.Background(), func(ctx context.Context) (net.Conn, error) { return n1, nil }, &ClientOption{
		AlwaysPipelining: true,
		AuthCredentialsFn: func(AuthCredentialsContext) (AuthCredentials, error) {
			switch calls.Add(1) {
			case 1:
				return AuthCredentials{Username: "ua", Password: "pa", RefreshAfter: time.Now().Add(10 * time.Millisecond)}, nil
			case 2:
				<-inMulti
				return AuthCredentials{Username: "ua", Password: "pa2", RefreshAfter: time.Now()}, nil
			}
			return AuthCredentials{Username: "ua", Password: "pa3", RefreshAfter: far}, nil
		},
	})
	if err != nil {
		t.Fatalf("pipe setup failed: %v", err)
	}
	defer func() {
		p.Close()
		mock.Close()
		n1.Close()
		n2.Close()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Do(ctx, builder.Multi().Build()).Error(); err != nil {
		t.Fatalf("MULTI = %v", err)
	}
	close(inMulti)
	waitAuthRefreshAt(t, ctx, p, far)
	if v, err := p.Do(ctx, builder.Set().Key("k").Value("v").Build()).ToString(); err != nil || v != "QUEUED" {
		t.Fatalf("SET = %q, %v", v, err)
	}
	if vs, err := p.Do(ctx, builder.Exec().Build()).ToArray(); err != nil || len(vs) != 5 {
		t.Fatalf("EXEC = %v, %v", vs, err)
	}
	if err := p.Error(); err != nil {
		t.Fatalf("pipe closed: %v", err)
	}
}
