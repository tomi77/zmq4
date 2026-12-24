package zmq4_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

// Connect returns at once when nobody listens, and connects later.
func TestConnectRetryBeforeTheServerIsThere(t *testing.T) {
	for _, transport := range []string{"tcp", "ipc"} {
		t.Run(transport, func(t *testing.T) {
			ep := freeEndpoint(t)
			if transport == "ipc" {
				// Short, as the path of a unix socket has to be.
				dir, err := os.MkdirTemp("", "z")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { os.RemoveAll(dir) })
				ep = "ipc://" + filepath.Join(dir, "s")
			}
			client := zmq4.NewDEALER(quickReconnect, zmq4.WithConnectRetry())
			connectTo(t, client, ep)
			// What is sent meanwhile is queued, as while reconnecting.
			sendNumbered(t, client, 3)

			server := zmq4.NewROUTER()
			defer server.Close()
			time.Sleep(lossSeen)
			bindAt(t, server, ep)
			for _, want := range []string{"0", "1", "2"} {
				if got := recvBody(t, server); got != want {
					t.Fatalf("got %q, want %q", got, want)
				}
			}
		})
	}
}

// With WithImmediate nothing is queued before the connection either.
func TestConnectRetryWithImmediate(t *testing.T) {
	ep := freeEndpoint(t)
	client := zmq4.NewDEALER(quickReconnect, zmq4.WithConnectRetry(), zmq4.WithImmediate())
	connectTo(t, client, ep)
	if err := sendWithin(client, lossSeen, []byte("stale")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send without a connection: %v", err)
	}
	server := zmq4.NewROUTER()
	defer server.Close()
	bindAt(t, server, ep)
	if err := sendWithin(client, 3*time.Second, []byte("fresh")); err != nil {
		t.Fatal(err)
	}
	if got := recvBody(t, server); got != "fresh" {
		t.Errorf("got %q", got)
	}
}

// The other socket types connect the same way.
func TestConnectRetrySocketTypes(t *testing.T) {
	ep := freeEndpoint(t)
	sub := zmq4.NewSUB(quickReconnect, zmq4.WithConnectRetry())
	sub.Subscribe("t")
	connectTo(t, sub, ep)
	pub := zmq4.NewPUB()
	defer pub.Close()
	bindAt(t, pub, ep)
	received := make(chan error, 1)
	go func() {
		_, err := sub.Recv(psCtx(t))
		received <- err
	}()
	for done := false; !done; {
		if err := pub.Send(psCtx(t), zmq4.NewStringMsg("t")); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-received:
			if err != nil {
				t.Fatal(err)
			}
			done = true
		case <-time.After(10 * time.Millisecond):
		}
	}

	ep = freeEndpoint(t)
	req := zmq4.NewREQ(quickReconnect, zmq4.WithConnectRetry())
	connectTo(t, req, ep)
	if err := sendWithin(req, lossSeen, []byte("early")); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("REQ.Send without a connection: %v", err)
	}
	router := zmq4.NewROUTER(quickReconnect, zmq4.WithConnectRetry())
	connectTo(t, router, freeEndpoint(t))
	err := router.Send(psCtx(t), zmq4.NewMsg([]byte("who"), []byte("x")))
	if !errors.Is(err, zmq4.ErrNoRoute) {
		t.Errorf("ROUTER.Send without a connection: %v", err)
	}
}

// What cannot get better by trying again is returned at once.
func TestConnectRetryReturnsWhatIsWrong(t *testing.T) {
	ok := freeEndpoint(t)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		ep   string
		opt  zmq4.Option
		want string
	}{
		{"scheme", nil, "udp://127.0.0.1:1", nil, "unknown"},
		{"no scheme", nil, "127.0.0.1:1", nil, "endpoint"},
		{"no port", nil, "tcp://127.0.0.1", nil, "port"},
		{"port out of range", nil, "tcp://127.0.0.1:99999", nil, "port"},
		{"wildcard host", nil, "tcp://*:1", nil, "host"},
		{"empty ipc path", nil, "ipc://", nil, "malformed"},
		{"long ipc path", nil, "ipc:///" + strings.Repeat("x", 200), nil, "ipc path"},
		{"server option", nil, ok, zmq4.WithPLAINServer(nil), "security"},
		{"cancelled ctx", cancelled, ok, nil, "canceled"},
	} {
		opts := []zmq4.Option{zmq4.WithConnectRetry()}
		if tc.opt != nil {
			opts = append(opts, tc.opt)
		}
		s := zmq4.NewDEALER(opts...)
		ctx := tc.ctx
		if ctx == nil {
			ctx = psCtx(t)
		}
		err := s.Connect(ctx, tc.ep)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error naming %q", tc.name, err, tc.want)
		}
		s.Close()
		if err := s.Connect(psCtx(t), ok); !errors.Is(err, zmq4.ErrClosed) {
			t.Errorf("%s: Connect after Close: %v", tc.name, err)
		}
	}
}

func pending(events <-chan zmq4.SocketEvent) (seen []zmq4.SocketEvent) {
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return seen
			}
			seen = append(seen, ev)
		default:
			return seen
		}
	}
}

func TestConnectRetryEndsAtClose(t *testing.T) {
	for _, linger := range []time.Duration{0, lossSeen} {
		events := make(chan zmq4.SocketEvent, 256)
		s := zmq4.NewDEALER(quickReconnect, zmq4.WithConnectRetry(), zmq4.WithLinger(linger), zmq4.WithMonitor(events))
		connectTo(t, s, freeEndpoint(t))
		sendNumbered(t, s, 1)
		time.Sleep(lossSeen)
		start := time.Now()
		s.Close()
		if d := time.Since(start); d > linger+time.Second {
			t.Errorf("linger %v: Close took %v", linger, d)
		}
		failed, stopped := 0, false
		for ev := range events { // the channel is closed, so nothing tries on
			failed += btoi(ev.Type == zmq4.EventConnectFailed)
			stopped = stopped || ev.Type == zmq4.EventMonitorStopped
		}
		if failed < 2 || !stopped {
			t.Errorf("linger %v: %d failed attempts, stopped %v", linger, failed, stopped)
		}
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func TestConnectRetryEndsWhenRefused(t *testing.T) {
	ep := freeEndpoint(t)
	events := make(chan zmq4.SocketEvent, 256)
	s := zmq4.NewDEALER(quickReconnect, zmq4.WithConnectRetry(), zmq4.WithPLAIN("u", "p"), zmq4.WithMonitor(events))
	connectTo(t, s, ep)
	sendNumbered(t, s, 1)
	server := zmq4.NewROUTER(zmq4.WithPLAINServer(func([]byte, []byte) error { return errors.New("no") }))
	defer server.Close()
	bindAt(t, server, ep)
	time.Sleep(lossSeen)

	refused, dials := false, 0
	for _, ev := range pending(events) {
		refused = refused || ev.Type == zmq4.EventHandshakeFailed && errors.Is(ev.Err, zmq4.ErrPeerRefused)
		dials += btoi(ev.Type == zmq4.EventConnected)
	}
	if !refused || dials != 1 {
		t.Errorf("refused %v after %d dials, want true after 1", refused, dials)
	}
	// Nothing is kept for an endpoint that was given up.
	if err := sendWithin(s, lossSeen, []byte("x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Send after the refusal: %v", err)
	}
}

// Without reconnecting there is nothing to retry with, and inproc is not
// affected: Connect behaves as without the option.
func TestConnectRetryWithoutEffect(t *testing.T) {
	s := zmq4.NewDEALER(zmq4.WithConnectRetry(), zmq4.WithReconnect(0, 0))
	defer s.Close()
	if err := s.Connect(psCtx(t), freeEndpoint(t)); err == nil {
		t.Error("WithReconnect(0, 0): Connect succeeded with nobody listening")
	}
	p := zmq4.NewDEALER(zmq4.WithConnectRetry())
	defer p.Close()
	ctx, cancel := context.WithTimeout(context.Background(), lossSeen)
	defer cancel()
	if err := p.Connect(ctx, "inproc://retry-nobody"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("inproc: %v, want to wait for the Bind", err)
	}
}

// The first connection made in the background can be turned away as well, and
// with WithImmediate nothing is taken for it until the peer has confirmed it.
func TestConnectRetryWithImmediateWaitsForThePeerToTakeIt(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	received := make(chan int, 1)
	go func() {
		for i := 0; ; i++ {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, err = conn.ServerHandshake(ctx, raw,
				null.New(wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("ROUTER")}}))
			cancel()
			if err != nil {
				raw.Close()
				continue
			}
			t.Cleanup(func() { raw.Close() })
			go func() {
				if i == 0 { // turned away, once the client had time to write
					time.Sleep(200 * time.Millisecond)
					raw.Close()
				} else if readUntil(raw, "command") {
					received <- i
				}
			}()
		}
	}()

	client := zmq4.NewDEALER(quickReconnect, zmq4.WithConnectRetry(), zmq4.WithImmediate(),
		zmq4.WithHandshakeTimeout(500*time.Millisecond))
	connectTo(t, client, "tcp://"+ln.Addr().String())
	if err := sendWithin(client, 5*time.Second, []byte("command")); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-received:
		if n != 1 {
			t.Errorf("received on connection %d, want 1", n)
		}
	case <-time.After(3 * time.Second):
		t.Error("the message was lost")
	}
}

// A PAIR has one place for a peer, also while it is still being dialled.
func TestConnectRetryPAIRHasOnePlace(t *testing.T) {
	ep := freeEndpoint(t)
	pair := zmq4.NewPAIR(quickReconnect, zmq4.WithConnectRetry())
	connectTo(t, pair, ep)
	if err := pair.Connect(psCtx(t), freeEndpoint(t)); !errors.Is(err, zmq4.ErrPairAlreadyConnected) {
		t.Errorf("second Connect: %v", err)
	}

	// A refusal gives the place up.
	refusing := zmq4.NewPAIR(zmq4.WithPLAINServer(nil))
	defer refusing.Close()
	bindAt(t, refusing, ep)
	refused := zmq4.NewPAIR(quickReconnect, zmq4.WithConnectRetry(), zmq4.WithPLAIN("u", "p"))
	connectTo(t, refused, ep)
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		err := refused.Connect(psCtx(t), ep)
		if err == nil {
			break
		}
		if !errors.Is(err, zmq4.ErrPairAlreadyConnected) || time.Now().After(deadline) {
			t.Fatalf("Connect after the refusal: %v", err)
		}
	}
}
