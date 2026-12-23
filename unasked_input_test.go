package zmq4_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

// rawPeer connects to ep as a socket of the given type, with no socket logic.
func rawPeer(t *testing.T, ep, socketType string) *conn.Conn {
	t.Helper()
	raw, err := net.Dial("tcp", ep[len("tcp://"):])
	if err != nil {
		t.Fatal(err)
	}
	c, err := conn.ClientHandshake(psCtx(t), raw, null.New(wire.Metadata{
		{Name: []byte("Socket-Type"), Value: []byte(socketType)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func write(t *testing.T, c *conn.Conn, parts ...string) {
	t.Helper()
	var body [][]byte
	for _, p := range parts {
		body = append(body, []byte(p))
	}
	if err := c.WriteMsg(nil, body); err != nil {
		t.Fatal(err)
	}
}

func waitDisconnected(t *testing.T, events <-chan zmq4.SocketEvent) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.Type == zmq4.EventDisconnected {
				return
			}
		case <-deadline:
			t.Fatal("the socket never noticed that the peer left")
		}
	}
}

// A peer that sends what was not asked for, and leaves, must not be kept.
func TestUnaskedInputDoesNotPinThePeer(t *testing.T) {
	for name, tc := range map[string]struct {
		peer string
		new  func(...zmq4.Option) msgSocket
	}{
		"PUSH": {"PULL", func(o ...zmq4.Option) msgSocket { return zmq4.NewPUSH(o...) }},
		"REQ":  {"REP", func(o ...zmq4.Option) msgSocket { return zmq4.NewREQ(o...) }},
	} {
		t.Run(name, func(t *testing.T) {
			events := make(chan zmq4.SocketEvent, 64)
			ep := freeEndpoint(t)
			s := tc.new(zmq4.WithRcvHWM(1), zmq4.WithMonitor(events))
			bindAt(t, s, ep)
			t.Cleanup(func() { s.Close() })
			c := rawPeer(t, ep, tc.peer)
			for range 5 {
				write(t, c, "", "junk")
			}
			c.Close()
			waitDisconnected(t, events)
			// With the peer gone there is nobody to send to.
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			if err := s.Send(ctx, zmq4.NewStringMsg("m")); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Send = %v, want the deadline", err)
			}
		})
	}
}

// What arrived before the request cannot be its reply.
func TestREQDropsUnaskedMessages(t *testing.T) {
	ep := freeEndpoint(t)
	req := zmq4.NewREQ(zmq4.WithRcvHWM(1))
	bindAt(t, req, ep)
	t.Cleanup(func() { req.Close() })
	rep := rawPeer(t, ep, "REP")
	for range 3 {
		write(t, rep, "", "junk")
	}
	time.Sleep(100 * time.Millisecond)
	for _, want := range []string{"first", "second"} {
		if err := req.Send(psCtx(t), zmq4.NewStringMsg("request")); err != nil {
			t.Fatal(err)
		}
		for range 2 { // the delimiter and the body
			if _, err := rep.ReadFrame(); err != nil {
				t.Fatal(err)
			}
		}
		write(t, rep, "", want)
		write(t, rep, "", "surplus")
		m, err := req.Recv(psCtx(t))
		if err != nil || string(m[0]) != want {
			t.Fatalf("Recv = %q, %v; want %q", m, err, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
