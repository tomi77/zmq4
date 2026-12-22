package zmq4_test

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

// dialAsPUB connects to a bound subscriber and completes the handshake. The
// returned connection reads nothing until the test asks it to.
func dialAsPUB(t *testing.T, endpoint string) *conn.Conn {
	t.Helper()
	raw, err := net.Dial("tcp", strings.TrimPrefix(endpoint, "tcp://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { raw.Close() })
	mech := null.New(wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("PUB")}})
	c, err := conn.ClientHandshake(psCtx(t), raw, mech)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

var bigTopic = strings.Repeat("x", 256<<10)

func TestXSUBSendHonoursContext(t *testing.T) {
	ep := freeEndpoint(t)
	xsub := zmq4.NewXSUB(zmq4.WithSndHWM(1))
	t.Cleanup(func() { xsub.Close() })
	if err := xsub.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	dialAsPUB(t, ep)
	time.Sleep(50 * time.Millisecond)

	sendUntilBlocked(t, xsub.Send, zmq4.NewMsg([]byte("\x01"+bigTopic)))
}

// Subscriptions are not subject to the Drop policy.
func TestSubscriptionsSurviveDropPolicy(t *testing.T) {
	ep := freeEndpoint(t)
	sub := zmq4.NewSUB(zmq4.WithSndHWM(1), zmq4.WithSndHWMPolicy(zmq4.Drop))
	t.Cleanup(func() { sub.Close() })
	if err := sub.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	c := dialAsPUB(t, ep)
	time.Sleep(50 * time.Millisecond)

	const n = 64
	done := make(chan error, 1)
	go func() {
		for i := range n {
			if err := sub.Subscribe(fmt.Sprintf("%d-%s", i, bigTopic)); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for i := range n {
		f, err := c.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("\x01%d-", i); !strings.HasPrefix(string(f.Body), want) {
			t.Fatalf("frame %d starts with %q, want %q", i, f.Body[:8], want)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type subscriber interface {
	socket
	Subscribe(string) error
}

func subscribers() map[string]func() subscriber {
	return map[string]func() subscriber{
		"SUB":  func() subscriber { return zmq4.NewSUB() },
		"XSUB": func() subscriber { return zmq4.NewXSUB() },
	}
}

// replayStuck returns the peer of a bound subscriber that is in the middle of
// replaying its subscriptions and is not being read from.
func replayStuck(t *testing.T, s subscriber) *conn.Conn {
	t.Helper()
	ep := freeEndpoint(t)
	for i := range 64 {
		if err := s.Subscribe(fmt.Sprintf("%d-%s", i, bigTopic)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	c := dialAsPUB(t, ep)
	if _, err := c.ReadFrame(); err != nil { // the replay has started
		t.Fatal(err)
	}
	return c
}

func TestSubscribeDuringReplayReachesPeer(t *testing.T) {
	for name, newSocket := range subscribers() {
		t.Run(name, func(t *testing.T) {
			s := newSocket()
			t.Cleanup(func() { s.Close() })
			c := replayStuck(t, s)

			done := make(chan error, 1)
			go func() { done <- s.Subscribe("late") }()
			time.Sleep(100 * time.Millisecond)

			timer := time.AfterFunc(3*time.Second, func() { c.Close() })
			defer timer.Stop()
			for {
				f, err := c.ReadFrame()
				if err != nil {
					t.Fatalf("the subscription made during the replay never arrived: %v", err)
				}
				if string(f.Body) == "\x01late" {
					break
				}
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCloseDuringReplayReturns(t *testing.T) {
	for name, newSocket := range subscribers() {
		t.Run(name, func(t *testing.T) {
			s := newSocket()
			replayStuck(t, s)
			closed := make(chan struct{})
			go func() { s.Close(); close(closed) }()
			select {
			case <-closed:
			case <-time.After(3 * time.Second):
				t.Fatal("Close hangs while replaying subscriptions")
			}
		})
	}
}
