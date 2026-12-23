package zmq4_test

import (
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// A cancel of a topic that is not subscribed stays here: a libzmq proxy would
// take it out of another subscriber's count.
func TestUnmatchedCancelIsNotSent(t *testing.T) {
	type socketWithSubs interface {
		subscriber
		Unsubscribe(string) error
	}
	xsub := zmq4.NewXSUB()
	for name, c := range map[string]struct {
		s      socketWithSubs
		cancel func() error
	}{
		"XSUB.Send": {xsub, func() error { return xsub.Send(psCtx(t), zmq4.NewStringMsg("\x00x")) }},
		"XSUB":      {zmq4.NewXSUB(), nil},
		"SUB":       {zmq4.NewSUB(), nil},
	} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			bindAt(t, c.s, ep)
			got := readBodies(dialAsPUB(t, ep))
			time.Sleep(50 * time.Millisecond)
			cancel := c.cancel
			if cancel == nil {
				cancel = func() error { return c.s.Unsubscribe("x") }
			}
			for _, step := range []func() error{
				cancel,
				func() error { return c.s.Subscribe("x") },
				cancel,
				cancel,
				func() error { return c.s.Subscribe("end") },
			} {
				if err := step(); err != nil {
					t.Fatal(err)
				}
			}
			for _, want := range []string{"\x01x", "\x00x", "\x01end"} {
				if frame := <-got; frame != want {
					t.Fatalf("sent %q, want %q", frame, want)
				}
			}
		})
	}
}
