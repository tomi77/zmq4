package zmq4_test

import (
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// PUB and XPUB never block in Send, so they are always writable.
func TestPollOutOnPublishers(t *testing.T) {
	for name, s := range map[string]socket{"PUB": zmq4.NewPUB(), "XPUB": zmq4.NewXPUB()} {
		t.Run(name, func(t *testing.T) {
			defer s.Close()
			p := zmq4.NewPoller()
			if err := p.Add(s, zmq4.POLLIN|zmq4.POLLOUT); err != nil {
				t.Fatal(err)
			}
			ready, err := p.Poll(0)
			if err != nil || len(ready) != 1 || ready[0].Events != zmq4.POLLOUT {
				t.Fatalf("Poll = %v, %v; want POLLOUT only", ready, err)
			}
		})
	}
}

func TestPollClosedPublisher(t *testing.T) {
	pub := zmq4.NewPUB()
	p := zmq4.NewPoller()
	if err := p.Add(pub, zmq4.POLLOUT); err != nil {
		t.Fatal(err)
	}
	pub.Close()
	if ready, err := p.Poll(time.Second); err != zmq4.ErrClosed {
		t.Fatalf("Poll = %v, %v; want ErrClosed", ready, err)
	}
}

// A subscription waiting in XPUB wakes a Poll that is already blocked, and one
// that starts afterwards, until Recv has taken it.
func TestPollInOnXPUB(t *testing.T) {
	ep := freeEndpoint(t)
	xpub := zmq4.NewXPUB()
	bindAt(t, xpub, ep)
	sub := zmq4.NewSUB()
	connectTo(t, sub, ep)
	p := zmq4.NewPoller()
	if err := p.Add(xpub, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}

	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = sub.Subscribe("a")
	}()
	for _, timeout := range []time.Duration{2 * time.Second, 0} {
		ready, err := p.Poll(timeout)
		if err != nil || len(ready) != 1 || ready[0].Events != zmq4.POLLIN {
			t.Fatalf("Poll(%v) = %v, %v; want POLLIN", timeout, ready, err)
		}
	}
	if _, err := xpub.Recv(psCtx(t)); err != nil {
		t.Fatal(err)
	}
	if ready, err := p.Poll(0); err != nil || len(ready) != 0 {
		t.Fatalf("Poll after Recv = %v, %v; want nothing", ready, err)
	}
}
