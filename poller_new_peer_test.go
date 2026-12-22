package zmq4_test

import (
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// A Poll that is already blocked must notice a peer that connects afterwards.
func TestPollSeesPeerThatJoinsWhileBlocked(t *testing.T) {
	// pollWhile runs Poll, calls join once it is blocked, and reports whether
	// Poll returned the socket.
	pollWhile := func(t *testing.T, s any, events zmq4.Events, join func()) {
		t.Helper()
		p := zmq4.NewPoller()
		if err := p.Add(s, events); err != nil {
			t.Fatal(err)
		}
		type result struct {
			ready []zmq4.Event
			err   error
		}
		got := make(chan result, 1)
		go func() {
			ready, err := p.Poll(3 * time.Second)
			got <- result{ready, err}
		}()
		time.Sleep(100 * time.Millisecond) // let Poll block
		join()
		if r := <-got; r.err != nil || len(r.ready) != 1 {
			t.Fatalf("Poll = %v, %v; want one ready socket", r.ready, r.err)
		}
	}

	t.Run("POLLIN with a silent peer already connected", func(t *testing.T) {
		pull, first, second := zmq4.NewPULL(), zmq4.NewPUSH(), zmq4.NewPUSH()
		t.Cleanup(func() { second.Close(); first.Close(); pull.Close() })
		ep := freeEndpoint(t)
		if err := pull.Bind(psCtx(t), ep); err != nil {
			t.Fatal(err)
		}
		if err := first.Connect(psCtx(t), ep); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)

		pollWhile(t, pull, zmq4.POLLIN, func() {
			if err := second.Connect(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			if err := second.Send(psCtx(t), zmq4.NewStringMsg("late")); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("POLLOUT with no peers yet", func(t *testing.T) {
		push, pull := zmq4.NewPUSH(), zmq4.NewPULL()
		t.Cleanup(func() { push.Close(); pull.Close() })
		ep := freeEndpoint(t)
		if err := push.Bind(psCtx(t), ep); err != nil {
			t.Fatal(err)
		}

		pollWhile(t, push, zmq4.POLLOUT, func() {
			if err := pull.Connect(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
		})
	})
}
