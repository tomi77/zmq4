package zmq4_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func finalEvents(events <-chan zmq4.SocketEvent) (n int) {
	for ev := range events {
		if ev.Type == zmq4.EventDisconnected || ev.Type == zmq4.EventClosed {
			n++
		}
	}
	return n
}

// Recv may learn of the loss before the socket does. Closing at once must still
// report the connection, once.
func TestCloseRightAfterRecvSawThePeerLeave(t *testing.T) {
	t.Run("REQ", func(t *testing.T) {
		for round, end := 0, time.Now().Add(time.Second); time.Now().Before(end); round++ {
			name := fmt.Sprintf("inproc://gone-req-%d", round)
			events := make(chan zmq4.SocketEvent, 32)
			rep, req := zmq4.NewREP(), zmq4.NewREQ(zmq4.WithMonitor(events))
			bindAt(t, rep, name)
			connectTo(t, req, name)
			if err := req.Send(psCtx(t), zmq4.NewStringMsg("q")); err != nil {
				t.Fatal(err)
			}
			go rep.Close()
			_, err := req.Recv(psCtx(t))
			req.Close()
			if n := finalEvents(events); err == nil || n != 1 {
				t.Fatalf("round %d: Recv = %v, %d final events", round, err, n)
			}
		}
	})
	t.Run("PULL", func(t *testing.T) {
		for round, end := 0, time.Now().Add(2*time.Second); time.Now().Before(end); round++ {
			name := fmt.Sprintf("inproc://gone-pull-%d", round)
			events := make(chan zmq4.SocketEvent, 32)
			push, pull := zmq4.NewPUSH(), zmq4.NewPULL(zmq4.WithMonitor(events))
			bindAt(t, push, name)
			connectTo(t, pull, name)
			got := make(chan struct{})
			go func() {
				defer close(got)
				pull.Recv(within(t, 200*time.Microsecond)) //nolint:errcheck // there is nothing to receive
			}()
			push.Close()
			<-got
			pull.Close()
			if n := finalEvents(events); n != 1 {
				t.Fatalf("round %d: %d final events", round, n)
			}
		}
	})
}
