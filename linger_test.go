package zmq4_test

import (
	"context"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func sendPayloads(t *testing.T, send func(context.Context, zmq4.Message) error, n int) {
	t.Helper()
	for range n {
		if err := send(psCtx(t), zmq4.NewMsg(make([]byte, 1024))); err != nil {
			t.Fatal(err)
		}
	}
}

// closeWithin closes s and fails if that takes longer than limit.
func closeWithin(t *testing.T, s interface{ Close() error }, limit time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		s.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("Close still running after %v", limit)
	}
}

// With linger, everything Send accepted is delivered although Close follows at
// once.
func TestLingerDeliversQueuedMessages(t *testing.T) {
	const n = 1000
	for _, transport := range []string{"tcp", "inproc"} {
		t.Run(transport, func(t *testing.T) {
			pull := zmq4.NewPULL(zmq4.WithRcvHWM(10))
			push := zmq4.NewPUSH(zmq4.WithLinger(5 * time.Second))
			t.Cleanup(func() { push.Close(); pull.Close() })
			ep := testEndpoint(t, transport)
			if err := pull.Bind(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			if err := push.Connect(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			sendPayloads(t, push.Send, n)
			closed := make(chan struct{})
			go func() {
				push.Close()
				close(closed)
			}()
			recvN(t, pull.Recv, n)
			<-closed
		})
	}

	// Connect and send before the accepting side has registered the peer.
	t.Run("inproc/send right after connect", func(t *testing.T) {
		for i := range 50 {
			pull := zmq4.NewPULL()
			push := zmq4.NewPUSH(zmq4.WithLinger(time.Second))
			ep := testEndpoint(t, "inproc") + string(rune('a'+i))
			if err := pull.Bind(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			if err := push.Connect(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			sendN(t, push.Send, 1)
			push.Close()
			recvN(t, pull.Recv, 1)
			pull.Close()
		}
	})

	t.Run("PUB", func(t *testing.T) {
		pub := zmq4.NewPUB(zmq4.WithLinger(5 * time.Second))
		sub := zmq4.NewSUB()
		t.Cleanup(func() { pub.Close(); sub.Close() })
		ep := freeEndpoint(t)
		if err := pub.Bind(psCtx(t), ep); err != nil {
			t.Fatal(err)
		}
		if err := sub.Subscribe(""); err != nil {
			t.Fatal(err)
		}
		if err := sub.Connect(psCtx(t), ep); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		sendPayloads(t, pub.Send, 900)
		closed := make(chan struct{})
		go func() {
			pub.Close()
			close(closed)
		}()
		recvN(t, sub.Recv, 900)
		<-closed
	})
}

// A peer that does not read holds Close back for the linger period at most, and
// not at all without linger.
func TestCloseWithStalledPeer(t *testing.T) {
	for _, tc := range []struct {
		name     string
		opts     []zmq4.Option
		min, max time.Duration
	}{
		{"default", nil, 0, 200 * time.Millisecond},
		{"linger", []zmq4.Option{zmq4.WithLinger(300 * time.Millisecond)}, 300 * time.Millisecond, time.Second},
	} {
		for _, transport := range []string{"tcp", "inproc"} {
			t.Run(tc.name+"/"+transport, func(t *testing.T) {
				pull := zmq4.NewPULL(zmq4.WithRcvHWM(1))
				push := zmq4.NewPUSH(tc.opts...)
				t.Cleanup(func() { pull.Close() })
				ep := testEndpoint(t, transport)
				if err := pull.Bind(psCtx(t), ep); err != nil {
					t.Fatal(err)
				}
				if err := push.Connect(psCtx(t), ep); err != nil {
					t.Fatal(err)
				}
				for range 100 {
					if err := push.Send(psCtx(t), zmq4.NewMsg(make([]byte, 256<<10))); err != nil {
						t.Fatal(err)
					}
				}
				start := time.Now()
				closeWithin(t, push, tc.max)
				if d := time.Since(start); d < tc.min {
					t.Fatalf("Close returned after %v, want at least %v", d, tc.min)
				}
			})
		}
	}
}

// Two lingering sockets with full queues towards each other must not wait on
// one another beyond the linger period.
func TestLingerBothSidesStalled(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		t.Run(transport, func(t *testing.T) {
			opts := []zmq4.Option{zmq4.WithLinger(300 * time.Millisecond), zmq4.WithRcvHWM(1)}
			a, b := zmq4.NewDEALER(opts...), zmq4.NewDEALER(opts...)
			ep := testEndpoint(t, transport)
			if err := a.Bind(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			if err := b.Connect(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)
			for _, s := range []*zmq4.DEALER{a, b} {
				for range 100 {
					if err := s.Send(psCtx(t), zmq4.NewMsg(make([]byte, 256<<10))); err != nil {
						t.Fatal(err)
					}
				}
			}
			both := make(chan struct{})
			go func() {
				closeWithin(t, a, 2*time.Second)
				close(both)
			}()
			closeWithin(t, b, 2*time.Second)
			<-both
		})
	}
}
