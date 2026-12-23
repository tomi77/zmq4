package zmq4_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// A Connect that the connecting PAIR turns down must not keep occupying the
// peer's only slot.
func TestInprocPAIRRejectedConnectFreesPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	a, b := zmq4.NewPAIR(), zmq4.NewPAIR()
	first, second := zmq4.NewPAIR(), zmq4.NewPAIR()
	defer func() {
		for _, s := range []*zmq4.PAIR{first, second, a, b} {
			s.Close()
		}
	}()
	epA, epB := "inproc://reject-a", "inproc://reject-b"
	if err := a.Bind(ctx, epA); err != nil {
		t.Fatal(err)
	}
	if err := b.Bind(ctx, epB); err != nil {
		t.Fatal(err)
	}
	if err := first.Connect(ctx, epA); err != nil {
		t.Fatal(err)
	}
	if err := first.Connect(ctx, epB); !errors.Is(err, zmq4.ErrPairAlreadyConnected) {
		t.Fatalf("Connect of a paired PAIR = %v", err)
	}

	// b needs a moment to notice that the rejected connection is gone.
	for {
		if err := second.Connect(ctx, epB); err != nil {
			t.Fatal(err)
		}
		attempt, stop := context.WithTimeout(ctx, 100*time.Millisecond)
		err := second.Send(attempt, zmq4.NewStringMsg("hi"))
		if err == nil {
			var msg zmq4.Message
			if msg, err = b.Recv(attempt); err == nil && msg.String() != "hi" {
				t.Fatalf("Recv = %q", msg)
			}
		}
		stop()
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("the peer never became usable: %v", err)
		}
		second.Close()
		second = zmq4.NewPAIR()
	}
}

// A message without frames cannot be expressed in ZMTP, so it is not delivered,
// and it must not cost the sender its place among the peers.
func TestEmptyMessageKeepsPeer(t *testing.T) {
	for _, c := range []struct {
		transport string
		peers     int
	}{{"inproc", 1}, {"inproc", 2}, {"inproc", 3}, {"tcp", 1}} {
		peers := c.peers
		t.Run(fmt.Sprint(c.transport, "/", peers), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			pull := zmq4.NewPULL()
			defer pull.Close()
			var push []*zmq4.PUSH
			for i := range peers {
				ep := fmt.Sprintf("inproc://empty-%d-%d", peers, i)
				if c.transport == "tcp" {
					ep = freeEndpoint(t)
				}
				s := zmq4.NewPUSH()
				defer s.Close()
				if err := s.Bind(ctx, ep); err != nil {
					t.Fatal(err)
				}
				if err := pull.Connect(ctx, ep); err != nil {
					t.Fatal(err)
				}
				push = append(push, s)
			}
			if err := push[0].Send(ctx, zmq4.NewMsg()); err != nil {
				t.Fatal(err)
			}
			if err := push[0].Send(ctx, zmq4.NewStringMsg("x")); err != nil {
				t.Fatal(err)
			}
			msg, err := pull.Recv(ctx)
			if err != nil || msg.String() != "x" {
				t.Fatalf("Recv = %q, %v; want x", msg, err)
			}
		})
	}
}
