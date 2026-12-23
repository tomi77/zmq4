package zmq4_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func recvN(t *testing.T, recv func(context.Context) (zmq4.Message, error), want int) {
	t.Helper()
	for i := range want {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_, err := recv(ctx)
		cancel()
		if err != nil {
			t.Fatalf("received %d/%d: %v", i, want, err)
		}
	}
}

func sendN(t *testing.T, send func(context.Context, zmq4.Message) error, n int) {
	t.Helper()
	for range n {
		if err := send(psCtx(t), zmq4.NewStringMsg("m")); err != nil {
			t.Fatal(err)
		}
	}
}

// Messages that had arrived before the sender left stay readable.
func TestQueuedMessagesSurvivePeerLeaving(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		for _, peers := range []int{1, 3} {
			// 5 per peer fits the queue; 50 leaves the rest behind it.
			for _, perPeer := range []int{5, 50} {
				t.Run(fmt.Sprintf("%s/peers=%d/msgs=%d", transport, peers, perPeer), func(t *testing.T) {
					pull := zmq4.NewPULL(zmq4.WithRcvHWM(10))
					t.Cleanup(func() { pull.Close() })
					ep := testEndpoint(t, transport)
					if err := pull.Bind(psCtx(t), ep); err != nil {
						t.Fatal(err)
					}
					var pushes []*zmq4.PUSH
					for range peers {
						push := zmq4.NewPUSH()
						t.Cleanup(func() { push.Close() })
						if err := push.Connect(psCtx(t), ep); err != nil {
							t.Fatal(err)
						}
						pushes = append(pushes, push)
					}
					time.Sleep(50 * time.Millisecond)
					for _, push := range pushes {
						sendN(t, push.Send, perPeer)
					}
					time.Sleep(200 * time.Millisecond) // let the messages arrive
					// Over inproc there is no transport buffer: what does not fit
					// the queue is still unsent when the sender closes.
					want := peers * perPeer
					if transport == "inproc" {
						want = peers * min(perPeer, 10)
					}
					for _, push := range pushes {
						push.Close()
					}
					time.Sleep(100 * time.Millisecond)
					recvN(t, pull.Recv, want)
				})
			}
		}
	}
}

func TestPollSeesMessagesOfDepartedPeer(t *testing.T) {
	pull, push := zmq4.NewPULL(), zmq4.NewPUSH()
	t.Cleanup(func() { push.Close(); pull.Close() })
	ep := freeEndpoint(t)
	if err := pull.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	sendN(t, push.Send, 1)
	time.Sleep(100 * time.Millisecond)
	push.Close()
	time.Sleep(100 * time.Millisecond)

	p := zmq4.NewPoller()
	if err := p.Add(pull, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}
	if ready, err := p.Poll(0); err != nil || len(ready) != 1 {
		t.Fatalf("Poll = %v, %v; want one ready socket", ready, err)
	}
}

func TestPAIRKeepsMessagesOfPreviousPeer(t *testing.T) {
	server, first, second := zmq4.NewPAIR(), zmq4.NewPAIR(), zmq4.NewPAIR()
	t.Cleanup(func() { second.Close(); first.Close(); server.Close() })
	ep := freeEndpoint(t)
	if err := server.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	if err := first.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	sendN(t, first.Send, 3)
	time.Sleep(100 * time.Millisecond)
	first.Close()
	time.Sleep(100 * time.Millisecond)
	if err := second.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	sendN(t, second.Send, 1)
	recvN(t, server.Recv, 4)
}

// Draining a departed peer must not take away the route of its successor.
func TestROUTERRouteSurvivesDrainingOldPeer(t *testing.T) {
	router := zmq4.NewROUTER()
	old := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")))
	next := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")))
	t.Cleanup(func() { next.Close(); old.Close(); router.Close() })
	ep := freeEndpoint(t)
	if err := router.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	if err := old.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	sendN(t, old.Send, 2)
	time.Sleep(100 * time.Millisecond)
	old.Close()
	time.Sleep(100 * time.Millisecond)
	if err := next.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	recvN(t, router.Recv, 2)
	time.Sleep(50 * time.Millisecond)
	if err := router.Send(psCtx(t), zmq4.Message{[]byte("x"), []byte("hi")}); err != nil {
		t.Fatalf("Send to the new peer: %v", err)
	}
}

// Of two peers with one identity, losing the older keeps the newer routable.
func TestROUTERKeepsRouteOnDuplicateIdentity(t *testing.T) {
	router := zmq4.NewROUTER(zmq4.WithRouterHandover())
	a := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")), zmq4.WithReconnect(0, 0))
	b := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")))
	t.Cleanup(func() { a.Close(); b.Close(); router.Close() })
	ep := freeEndpoint(t)
	if err := router.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	for _, d := range []*zmq4.DEALER{a, b} {
		if err := d.Connect(psCtx(t), ep); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	a.Close()
	time.Sleep(100 * time.Millisecond)
	if err := router.Send(psCtx(t), zmq4.Message{[]byte("x"), []byte("hi")}); err != nil {
		t.Fatalf("b is still connected: %v", err)
	}
}
