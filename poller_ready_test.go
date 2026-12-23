package zmq4_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// A reply that arrived before the server left is still there to be polled.
func TestPollSeesReplyOfDepartedServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, ep := range []string{freeEndpoint(t), "inproc://poll-departed-reply"} {
		rep := zmq4.NewREP(zmq4.WithLinger(time.Second))
		bindAt(t, rep, ep)
		req := zmq4.NewREQ(zmq4.WithReconnect(0, 0))
		connectTo(t, req, ep)
		if err := req.Send(ctx, zmq4.Message{[]byte("q")}); err != nil {
			t.Fatal(err)
		}
		if _, err := rep.Recv(ctx); err != nil {
			t.Fatal(err)
		}
		if err := rep.Send(ctx, zmq4.Message{[]byte("a")}); err != nil {
			t.Fatal(err)
		}
		rep.Close()
		time.Sleep(200 * time.Millisecond)

		p := zmq4.NewPoller()
		if err := p.Add(req, zmq4.POLLIN); err != nil {
			t.Fatal(err)
		}
		ready, err := p.Poll(time.Second)
		if err != nil || len(ready) != 1 {
			t.Fatalf("%s: Poll = %v, %v; want the reply", ep, ready, err)
		}
		if msg, err := req.Recv(ctx); err != nil || string(msg[0]) != "a" {
			t.Fatalf("%s: Recv = %q, %v", ep, msg, err)
		}
	}
}

// POLLOUT fires as soon as there is room, not when the queue has emptied.
func TestPollOutWakesWhenOneSlotFrees(t *testing.T) {
	ep := fmt.Sprintf("inproc://pollout-%d", time.Now().UnixNano())
	pull := zmq4.NewPULL(zmq4.WithRcvHWM(1))
	defer pull.Close()
	bindAt(t, pull, ep)
	push := zmq4.NewPUSH(zmq4.WithSndHWM(8))
	defer push.Close()
	connectTo(t, push, ep)

	for {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		err := push.Send(ctx, zmq4.Message{[]byte("x")})
		cancel()
		if err != nil {
			break
		}
	}

	p := zmq4.NewPoller()
	if err := p.Add(push, zmq4.POLLOUT); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		pull.Recv(ctx)
	}()
	ready, err := p.Poll(2 * time.Second)
	if err != nil || len(ready) != 1 {
		t.Fatalf("Poll = %v, %v; want POLLOUT", ready, err)
	}
}

func TestPollClosedREQWithPendingRequest(t *testing.T) {
	ep := freeEndpoint(t)
	bindAt(t, zmq4.NewREP(), ep)
	req := zmq4.NewREQ()
	connectTo(t, req, ep)
	if err := req.Send(context.Background(), zmq4.Message{[]byte("q")}); err != nil {
		t.Fatal(err)
	}
	p := zmq4.NewPoller()
	if err := p.Add(req, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}
	req.Close()
	if ready, err := p.Poll(time.Second); !errors.Is(err, zmq4.ErrClosed) {
		t.Fatalf("Poll = %v, %v; want ErrClosed", ready, err)
	}
}
