package zmq4_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func ended() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// Send with a done ctx does not wait: the message is queued if there is room,
// every time, and ctx.Err() is returned if not.
func TestSendWithDoneContext(t *testing.T) {
	done := ended()
	msg := zmq4.NewStringMsg("x")

	lonely := zmq4.NewDEALER()
	defer lonely.Close()
	if err := lonely.Send(done, msg); !errors.Is(err, context.Canceled) {
		t.Errorf("DEALER without a peer: %v", err)
	}

	pull := zmq4.NewPULL()
	defer pull.Close()
	bindAt(t, pull, "tcp://127.0.0.1:*")
	for range 200 {
		push := zmq4.NewPUSH()
		connectTo(t, push, pull.LastEndpoint())
		err := push.Send(done, msg)
		push.Close()
		if err != nil {
			t.Fatalf("PUSH with room: %v", err)
		}
	}

	xpub := zmq4.NewXPUB()
	defer xpub.Close()
	bindAt(t, xpub, "tcp://127.0.0.1:*")
	xsub := zmq4.NewXSUB()
	defer xsub.Close()
	connectTo(t, xsub, xpub.LastEndpoint())
	for range 200 {
		if err := xsub.Send(done, zmq4.NewStringMsg("\x01t")); err != nil {
			t.Fatalf("XSUB with room: %v", err)
		}
		time.Sleep(time.Millisecond)
		if err := xpub.Send(done, msg); err != nil {
			t.Fatalf("XPUB: %v", err)
		}
	}
}

// Recv with a done ctx does not wait either, but may return ctx.Err() with a
// message queued. It loses none, and Poller tells whether there is one.
func TestRecvWithDoneContextLosesNothing(t *testing.T) {
	for peers := 1; peers <= 3; peers++ {
		pull := zmq4.NewPULL()
		bindAt(t, pull, "tcp://127.0.0.1:*")
		const each = 100
		for range peers {
			push := zmq4.NewPUSH()
			defer push.Close()
			connectTo(t, push, pull.LastEndpoint())
			sendNumbered(t, push, each)
		}
		time.Sleep(100 * time.Millisecond)

		got, refused := 0, 0
		for range each {
			if _, err := pull.Recv(ended()); err == nil {
				got++
			} else if errors.Is(err, context.Canceled) {
				refused++
			} else {
				t.Fatal(err)
			}
		}
		t.Logf("%d peers: %d received, %d times ctx.Err()", peers, got, refused)

		poller := zmq4.NewPoller()
		if err := poller.Add(pull, zmq4.POLLIN); err != nil {
			t.Fatal(err)
		}
		for ; got < peers*each; got++ {
			events, err := poller.Poll(0)
			if err != nil || len(events) != 1 {
				t.Fatalf("%d peers: Poll after %d: %v %v", peers, got, events, err)
			}
			recvFirst(t, pull)
		}
		if events, _ := poller.Poll(0); len(events) != 0 {
			t.Errorf("%d peers: %s left over", peers, strconv.Itoa(len(events)))
		}
		pull.Close()
	}
}
