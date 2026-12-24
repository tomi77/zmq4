package zmq4_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// A ROUTER that hands an identity over stops reading the connection it gave up,
// so a lingering DEALER on the other side of it must not wait for room there.
func TestLingerEndsWhenRouterDropsInprocPeer(t *testing.T) {
	for i := range 20 {
		ctx := psCtx(t)
		ep := fmt.Sprintf("inproc://linger-handover-%d", i)
		router := zmq4.NewROUTER(zmq4.WithRouterHandover(), zmq4.WithRcvHWM(1))
		bindAt(t, router, ep)
		first := zmq4.NewDEALER(zmq4.WithIdentity([]byte("id")), zmq4.WithLinger(-1))
		if err := first.Connect(ctx, ep); err != nil {
			t.Fatal(err)
		}
		for range 50 {
			if err := first.Send(ctx, zmq4.NewMsg([]byte("x"))); err != nil {
				t.Fatal(err)
			}
		}
		closed := make(chan struct{})
		go func() { first.Close(); close(closed) }()

		second := zmq4.NewDEALER(zmq4.WithIdentity([]byte("id")))
		if err := second.Connect(ctx, ep); err != nil {
			t.Fatal(err)
		}
		reading, stop := context.WithCancel(ctx)
		read := make(chan struct{})
		go func() {
			defer close(read)
			for {
				if _, err := router.Recv(reading); err != nil {
					return
				}
			}
		}()
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			router.Close()
			t.Fatalf("round %d: Close of the dropped DEALER still blocked", i)
		}
		stop()
		<-read
		second.Close()
		router.Close()
	}
}

// The first socket to close closes a shared channel; the others must neither
// send to it nor close it again.
func TestMonitorChannelSharedBySockets(t *testing.T) {
	events := make(chan zmq4.SocketEvent, 64)
	a := zmq4.NewPULL(zmq4.WithMonitor(events))
	b := zmq4.NewPULL(zmq4.WithMonitor(events))
	bindAt(t, a, freeEndpoint(t))

	a.Close()
	bindAt(t, b, freeEndpoint(t))
	b.Close()

	listening, stopped := 0, 0
	for ev := range events { // ends only if the channel got closed
		switch ev.Type {
		case zmq4.EventListening:
			listening++
		case zmq4.EventMonitorStopped:
			stopped++
		}
	}
	if listening != 1 || stopped != 1 {
		t.Errorf("listening %d, stopped %d; want 1 and 1", listening, stopped)
	}
}

func TestRefusalIsRecognisable(t *testing.T) {
	ep := freeEndpoint(t)
	rep := zmq4.NewREP(zmq4.WithPLAINServer(func([]byte, []byte) error { return errors.New("no") }))
	defer rep.Close()
	bindAt(t, rep, ep)

	events := make(chan zmq4.SocketEvent, 16)
	req := zmq4.NewREQ(zmq4.WithPLAIN("u", "p"), zmq4.WithMonitor(events))
	err := req.Connect(psCtx(t), ep)
	req.Close()
	if !errors.Is(err, zmq4.ErrPeerRefused) {
		t.Errorf("Connect: %v, want ErrPeerRefused", err)
	}
	found := false
	for ev := range events {
		if ev.Type == zmq4.EventHandshakeFailed && errors.Is(ev.Err, zmq4.ErrPeerRefused) {
			found = true
		}
	}
	if !found {
		t.Error("no EventHandshakeFailed with ErrPeerRefused")
	}
}

// A refusal of a reconnect ends the reconnecting, and the monitor says why.
func TestRefusedReconnectIsRecognisable(t *testing.T) {
	ep := freeEndpoint(t)
	rep := zmq4.NewREP(zmq4.WithPLAINServer(func([]byte, []byte) error { return nil }))
	bindAt(t, rep, ep)

	events := make(chan zmq4.SocketEvent, 256)
	req := zmq4.NewREQ(zmq4.WithPLAIN("u", "p"), zmq4.WithMonitor(events),
		zmq4.WithReconnect(5*time.Millisecond, 20*time.Millisecond))
	defer req.Close()
	if err := req.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	rep.Close()

	refusing := zmq4.NewREP(zmq4.WithPLAINServer(func([]byte, []byte) error { return errors.New("no") }))
	defer refusing.Close()
	bindAt(t, refusing, ep)

	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.Type == zmq4.EventHandshakeFailed && errors.Is(ev.Err, zmq4.ErrPeerRefused) {
				return
			}
		case <-deadline:
			t.Fatal("no EventHandshakeFailed with ErrPeerRefused")
		}
	}
}
