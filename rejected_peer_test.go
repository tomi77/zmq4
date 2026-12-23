package zmq4_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func awaitRejection(t *testing.T, events <-chan zmq4.SocketEvent, want error) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case e := <-events:
			if e.Type == zmq4.EventDisconnected && errors.Is(e.Err, want) {
				return
			}
		case <-deadline:
			t.Fatalf("no EventDisconnected with %v", want)
		}
	}
}

// A peer turned away after a successful handshake is reported.
func TestMonitorReportsRejectedPeer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		server func(...zmq4.Option) socket
		client func() socket
		want   error
	}{
		{"ROUTER duplicate identity",
			func(o ...zmq4.Option) socket { return zmq4.NewROUTER(o...) },
			func() socket { return zmq4.NewDEALER(zmq4.WithIdentity([]byte("id")), zmq4.WithReconnect(0, 0)) },
			zmq4.ErrDuplicateIdentity},
		{"second PAIR",
			func(o ...zmq4.Option) socket { return zmq4.NewPAIR(o...) },
			func() socket { return zmq4.NewPAIR(zmq4.WithReconnect(0, 0)) },
			zmq4.ErrPairAlreadyConnected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep := freeEndpoint(t)
			events := make(chan zmq4.SocketEvent, 64)
			bindAt(t, tc.server(zmq4.WithMonitor(events)), ep)
			connectTo(t, tc.client(), ep)
			time.Sleep(100 * time.Millisecond)
			connectTo(t, tc.client(), ep)
			awaitRejection(t, events, tc.want)
		})
	}
}

// A PAIR that has its peer does not take the slot of another on the way to
// finding that out.
func TestPAIRWithPeerDoesNotDialAnother(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, eps := range [][2]string{
		{freeEndpoint(t), freeEndpoint(t)},
		{"inproc://pair-slot-1", "inproc://pair-slot-2"},
	} {
		events := make(chan zmq4.SocketEvent, 64)
		first, second := zmq4.NewPAIR(), zmq4.NewPAIR(zmq4.WithMonitor(events))
		bindAt(t, first, eps[0])
		bindAt(t, second, eps[1])
		a := zmq4.NewPAIR()
		connectTo(t, a, eps[0])
		if err := a.Connect(ctx, eps[1]); !errors.Is(err, zmq4.ErrPairAlreadyConnected) {
			t.Fatalf("%d: Connect with a peer = %v", i, err)
		}
		time.Sleep(100 * time.Millisecond)
		for len(events) > 0 {
			if e := <-events; e.Type != zmq4.EventListening {
				t.Fatalf("%d: the second server heard from a: event %d", i, e.Type)
			}
		}
		b := zmq4.NewPAIR(zmq4.WithReconnect(0, 0))
		connectTo(t, b, eps[1])
		if err := b.Send(ctx, zmq4.Message{[]byte("b")}); err != nil {
			t.Fatal(err)
		}
		if msg, err := second.Recv(ctx); err != nil || string(msg[0]) != "b" {
			t.Fatalf("%d: Recv = %q, %v", i, msg, err)
		}
		a.Close()
		b.Close()
	}
}
