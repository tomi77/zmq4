//go:build libzmq

package libzmq

import (
	"testing"
	"time"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
)

// libzmq drops a peer that does not answer its PINGs.
func TestLibzmqHeartbeat(t *testing.T) {
	ep := freeEndpoint(t)
	events := make(chan zmq4.SocketEvent, 100)
	router := zmq4.NewROUTER(zmq4.WithMonitor(events))
	t.Cleanup(func() { router.Close() })
	check(t, router.Bind(ctx(t), ep))
	dealer := peer(t, pz.DEALER)
	check(t, dealer.SetHeartbeatIvl(100*time.Millisecond))
	check(t, dealer.SetHeartbeatTimeout(300*time.Millisecond))
	check(t, dealer.Connect(ep))
	time.Sleep(time.Second)
	_, err := dealer.Send("real", 0)
	check(t, err)
	m, err := router.Recv(ctx(t))
	check(t, err)
	if string(m[1]) != "real" {
		t.Fatalf("first message is %q", m[1])
	}
	for len(events) > 0 {
		if e := <-events; e.Type == zmq4.EventDisconnected {
			t.Fatal("libzmq dropped the connection")
		}
	}
}
