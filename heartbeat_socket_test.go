package zmq4_test

import (
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func disconnected(events <-chan zmq4.SocketEvent) bool {
	for len(events) > 0 {
		if ev := <-events; ev.Type == zmq4.EventDisconnected {
			return true
		}
	}
	return false
}

// A peer that is idle but reading answers PINGs, so the connection stays, even
// when the timeout is much shorter than the interval.
func TestHeartbeatKeepsIdleConnection(t *testing.T) {
	for _, mech := range []string{"NULL", "CURVE"} {
		for _, transport := range []string{"tcp", "inproc"} {
			t.Run(mech+"/"+transport, func(t *testing.T) {
				var server, client []zmq4.Option
				if mech == "CURVE" {
					s, c := curveOptions(t)
					server, client = []zmq4.Option{s}, []zmq4.Option{c}
				}
				events := make(chan zmq4.SocketEvent, 16)
				pull := zmq4.NewPULL(server...)
				push := zmq4.NewPUSH(append(client,
					// Long enough not to be missed on a loaded machine.
					zmq4.WithHeartbeat(200*time.Millisecond, 500*time.Millisecond),
					zmq4.WithMonitor(events))...)
				bindConnect(t, transport, pull, push)

				time.Sleep(1500 * time.Millisecond)
				if disconnected(events) {
					t.Fatal("an idle connection was dropped")
				}
				sendN(t, push.Send, 1)
				recvN(t, pull.Recv, 1)
			})
		}
	}
}

// An application that does not read keeps its connection when both sides send
// heartbeats.
func TestHeartbeatWithReaderThatStalls(t *testing.T) {
	events := make(chan zmq4.SocketEvent, 16)
	hb := zmq4.WithHeartbeat(100*time.Millisecond, 200*time.Millisecond)
	pull := zmq4.NewPULL(hb, zmq4.WithRcvHWM(1), zmq4.WithMonitor(events))
	push := zmq4.NewPUSH(hb)
	bindConnect(t, "tcp", pull, push)

	sendN(t, push.Send, 20)
	time.Sleep(time.Second)
	recvN(t, pull.Recv, 20)
	if disconnected(events) {
		t.Fatal("the connection was dropped")
	}
}
