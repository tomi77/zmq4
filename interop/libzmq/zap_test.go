//go:build libzmq

package libzmq

import (
	"testing"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/zap"
)

// A libzmq NULL client of a server with ZAP must not see the handshake succeed
// unless ZAP accepted it.
func TestLibzmqNULLClientWithZAP(t *testing.T) {
	for _, status := range []string{zap.StatusOK, zap.StatusDenied} {
		t.Run(status, func(t *testing.T) {
			router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
				return zap.Reply{StatusCode: status}, nil
			}))
			t.Cleanup(func() { router.Close() })
			ep := freeEndpoint(t)
			pull := zmq4.NewPULL(zmq4.WithZAPDomain(router, "d"))
			t.Cleanup(func() { pull.Close() })
			check(t, pull.Bind(ctx(t), ep))

			push := peer(t, pz.PUSH)
			addr := "inproc://zap-monitor-" + status
			check(t, push.Monitor(addr, pz.EVENT_HANDSHAKE_SUCCEEDED|pz.EVENT_DISCONNECTED))
			watch := peer(t, pz.PAIR)
			check(t, watch.Connect(addr))
			check(t, push.Connect(ep))

			event, _, _, err := watch.RecvEvent(0)
			check(t, err)
			if status == zap.StatusDenied {
				if event != pz.EVENT_DISCONNECTED {
					t.Fatalf("first event = %v, want a disconnect without a handshake", event)
				}
				return
			}
			if event != pz.EVENT_HANDSHAKE_SUCCEEDED {
				t.Fatalf("first event = %v, want a successful handshake", event)
			}
			_, err = push.Send("hi", 0)
			check(t, err)
			msg, err := pull.Recv(ctx(t))
			check(t, err)
			if msg.String() != "hi" {
				t.Fatalf("got %q", msg.String())
			}
		})
	}
}
