//go:build libzmq && knownbugs

// Confirmed incompatibilities that are not fixed yet; these tests FAIL.
package libzmq

import (
	"testing"
	"time"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
)

func TestKnownBugLibzmqHeartbeat(t *testing.T) {
	ep := freeEndpoint(t)
	router := zmq4.NewROUTER()
	t.Cleanup(func() { router.Close() })
	check(t, router.Bind(ctx(t), ep))
	dealer := peer(t, pz.DEALER)
	check(t, dealer.SetHeartbeatIvl(100*time.Millisecond))
	// We never answer with PONG; keep libzmq from dropping the connection,
	// which would hide the delivered PINGs.
	check(t, dealer.SetHeartbeatTimeout(10*time.Second))
	check(t, dealer.Connect(ep))
	time.Sleep(400 * time.Millisecond) // let a few PINGs through
	_, err := dealer.Send("real", 0)
	check(t, err)
	m, err := router.Recv(ctx(t))
	check(t, err)
	if string(m[1]) != "real" {
		t.Fatalf("first message is %q", m[1])
	}
}
