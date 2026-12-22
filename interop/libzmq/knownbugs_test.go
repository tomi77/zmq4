//go:build libzmq && knownbugs

// Confirmed incompatibilities that are not fixed yet; these tests FAIL.
package libzmq

import (
	"crypto/rand"
	"testing"
	"time"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/wire"
)

func TestKnownBugLibzmqCURVEClient(t *testing.T) {
	spub, ssec, err := curve.GenerateKeyPair(rand.Reader)
	check(t, err)
	cpub, csec, err := pz.NewCurveKeypair()
	check(t, err)
	ep := freeEndpoint(t)
	router := zmq4.NewROUTER(zmq4.WithCURVEServer(curve.ServerOptions{
		OurPublicKey: spub, OurSecretKey: &ssec,
		Authorizer: func(curve.PublicKey, wire.Metadata) error { return nil },
	}))
	t.Cleanup(func() { router.Close() })
	check(t, router.Bind(ctx(t), ep))
	dealer := peer(t, pz.DEALER)
	check(t, dealer.ClientAuthCurve(pz.Z85encode(string(spub[:])), cpub, csec))
	check(t, dealer.Connect(ep))

	_, err = dealer.SendMessage("a", "b")
	check(t, err)
	m, err := router.Recv(ctx(t))
	check(t, err)
	check(t, router.Send(ctx(t), zmq4.Message{m[0], []byte("x"), []byte("y")}))
	got, err := dealer.RecvMessage(0)
	check(t, err)
	if len(got) != 2 || got[0] != "x" || got[1] != "y" {
		t.Fatalf("libzmq got %q", got)
	}
}

func TestKnownBugLibzmqCURVEServer(t *testing.T) {
	spub, ssec, err := pz.NewCurveKeypair()
	check(t, err)
	cpub, csec, err := curve.GenerateKeyPair(rand.Reader)
	check(t, err)
	var serverKey curve.PublicKey
	copy(serverKey[:], pz.Z85decode(spub))

	check(t, pz.AuthStart())
	t.Cleanup(pz.AuthStop)
	pz.AuthCurveAdd("*", pz.CURVE_ALLOW_ANY)
	ep := freeEndpoint(t)
	server := peer(t, pz.DEALER)
	check(t, server.ServerAuthCurve("*", ssec))
	check(t, server.Bind(ep))

	dealer := zmq4.NewDEALER(zmq4.WithCURVE(curve.ClientOptions{
		ServerKey: serverKey, OurPublicKey: cpub, OurSecretKey: &csec,
	}))
	t.Cleanup(func() { dealer.Close() })
	check(t, dealer.Connect(ctx(t), ep))
	check(t, dealer.Send(ctx(t), zmq4.NewStringMsg("hi")))
	got, err := server.RecvMessage(0)
	check(t, err)
	if len(got) != 1 || got[0] != "hi" {
		t.Fatalf("libzmq got %q", got)
	}
}

func TestKnownBugLibzmqPLAINServer(t *testing.T) {
	check(t, pz.AuthStart())
	t.Cleanup(pz.AuthStop)
	pz.AuthPlainAdd("*", "u", "p")
	ep := freeEndpoint(t)
	server := peer(t, pz.DEALER)
	check(t, server.ServerAuthPlain("*"))
	check(t, server.Bind(ep))
	dealer := zmq4.NewDEALER(zmq4.WithPLAIN("u", "p"))
	t.Cleanup(func() { dealer.Close() })
	check(t, dealer.Connect(ctx(t), ep))
}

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
