//go:build libzmq

package libzmq

import (
	"context"
	"crypto/rand"
	"slices"
	"testing"
	"time"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/wire"
)

// curveServer returns zmq4 server options and configures s as a libzmq client.
func curveServer(t *testing.T, s *pz.Socket) zmq4.Option {
	t.Helper()
	spub, ssec, err := curve.GenerateKeyPair(rand.Reader)
	check(t, err)
	cpub, csec, err := pz.NewCurveKeypair()
	check(t, err)
	check(t, s.ClientAuthCurve(pz.Z85encode(string(spub[:])), cpub, csec))
	return zmq4.WithCURVEServer(curve.ServerOptions{
		OurPublicKey: spub, OurSecretKey: &ssec,
		Authorizer: func(curve.PublicKey, wire.Metadata) error { return nil },
	})
}

// curveClient configures s as a libzmq server and returns zmq4 client options.
func curveClient(t *testing.T, s *pz.Socket) zmq4.Option {
	t.Helper()
	spub, ssec, err := pz.NewCurveKeypair()
	check(t, err)
	cpub, csec, err := curve.GenerateKeyPair(rand.Reader)
	check(t, err)
	var serverKey curve.PublicKey
	copy(serverKey[:], pz.Z85decode(spub))

	check(t, pz.AuthStart())
	t.Cleanup(pz.AuthStop)
	pz.AuthCurveAdd("*", pz.CURVE_ALLOW_ANY)
	check(t, s.ServerAuthCurve("*", ssec))
	return zmq4.WithCURVE(curve.ClientOptions{
		ServerKey: serverKey, OurPublicKey: cpub, OurSecretKey: &csec,
	})
}

func TestLibzmqCURVEClient(t *testing.T) {
	ep := freeEndpoint(t)
	dealer := peer(t, pz.DEALER)
	router := zmq4.NewROUTER(curveServer(t, dealer))
	t.Cleanup(func() { router.Close() })
	check(t, router.Bind(ctx(t), ep))
	check(t, dealer.Connect(ep))

	for range 3 {
		_, err := dealer.SendMessage("a", "b")
		check(t, err)
		m, err := router.Recv(ctx(t))
		check(t, err)
		if len(m) != 3 || string(m[1]) != "a" || string(m[2]) != "b" {
			t.Fatalf("zmq4 got %q", [][]byte(m))
		}
		check(t, router.Send(ctx(t), zmq4.Message{m[0], []byte("x"), []byte("y")}))
		got, err := dealer.RecvMessage(0)
		check(t, err)
		if !slices.Equal(got, []string{"x", "y"}) {
			t.Fatalf("libzmq got %q", got)
		}
	}
}

func TestLibzmqCURVEServer(t *testing.T) {
	ep := freeEndpoint(t)
	server := peer(t, pz.DEALER)
	opt := curveClient(t, server)
	check(t, server.Bind(ep))
	dealer := zmq4.NewDEALER(opt)
	t.Cleanup(func() { dealer.Close() })
	check(t, dealer.Connect(ctx(t), ep))

	for range 3 {
		check(t, dealer.Send(ctx(t), zmq4.Message{[]byte("a"), []byte("b")}))
		got, err := server.RecvMessage(0)
		check(t, err)
		if !slices.Equal(got, []string{"a", "b"}) {
			t.Fatalf("libzmq got %q", got)
		}
		_, err = server.SendMessage("x", "y")
		check(t, err)
		m, err := dealer.Recv(ctx(t))
		check(t, err)
		if len(m) != 2 || string(m[0]) != "x" || string(m[1]) != "y" {
			t.Fatalf("zmq4 got %q", [][]byte(m))
		}
	}
}

// libzmq encrypts its SUBSCRIBE command.
func TestCURVEPUBToLibzmqSUB(t *testing.T) {
	ep := freeEndpoint(t)
	sub := peer(t, pz.SUB)
	pub := zmq4.NewPUB(curveServer(t, sub))
	t.Cleanup(func() { pub.Close() })
	check(t, pub.Bind(ctx(t), ep))
	check(t, sub.SetRcvtimeo(50*time.Millisecond))
	check(t, sub.SetSubscribe("a"))
	check(t, sub.Connect(ep))
	deliver(t,
		func() error { return pub.Send(ctx(t), zmq4.NewStringMsg("a")) },
		func() error { _, err := sub.Recv(0); return err })
}

func TestCURVESUBFromLibzmqPUB(t *testing.T) {
	ep := freeEndpoint(t)
	pub := peer(t, pz.PUB)
	opt := curveClient(t, pub)
	check(t, pub.Bind(ep))
	sub := zmq4.NewSUB(opt)
	t.Cleanup(func() { sub.Close() })
	check(t, sub.Subscribe("a"))
	check(t, sub.Connect(ctx(t), ep))
	deliver(t,
		func() error { _, err := pub.Send("a", 0); return err },
		func() error {
			c, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, err := sub.Recv(c)
			return err
		})
}
