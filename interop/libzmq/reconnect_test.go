//go:build libzmq

package libzmq

import (
	"context"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
)

// rebind binds s once the port of the closed socket is free again.
func rebind(t *testing.T, s *pz.Socket, ep string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		err := s.Bind(ep)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReconnectToLibzmq(t *testing.T) {
	ep := freeEndpoint(t)
	first := peer(t, pz.ROUTER)
	check(t, first.Bind(ep))
	dealer := zmq4.NewDEALER(zmq4.WithReconnect(10*time.Millisecond, 100*time.Millisecond))
	t.Cleanup(func() { dealer.Close() })
	check(t, dealer.Connect(ctx(t), ep))
	check(t, first.Close())
	time.Sleep(100 * time.Millisecond)

	check(t, dealer.Send(ctx(t), zmq4.NewStringMsg("queued")))

	second := peer(t, pz.ROUTER)
	rebind(t, second, ep)
	msg, err := second.RecvMessage(0)
	check(t, err)
	if msg[len(msg)-1] != "queued" {
		t.Fatalf("received %q", msg)
	}
}

func TestReconnectToLibzmqCURVE(t *testing.T) {
	serverPub, serverSec, err := pz.NewCurveKeypair()
	check(t, err)
	clientPub, clientSec, err := curve.GenerateKeyPair(rand.Reader)
	check(t, err)
	var key curve.PublicKey
	copy(key[:], pz.Z85decode(serverPub))
	ep := freeEndpoint(t)
	server := func() *pz.Socket {
		s := peer(t, pz.PULL)
		check(t, s.SetCurveServer(1))
		check(t, s.SetCurveSecretkey(serverSec))
		return s
	}

	first := server()
	check(t, first.Bind(ep))
	push := zmq4.NewPUSH(zmq4.WithReconnect(10*time.Millisecond, 100*time.Millisecond),
		zmq4.WithCURVE(curve.ClientOptions{ServerKey: key, OurPublicKey: clientPub, OurSecretKey: &clientSec}))
	t.Cleanup(func() { push.Close() })
	check(t, push.Connect(ctx(t), ep))
	check(t, push.Send(ctx(t), zmq4.NewStringMsg("first")))
	_, err = first.Recv(0)
	check(t, err)
	check(t, first.Close())
	time.Sleep(100 * time.Millisecond)

	check(t, push.Send(ctx(t), zmq4.NewStringMsg("queued")))

	second := server()
	rebind(t, second, ep)
	got, err := second.Recv(0)
	check(t, err)
	if got != "queued" {
		t.Fatalf("received %q", got)
	}
}

func TestSubscriptionsReplayedToLibzmq(t *testing.T) {
	ep := freeEndpoint(t)
	first := peer(t, pz.XPUB)
	check(t, first.Bind(ep))
	sub := zmq4.NewSUB(zmq4.WithReconnect(10*time.Millisecond, 100*time.Millisecond))
	t.Cleanup(func() { sub.Close() })
	check(t, sub.Subscribe("t"))
	check(t, sub.Connect(ctx(t), ep))
	_, err := first.Recv(0)
	check(t, err)
	check(t, first.Close())

	second := peer(t, pz.XPUB)
	rebind(t, second, ep)
	got, err := second.Recv(0)
	check(t, err)
	if got != "\x01t" {
		t.Fatalf("subscription %q", got)
	}
}

// With WithImmediate nothing sent while libzmq was away reaches it later, and
// its PONG is what lets the reconnected socket send.
func TestImmediateReconnectToLibzmq(t *testing.T) {
	ep := freeEndpoint(t)
	first := peer(t, pz.ROUTER)
	check(t, first.Bind(ep))
	dealer := zmq4.NewDEALER(zmq4.WithImmediate(), zmq4.WithReconnect(10*time.Millisecond, 100*time.Millisecond),
		zmq4.WithHandshakeTimeout(timeout)) // too long to be what opens the connection
	t.Cleanup(func() { dealer.Close() })
	check(t, dealer.Connect(ctx(t), ep))
	check(t, first.Close())
	time.Sleep(300 * time.Millisecond)

	short, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := dealer.Send(short, zmq4.NewStringMsg("stale")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send without a connection: %v", err)
	}

	second := peer(t, pz.ROUTER)
	rebind(t, second, ep)
	start := time.Now()
	check(t, dealer.Send(ctx(t), zmq4.NewStringMsg("fresh")))
	if d := time.Since(start); d > timeout/2 {
		t.Errorf("Send took %v: the PING was not answered", d)
	}
	msg, err := second.RecvMessage(0)
	check(t, err)
	if msg[len(msg)-1] != "fresh" {
		t.Fatalf("received %q", msg)
	}
}

// What was queued before libzmq was there reaches it, once it has answered the
// PING.
func TestConnectRetryToLibzmq(t *testing.T) {
	ep := freeEndpoint(t)
	dealer := zmq4.NewDEALER(zmq4.WithConnectRetry(), zmq4.WithReconnect(10*time.Millisecond, 100*time.Millisecond),
		zmq4.WithHandshakeTimeout(timeout))
	t.Cleanup(func() { dealer.Close() })
	check(t, dealer.Connect(ctx(t), ep))
	check(t, dealer.Send(ctx(t), zmq4.NewStringMsg("early")))

	server := peer(t, pz.ROUTER)
	rebind(t, server, ep)
	start := time.Now()
	msg, err := server.RecvMessage(0)
	check(t, err)
	if msg[len(msg)-1] != "early" || time.Since(start) > timeout/2 {
		t.Fatalf("received %q after %v", msg, time.Since(start))
	}
}
