//go:build libzmq

package libzmq

import (
	"context"
	"net"
	"testing"
	"time"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
)

const timeout = 2 * time.Second

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	return c
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func freeEndpoint(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	defer ln.Close()
	return "tcp://" + ln.Addr().String()
}

// peer returns a libzmq socket that never blocks a test forever.
func peer(t *testing.T, kind pz.Type) *pz.Socket {
	t.Helper()
	s, err := pz.NewSocket(kind)
	check(t, err)
	t.Cleanup(func() { s.Close() })
	check(t, s.SetLinger(0))
	check(t, s.SetRcvtimeo(timeout))
	check(t, s.SetSndtimeo(timeout))
	return s
}

// deliver publishes until the subscriber receives (slow joiner).
func deliver(t *testing.T, send, recv func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		check(t, send())
		if recv() == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("nothing was delivered")
		}
	}
}

func TestPUBToLibzmqSUB(t *testing.T) {
	ep := freeEndpoint(t)
	pub := zmq4.NewPUB()
	t.Cleanup(func() { pub.Close() })
	check(t, pub.Bind(ctx(t), ep))
	sub := peer(t, pz.SUB)
	check(t, sub.SetRcvtimeo(50*time.Millisecond))
	check(t, sub.SetSubscribe("a"))
	check(t, sub.Connect(ep))
	deliver(t,
		func() error { return pub.Send(ctx(t), zmq4.NewStringMsg("a")) },
		func() error { _, err := sub.Recv(0); return err })
}

func TestXPUBSeesLibzmqSubscription(t *testing.T) {
	ep := freeEndpoint(t)
	xpub := zmq4.NewXPUB()
	t.Cleanup(func() { xpub.Close() })
	check(t, xpub.Bind(ctx(t), ep))
	sub := peer(t, pz.SUB)
	check(t, sub.SetSubscribe("a"))
	check(t, sub.Connect(ep))
	m, err := xpub.Recv(ctx(t))
	check(t, err)
	if m.String() != "\x01a" {
		t.Fatalf("got %q", m.String())
	}
}

func TestSUBFromLibzmqPUB(t *testing.T) {
	ep := freeEndpoint(t)
	pub := peer(t, pz.PUB)
	check(t, pub.Bind(ep))
	sub := zmq4.NewSUB()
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

func TestLibzmqPLAINClient(t *testing.T) {
	ep := freeEndpoint(t)
	router := zmq4.NewROUTER(zmq4.WithPLAINServer(func(_, _ []byte) error { return nil }))
	t.Cleanup(func() { router.Close() })
	check(t, router.Bind(ctx(t), ep))
	dealer := peer(t, pz.DEALER)
	check(t, dealer.SetPlainUsername("u"))
	check(t, dealer.SetPlainPassword("p"))
	check(t, dealer.Connect(ep))
	_, err := dealer.Send("hi", 0)
	check(t, err)
	m, err := router.Recv(ctx(t))
	check(t, err)
	if string(m[1]) != "hi" {
		t.Fatalf("got %q", [][]byte(m))
	}
}

func TestLibzmqPLAINServer(t *testing.T) {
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

	check(t, dealer.Send(ctx(t), zmq4.NewStringMsg("hi")))
	got, err := server.RecvMessage(0)
	check(t, err)
	if len(got) != 1 || got[0] != "hi" {
		t.Fatalf("libzmq got %q", got)
	}
	_, err = server.SendMessage("yo")
	check(t, err)
	reply, err := dealer.Recv(ctx(t))
	check(t, err)
	if reply.String() != "yo" {
		t.Fatalf("got %q", reply.String())
	}
}

func TestXPUBCancelsWhenLibzmqSubscriberLeaves(t *testing.T) {
	ep := freeEndpoint(t)
	xpub := zmq4.NewXPUB()
	t.Cleanup(func() { xpub.Close() })
	check(t, xpub.Bind(ctx(t), ep))
	sub := peer(t, pz.SUB)
	check(t, sub.SetSubscribe("a"))
	check(t, sub.Connect(ep))
	for _, want := range []string{"\x01a", "\x00a"} {
		m, err := xpub.Recv(ctx(t))
		check(t, err)
		if m.String() != want {
			t.Fatalf("got %q, want %q", m.String(), want)
		}
		sub.Close()
	}
}

// ZMTP has no message without frames, so ours sends an empty one, which libzmq
// receives.
func TestEmptyMessageReachesLibzmq(t *testing.T) {
	ep := freeEndpoint(t)
	rep := zmq4.NewREP()
	t.Cleanup(func() { rep.Close() })
	check(t, rep.Bind(ctx(t), ep))
	req := peer(t, pz.REQ)
	check(t, req.Connect(ep))
	_, err := req.Send("q", 0)
	check(t, err)
	_, err = rep.Recv(ctx(t))
	check(t, err)
	check(t, rep.Send(ctx(t), nil))
	m, err := req.RecvMessage(0)
	check(t, err)
	if len(m) != 1 || m[0] != "" {
		t.Fatalf("reply = %q", m)
	}

	ep = freeEndpoint(t)
	server := peer(t, pz.REP)
	check(t, server.Bind(ep))
	client := zmq4.NewREQ()
	t.Cleanup(func() { client.Close() })
	check(t, client.Connect(ctx(t), ep))
	check(t, client.Send(ctx(t), zmq4.NewMsg()))
	m, err = server.RecvMessage(0)
	check(t, err)
	if len(m) != 1 || m[0] != "" {
		t.Fatalf("request = %q", m)
	}
}
