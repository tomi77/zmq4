package zmq4_test

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
)

// curveOptions returns matching server and client security options.
func curveOptions(t *testing.T) (server, client zmq4.Option) {
	t.Helper()
	serverPub, serverSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	server = zmq4.WithCURVEServer(curve.ServerOptions{OurPublicKey: serverPub, OurSecretKey: &serverSec,
		Authorizer: func(curve.PublicKey, curve.Metadata) error { return nil }})
	client = zmq4.WithCURVE(curve.ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec})
	return server, client
}

// expectFrame sends a frame of size n and reports whether it arrives.
func expectFrame(t *testing.T, send *zmq4.PUSH, recv *zmq4.PULL, n int, want bool) {
	t.Helper()
	if err := send.Send(psCtx(t), zmq4.NewMsg(make([]byte, n))); err != nil {
		t.Fatal(err)
	}
	timeout := 2 * time.Second
	if !want {
		timeout = 300 * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	msg, err := recv.Recv(ctx)
	switch {
	case want && err != nil:
		t.Fatalf("frame of %d bytes: %v", n, err)
	case want && len(msg[0]) != n:
		t.Fatalf("received %d bytes, want %d", len(msg[0]), n)
	case !want && err == nil:
		t.Fatalf("frame of %d bytes was delivered", n)
	}
}

func TestMaxFrameSize(t *testing.T) {
	const limit = 1000
	for _, mech := range []string{"NULL", "CURVE"} {
		for _, side := range []string{"bind", "connect"} {
			t.Run(mech+"/"+side, func(t *testing.T) {
				var server, client []zmq4.Option
				if mech == "CURVE" {
					s, c := curveOptions(t)
					server, client = []zmq4.Option{s}, []zmq4.Option{c}
				}
				events := make(chan zmq4.SocketEvent, 16)
				limited := []zmq4.Option{zmq4.WithMaxFrameSize(limit), zmq4.WithMonitor(events)}

				// The receiver is the side under test.
				var pull *zmq4.PULL
				var push *zmq4.PUSH
				if side == "bind" {
					pull = zmq4.NewPULL(append(server, limited...)...)
					push = zmq4.NewPUSH(client...)
					bindConnect(t, "tcp", pull, push)
				} else {
					push = zmq4.NewPUSH(server...)
					pull = zmq4.NewPULL(append(client, limited...)...)
					bindConnect(t, "tcp", push, pull)
				}

				expectFrame(t, push, pull, limit, true)
				expectFrame(t, push, pull, limit+1, false)
				deadline := time.After(time.Second)
				for {
					select {
					case ev := <-events:
						if ev.Type == zmq4.EventDisconnected {
							return
						}
					case <-deadline:
						t.Fatal("an oversized frame did not drop the connection")
					}
				}
			})
		}
	}
}

func TestMaxFrameSizeAboveDefault(t *testing.T) {
	const size = 33 << 20
	pull := zmq4.NewPULL(zmq4.WithMaxFrameSize(size))
	push := zmq4.NewPUSH()
	bindConnect(t, "tcp", pull, push)
	expectFrame(t, push, pull, size, true)
}

func TestMaxFrameSizeOnSubscriber(t *testing.T) {
	pub := zmq4.NewPUB()
	sub := zmq4.NewSUB(zmq4.WithMaxFrameSize(100))
	if err := sub.Subscribe(""); err != nil {
		t.Fatal(err)
	}
	bindConnect(t, "inproc", pub, sub)

	if err := pub.Send(psCtx(t), zmq4.NewMsg(make([]byte, 101))); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := sub.Recv(ctx); err == nil {
		t.Fatal("an oversized frame was delivered")
	}
}
