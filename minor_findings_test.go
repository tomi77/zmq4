package zmq4_test

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
	"github.com/tomi77/zmq4/zap"
)

// switchableZAP answers every request with the status that is current.
func switchableZAP(t *testing.T) (router *zap.Router, status *atomic.Value, calls *atomic.Int32) {
	t.Helper()
	status, calls = new(atomic.Value), new(atomic.Int32)
	status.Store(zap.StatusOK)
	router = zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		calls.Add(1)
		return zap.Reply{StatusCode: status.Load().(string)}, nil
	}))
	t.Cleanup(func() { router.Close() })
	return router, status, calls
}

// RFC 37: a client that is sent an ERROR does not connect again. Without one, as
// after a temporary ZAP failure, it does.
func TestReconnectAfterRefusal(t *testing.T) {
	clients := map[string]func(...zmq4.Option) (server, client socket){
		"push": func(o ...zmq4.Option) (socket, socket) { return zmq4.NewPULL(o...), zmq4.NewPUSH(fastReconnect) },
		"pair": func(o ...zmq4.Option) (socket, socket) { return zmq4.NewPAIR(o...), zmq4.NewPAIR(fastReconnect) },
		"pub":  func(o ...zmq4.Option) (socket, socket) { return zmq4.NewSUB(o...), zmq4.NewPUB(fastReconnect) },
	}
	for name, make_ := range clients {
		for _, refusal := range []string{zap.StatusDenied, zap.StatusTemporary} {
			t.Run(name+"/"+refusal, func(t *testing.T) {
				router, status, calls := switchableZAP(t)
				ep := freeEndpoint(t)
				first, client := make_(zmq4.WithZAPDomain(router, ""))
				t.Cleanup(func() { client.Close() })
				bindAt(t, first, ep)
				connectTo(t, client, ep)

				status.Store(refusal)
				calls.Store(0)
				first.Close()
				second, _ := make_(zmq4.WithZAPDomain(router, ""))
				t.Cleanup(func() { second.Close() })
				bindAt(t, second, ep)
				time.Sleep(500 * time.Millisecond)

				n := calls.Load()
				if refusal == zap.StatusTemporary {
					if n < 3 {
						t.Fatalf("%d attempts after a temporary failure, want more", n)
					}
					return
				}
				if n != 1 {
					t.Fatalf("%d attempts after a refusal, want 1", n)
				}
				// Nothing is left of the connection: a new Connect works.
				status.Store(zap.StatusOK)
				connectTo(t, client, ep)
			})
		}
	}
}

// What was queued for a peer that now refuses us does not hold up Close, and a
// sender is not left queueing for a connection that will not come.
func TestRefusedReconnectDropsTheQueue(t *testing.T) {
	router, status, _ := switchableZAP(t)
	ep := freeEndpoint(t)
	first := zmq4.NewPULL(zmq4.WithZAPDomain(router, ""))
	bindAt(t, first, ep)
	push := zmq4.NewPUSH(fastReconnect, zmq4.WithLinger(-1))
	connectTo(t, push, ep)
	status.Store(zap.StatusDenied)
	first.Close()
	// Queued while there is no connection.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := push.Send(ctx, zmq4.NewStringMsg("never")); err != nil {
		t.Fatal(err)
	}
	second := zmq4.NewPULL(zmq4.WithZAPDomain(router, ""))
	t.Cleanup(func() { second.Close() })
	bindAt(t, second, ep)
	time.Sleep(200 * time.Millisecond)

	short, done := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer done()
	if err := push.Send(short, zmq4.NewStringMsg("nobody")); err == nil {
		t.Error("Send found a queue without a connection")
	}
	closesQuickly(t, push)
}

// REP cannot receive while it owes a reply, and a Poller says so.
func TestPollREPWhileReplyIsOwed(t *testing.T) {
	ep := freeEndpoint(t)
	rep := zmq4.NewREP()
	t.Cleanup(func() { rep.Close() })
	bindAt(t, rep, ep)
	for range 2 {
		req := zmq4.NewREQ()
		t.Cleanup(func() { req.Close() })
		connectTo(t, req, ep)
		if err := req.Send(psCtx(t), zmq4.NewStringMsg("q")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := rep.Recv(psCtx(t)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // the other request is in

	poller := zmq4.NewPoller()
	if err := poller.Add(rep, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}
	if ready, err := poller.Poll(0); err != nil || len(ready) != 0 {
		t.Fatalf("Poll = %v, %v while a reply is owed", ready, err)
	}
	woken := make(chan int, 1)
	go func() {
		ready, _ := poller.Poll(3 * time.Second)
		woken <- len(ready)
	}()
	time.Sleep(50 * time.Millisecond)
	if err := rep.Send(psCtx(t), zmq4.NewStringMsg("a")); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-woken:
		if n != 1 {
			t.Fatalf("Poll found %d sockets", n)
		}
	case <-time.After(time.Second):
		t.Fatal("Send did not wake the Poller")
	}
}

// ZMTP has no message without frames, so REQ and REP send an empty one.
func TestREQREPMessageWithoutFrames(t *testing.T) {
	for _, ep := range []string{freeEndpoint(t), "inproc://no-frames"} {
		rep, req := zmq4.NewREP(), zmq4.NewREQ()
		t.Cleanup(func() { rep.Close(); req.Close() })
		bindAt(t, rep, ep)
		connectTo(t, req, ep)
		if err := req.Send(psCtx(t), zmq4.NewMsg()); err != nil {
			t.Fatal(err)
		}
		if m, err := rep.Recv(psCtx(t)); err != nil || len(m) != 1 || len(m[0]) != 0 {
			t.Fatalf("%s: request = %q, %v", ep, m, err)
		}
		if err := rep.Send(psCtx(t), nil); err != nil {
			t.Fatal(err)
		}
		if m, err := req.Recv(psCtx(t)); err != nil || len(m) != 1 || len(m[0]) != 0 {
			t.Fatalf("%s: reply = %q, %v", ep, m, err)
		}
	}
}

// A subscription is one frame. Anything else is passed on whole.
func TestXSUBSendMultipart(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	peer := make(chan *conn.Conn, 1)
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			return
		}
		c, err := conn.ServerHandshake(psCtx(t), raw, null.New(wire.Metadata{
			{Name: []byte("Socket-Type"), Value: []byte("XPUB")},
		}))
		if err == nil {
			peer <- c
		}
	}()
	xsub := zmq4.NewXSUB()
	t.Cleanup(func() { xsub.Close() })
	connectTo(t, xsub, "tcp://"+ln.Addr().String())
	c := <-peer
	t.Cleanup(func() { c.Close() })
	got := readBodies(c)

	for _, op := range []string{"\x01a", "\x00a"} {
		if err := xsub.Send(psCtx(t), zmq4.NewStringMsg(op, "more")); !errors.Is(err, zmq4.ErrSubscriptionFrames) {
			t.Errorf("Send(%q, more) = %v", op, err)
		}
	}
	if err := xsub.Send(psCtx(t), zmq4.NewStringMsg("data", "more")); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"data", "more"} {
		select {
		case b := <-got:
			if b != want {
				t.Fatalf("got %q, want %q", b, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%q never arrived", want)
		}
	}
}

// A socket file that nobody listens on is in the way of no one.
func TestBindOverStaleIPCSocket(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no ipc")
	}
	dir, err := os.MkdirTemp("", "zq")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	bind := func(path string) error {
		s := zmq4.NewPULL()
		t.Cleanup(func() { s.Close() })
		return s.Bind(psCtx(t), "ipc://"+path)
	}

	stale := filepath.Join(dir, "stale")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: stale, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	l.Close()
	if err := bind(stale); err != nil {
		t.Errorf("over a stale socket: %v", err)
	}
	if err := bind(stale); err == nil {
		t.Error("over a live one: no error")
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := bind(file); err == nil {
		t.Error("over a plain file: no error")
	}
	if b, err := os.ReadFile(file); err != nil || string(b) != "keep" {
		t.Errorf("the file is %q, %v", b, err)
	}
}

// countingReader is not safe for concurrent use, like many entropy sources.
type countingReader struct{ n int }

func (r *countingReader) Read(p []byte) (int, error) {
	r.n += len(p)
	return rand.Read(p)
}

func TestCURVERandIsNotUsedConcurrently(t *testing.T) {
	spub, ssec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	cpub, csec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	ep := freeEndpoint(t)
	srv := zmq4.NewPULL(zmq4.WithCURVEServer(curve.ServerOptions{
		OurPublicKey: spub, OurSecretKey: &ssec, Rand: &countingReader{},
		Authorizer: func(curve.PublicKey, curve.Metadata) error { return nil },
	}))
	t.Cleanup(func() { srv.Close() })
	bindAt(t, srv, ep)
	client := zmq4.WithCURVE(curve.ClientOptions{
		ServerKey: spub, OurPublicKey: cpub, OurSecretKey: &csec, Rand: &countingReader{},
	})
	push := zmq4.NewPUSH(client)
	t.Cleanup(func() { push.Close() })
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if err := push.Connect(psCtx(t), ep); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

// What a subscriber asked for before a reconnect counts only for as long as it
// may take to ask again.
func TestInheritedFilterExpires(t *testing.T) {
	ep, accept := listenAsSUB(t)
	pub := zmq4.NewPUB(fastReconnect, zmq4.WithHandshakeTimeout(300*time.Millisecond))
	t.Cleanup(func() { pub.Close() })
	c := connectToRaw(t, pub, ep, accept)
	writeCommand(t, c, wire.SubscribeCommandName, "a")
	sendUntil(t, psCtx(t), pub.Send, readBodies(c), "a-first")
	c.Close()
	if c = accept(); c == nil {
		t.FailNow()
	}
	got := readBodies(c)
	sendUntil(t, psCtx(t), pub.Send, got, "a-inherited")
	time.Sleep(600 * time.Millisecond)
	if err := pub.Send(psCtx(t), zmq4.NewStringMsg("a-late")); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(300 * time.Millisecond)
	for {
		select {
		case b := <-got:
			if b == "a-late" {
				t.Fatal("still sent after the time to subscribe again")
			}
		case <-deadline:
			return
		}
	}
}
