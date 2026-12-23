package conn

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/wire"
)

// checkWiped looks at the keys a CURVE mechanism owns.
func checkWiped(t *testing.T, side string, mech security.Mechanism) {
	t.Helper()
	v := reflect.ValueOf(mech).Elem()
	for _, name := range []string{"transSec", "cookieKey", "handshakeShared", "afterReady"} {
		f := v.FieldByName(name)
		if f.Kind() == reflect.Pointer {
			f = f.Elem()
		}
		if f.IsValid() && !f.IsZero() {
			t.Errorf("%s: %s is still in memory", side, name)
		}
	}
}

func TestCloseWipesKeys(t *testing.T) {
	client, server := curveConnPair(t)
	client.Close()
	server.Close()
	checkWiped(t, "client", client.mech)
	checkWiped(t, "server", server.mech)
}

func TestFailedHandshakeWipesKeys(t *testing.T) {
	serverPub, serverSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	cm, err := curve.NewClient(curve.ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec})
	if err != nil {
		t.Fatal(err)
	}
	sm, err := curve.NewServer(curve.ServerOptions{
		OurPublicKey: serverPub, OurSecretKey: &serverSec,
		Authorizer: func(curve.PublicKey, wire.Metadata) error { return errors.New("no") },
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _, cErr, sErr := runHandshakePair(t,
		func() security.ClientMechanism { return cm },
		func() security.Mechanism { return sm })
	if cErr == nil || sErr == nil {
		t.Fatalf("handshake errors: client %v, server %v", cErr, sErr)
	}
	checkWiped(t, "client", cm)
	checkWiped(t, "server", sm)
}

// closableMech blocks in Receive until released.
type closableMech struct {
	stubMech
	entered, release, closed chan struct{}
}

func (m *closableMech) Receive(wire.Command) (*wire.Command, bool, error) {
	close(m.entered)
	<-m.release
	return nil, true, nil
}

func (m *closableMech) Close() { close(m.closed) }

// The handshake gives up on a callback that takes too long, but the mechanism
// is in use until the callback returns.
func TestAbandonedMechanismIsWipedOnceItReturns(t *testing.T) {
	m := &closableMech{
		stubMech: stubMech{name: "NULL", startCmd: wire.Command{Name: wire.ReadyCommandName}},
		entered:  make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{}),
	}
	a, b := tcpPipePair(t)
	defer b.Close()
	if err := wire.WriteGreeting(b, wire.Greeting{Mechanism: "NULL"}); err != nil {
		t.Fatal(err)
	}
	if err := wire.NewFrameWriter(b).WriteFrame(commandFrame(t, wire.ReadyCommandName, "")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		<-m.entered
		cancel()
	}()
	if _, err := ServerHandshake(ctx, a, m); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	select {
	case <-m.closed:
		t.Fatal("closed while Receive was running")
	case <-time.After(50 * time.Millisecond):
	}
	close(m.release)
	select {
	case <-m.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("never closed")
	}
}

// For the race detector: Close wipes the keys that Wrap and Unwrap use.
func TestCloseDuringTraffic(t *testing.T) {
	for range 20 {
		client, server := curveConnPair(t)
		var wg sync.WaitGroup
		for _, c := range []*Conn{client, server} {
			wg.Go(func() {
				for c.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: make([]byte, 1000)}) == nil {
				}
			})
			wg.Go(func() {
				for {
					if _, err := c.ReadFrame(); err != nil {
						return
					}
				}
			})
		}
		time.Sleep(5 * time.Millisecond)
		client.Close()
		server.Close()
		wg.Wait()
		checkWiped(t, "client", client.mech)
		checkWiped(t, "server", server.mech)
	}
}

func TestCloseWithBlockedWriter(t *testing.T) {
	client, _ := curveConnPair(t)
	written := make(chan error, 1)
	go func() {
		for {
			if err := client.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: make([]byte, 1<<20)}); err != nil {
				written <- err
				return
			}
		}
	}()
	time.Sleep(100 * time.Millisecond) // nobody reads: the socket buffers fill up
	closed := make(chan struct{})
	go func() {
		client.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waits for the writer")
	}
	if err := <-written; err == nil {
		t.Fatal("no write error")
	}
	checkWiped(t, "client", client.mech)
}

func TestReadAfterCloseUnderCURVE(t *testing.T) {
	client, server := curveConnPair(t)
	if err := client.WriteMsg(nil, [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if _, err := server.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if _, err := server.ReadFrame(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("err = %v, want net.ErrClosed", err)
	}
}
