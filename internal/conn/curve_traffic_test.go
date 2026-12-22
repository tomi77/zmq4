package conn

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/wire"
)

func curveConnPair(t *testing.T) (client, server *Conn) {
	t.Helper()
	serverPub, serverSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cm, err := curve.NewClient(curve.ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec})
	if err != nil {
		t.Fatal(err)
	}
	sm, err := curve.NewServer(curve.ServerOptions{
		OurPublicKey: serverPub, OurSecretKey: &serverSec,
		Authorizer: func(curve.PublicKey, wire.Metadata) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	a, b := tcpPipePair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	type result struct {
		c   *Conn
		err error
	}
	done := make(chan result, 1)
	go func() {
		c, err := ServerHandshake(ctx, b, sm)
		done <- result{c, err}
	}()
	client, err = ClientHandshake(ctx, a, cm)
	if err != nil {
		t.Fatal(err)
	}
	res := <-done
	if res.err != nil {
		t.Fatal(res.err)
	}
	t.Cleanup(func() { client.Close(); res.c.Close() })
	return client, res.c
}

func TestCURVEEncryptedCommandRoundTrip(t *testing.T) {
	client, server := curveConnPair(t)
	body := []byte("\x09SUBSCRIBEtopic")
	if err := client.WriteFrame(wire.Frame{Kind: wire.FrameCommand, Body: body}); err != nil {
		t.Fatal(err)
	}
	f, err := server.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if f.Kind != wire.FrameCommand || string(f.Body) != string(body) {
		t.Fatalf("got %+v", f)
	}
}

// Anything that is not a MESSAGE is unauthenticated on a CURVE connection: an
// on-path attacker could inject it.
func TestCURVERejectsPlaintextFrames(t *testing.T) {
	for name, f := range map[string]wire.Frame{
		"command": {Kind: wire.FrameCommand, Body: []byte("\x09SUBSCRIBEtopic")},
		"message": {Kind: wire.FrameMessage, Body: []byte("\x01topic")},
	} {
		t.Run(name, func(t *testing.T) {
			client, server := curveConnPair(t)
			if err := client.fw.WriteFrame(f); err != nil { // bypasses Wrap
				t.Fatal(err)
			}
			if got, err := server.ReadFrame(); err == nil {
				t.Fatalf("plaintext frame accepted: %+v", got)
			}
		})
	}
}
