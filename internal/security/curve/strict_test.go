package curve

import (
	"crypto/rand"
	"errors"
	"testing"

	"github.com/tomi77/zmq4/internal/wire"
)

// RFC 26: bits of the flags byte that mean nothing have to be zero.
func TestReservedMessageFlags(t *testing.T) {
	s := newRFCSession(t)
	for _, flags := range []byte{0x04, 0x80} {
		cmd, err := encodeMessage(flags, []byte("x"), s.client.afterReady, messageClientPrefix, s.client.sendNonce)
		if err != nil {
			t.Fatal(err)
		}
		body, err := wire.EncodeCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.server.Unwrap(wire.Frame{Kind: wire.FrameMessage, Body: body}); !errors.Is(err, ErrMalformedMessage) {
			t.Errorf("flags %#x: %v", flags, err)
		}
	}
}

// A short nonce of the handshake is not used again: the client has used 2 for
// its INITIATE, and the server 1 for its READY.
func TestNonceOfTheHandshakeIsNotReused(t *testing.T) {
	s := newRFCSession(t)
	s.client.sendNonce, s.server.sendNonce = 2, 1
	for name, c := range map[string]struct {
		wrap, unwrap func(wire.Frame) (wire.Frame, error)
	}{
		"from the client": {s.client.Wrap, s.server.Unwrap},
		"from the server": {s.server.Wrap, s.client.Unwrap},
	} {
		f, err := c.wrap(wire.Frame{Kind: wire.FrameMessage, Body: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.unwrap(f); !errors.Is(err, ErrNonceReused) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// INITIATE may not repeat the nonce of HELLO.
func TestInitiateNonceFollowsHello(t *testing.T) {
	serverPub, serverSec, err := GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub, sec, err := GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientOptions{ServerKey: serverPub, OurPublicKey: pub, OurSecretKey: &sec})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(ServerOptions{
		OurPublicKey: serverPub, OurSecretKey: &serverSec,
		Authorizer: func(PublicKey, wire.Metadata) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := client.Start()
	if err != nil {
		t.Fatal(err)
	}
	welcome, _, err := server.Receive(cmd)
	if err != nil {
		t.Fatal(err)
	}
	client.sendNonce = 1 // that of HELLO
	initiate, _, err := client.Receive(*welcome)
	if err != nil {
		t.Fatal(err)
	}
	if _, done, err := server.Receive(*initiate); !errors.Is(err, ErrNonceReused) || done {
		t.Fatalf("done=%t err=%v", done, err)
	}
}

// A public key has one encoding, so that an allowlist means what it says.
func TestNonCanonicalClientKey(t *testing.T) {
	serverPub, serverSec, err := GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub, sec, err := GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub[31] |= 0x80 // X25519 ignores this bit
	client, err := NewClient(ClientOptions{ServerKey: serverPub, OurPublicKey: pub, OurSecretKey: &sec})
	if err != nil {
		t.Fatal(err)
	}
	asked := false
	server, err := NewServer(ServerOptions{
		OurPublicKey: serverPub, OurSecretKey: &serverSec,
		Authorizer: func(PublicKey, wire.Metadata) error { asked = true; return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := client.Start()
	if err != nil {
		t.Fatal(err)
	}
	welcome, _, err := server.Receive(cmd)
	if err != nil {
		t.Fatal(err)
	}
	initiate, _, err := client.Receive(*welcome)
	if err != nil {
		t.Fatal(err)
	}
	if _, done, err := server.Receive(*initiate); err == nil || done || asked {
		t.Fatalf("done=%t asked=%t err=%v", done, asked, err)
	}
}
