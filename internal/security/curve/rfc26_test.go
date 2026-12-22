package curve

// Conformance with RFC 26 as libzmq implements it. These tests open the boxes
// with nacl directly: a round trip through our own codec cannot tell whether
// both directions share the same mistake.

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"testing"

	"golang.org/x/crypto/nacl/box"

	"github.com/tomi77/zmq4/internal/wire"
)

type rfcSession struct {
	client                          *ClientState
	server                          *ServerState
	clientPub, serverPub            PublicKey
	hello, welcome, initiate, ready wire.Command
}

func newRFCSession(t *testing.T) *rfcSession {
	t.Helper()
	serverPub, serverSec, err := GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec})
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
	s := &rfcSession{client: client, server: server, clientPub: clientPub, serverPub: serverPub}

	if s.hello, err = client.Start(); err != nil {
		t.Fatal(err)
	}
	step := func(receive func(wire.Command) (*wire.Command, bool, error), in wire.Command) wire.Command {
		out, _, err := receive(in)
		if err != nil {
			t.Fatalf("%s: %v", in.Name, err)
		}
		if out == nil {
			return wire.Command{}
		}
		return *out
	}
	s.welcome = step(server.Receive, s.hello)
	s.initiate = step(client.Receive, s.welcome)
	s.ready = step(server.Receive, s.initiate)
	step(client.Receive, s.ready)
	return s
}

func nonce24(prefix string, rest []byte) *[24]byte {
	var n [24]byte
	copy(n[copy(n[:], prefix):], rest)
	return &n
}

// §INITIATE: the box holds C || vouch || metadata, and the vouch is
// Box [C' || S](c -> S').
func TestRFC26InitiateLayoutAndVouch(t *testing.T) {
	s := newRFCSession(t)
	data := s.initiate.Data
	clientTrans := [32]byte(s.client.transPub)
	serverTransSec := [32]byte(s.server.transSec)

	plain, ok := box.Open(nil, data[104:], nonce24("CurveZMQINITIATE", data[96:104]), &clientTrans, &serverTransSec)
	if !ok {
		t.Fatal("cannot open INITIATE box")
	}
	if !bytes.Equal(plain[:32], s.clientPub[:]) {
		t.Fatal("INITIATE plaintext does not start with the client public key C")
	}
	vouch := plain[32:128]
	clientPub := [32]byte(s.clientPub)
	inner, ok := box.Open(nil, vouch[16:], nonce24("VOUCH---", vouch[:16]), &clientPub, &serverTransSec)
	if !ok {
		t.Fatal("vouch is not sealed from c to the server transient key S'")
	}
	if !bytes.Equal(inner, append(append([]byte(nil), clientTrans[:]...), s.serverPub[:]...)) {
		t.Fatal("vouch plaintext is not C' || S")
	}
}

func messageNonce(t *testing.T, f wire.Frame) uint64 {
	t.Helper()
	cmd, err := wire.ParseCommand(f.Body)
	if err != nil {
		t.Fatal(err)
	}
	return binary.BigEndian.Uint64(cmd.Data[:8])
}

// libzmq keeps one short-nonce counter per side, spanning handshake and
// traffic, and rejects a MESSAGE whose nonce does not exceed the last one.
func TestRFC26ShortNoncesShareOneCounter(t *testing.T) {
	s := newRFCSession(t)
	for _, side := range []struct {
		name   string
		wrap   func(wire.Frame) (wire.Frame, error)
		nonces []uint64
	}{
		{"client", s.client.Wrap, []uint64{
			binary.BigEndian.Uint64(s.hello.Data[106:114]),
			binary.BigEndian.Uint64(s.initiate.Data[96:104]),
		}},
		{"server", s.server.Wrap, []uint64{binary.BigEndian.Uint64(s.ready.Data[:8])}},
	} {
		for range 2 {
			f, err := side.wrap(wire.Frame{Kind: wire.FrameMessage, Body: []byte("x")})
			if err != nil {
				t.Fatal(err)
			}
			side.nonces = append(side.nonces, messageNonce(t, f))
		}
		for i := 1; i < len(side.nonces); i++ {
			if side.nonces[i] <= side.nonces[i-1] {
				t.Errorf("%s nonces not strictly increasing: %v", side.name, side.nonces)
				break
			}
		}
	}
}

// MESSAGE travels as an ordinary message frame; inner flag 0x01 is MORE and
// 0x02 marks an encrypted command (SUBSCRIBE, PING, ...).
func TestRFC26MessageFraming(t *testing.T) {
	s := newRFCSession(t)
	for _, in := range []wire.Frame{
		{Kind: wire.FrameMessage, Body: []byte("data"), More: true},
		{Kind: wire.FrameMessage, Body: []byte("data")},
		{Kind: wire.FrameCommand, Body: []byte("\x09SUBSCRIBEtopic")},
	} {
		wrapped, err := s.client.Wrap(in)
		if err != nil {
			t.Fatal(err)
		}
		if wrapped.Kind != wire.FrameMessage || wrapped.More {
			t.Fatalf("MESSAGE sent as Kind=%v More=%v", wrapped.Kind, wrapped.More)
		}
		got, err := s.server.Unwrap(wrapped)
		if err != nil {
			t.Fatal(err)
		}
		if got.Kind != in.Kind || got.More != in.More || !bytes.Equal(got.Body, in.Body) {
			t.Fatalf("got %+v, want %+v", got, in)
		}
	}
}
