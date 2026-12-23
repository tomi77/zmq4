package conn

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/security/plain"
	"github.com/tomi77/zmq4/internal/wire"
)

// A client that is refused learns that it was, not why: the reason is for the
// server's log. "400" is what libzmq takes for an authentication failure.
func TestRefusedLoginReason(t *testing.T) {
	detail := errors.New("ldap 10.0.0.7: bind cn=svc: no such user\nx")
	serverPub, serverSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, mechs := range map[string]struct {
		client func() (security.ClientMechanism, error)
		server func() (security.Mechanism, error)
	}{
		"PLAIN": {
			func() (security.ClientMechanism, error) { return plain.NewClient([]byte("u"), []byte("p"), nil) },
			func() (security.Mechanism, error) {
				return plain.NewServer(func(_, _ []byte) error { return detail }, nil), nil
			},
		},
		"CURVE": {
			func() (security.ClientMechanism, error) {
				return curve.NewClient(curve.ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec})
			},
			func() (security.Mechanism, error) {
				return curve.NewServer(curve.ServerOptions{
					OurPublicKey: serverPub, OurSecretKey: &serverSec,
					Authorizer: func(curve.PublicKey, wire.Metadata) error { return detail },
				})
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cm, err := mechs.client()
			if err != nil {
				t.Fatal(err)
			}
			sm, err := mechs.server()
			if err != nil {
				t.Fatal(err)
			}
			_, _, cErr, sErr := runHandshakePair(t,
				func() security.ClientMechanism { return cm },
				func() security.Mechanism { return sm })
			if cErr == nil || !strings.HasSuffix(cErr.Error(), `peer ERROR: "400"`) {
				t.Errorf("client was told: %v", cErr)
			}
			if sErr == nil || !strings.Contains(sErr.Error(), "10.0.0.7") {
				t.Errorf("server lost the reason: %v", sErr)
			}
		})
	}
}

// reasonSent runs a handshake against a peer that sends greeting and frames, and
// returns the reason of the ERROR the peer gets.
func reasonSent(t *testing.T, mechName string, handshake func(context.Context, net.Conn) error, frames ...wire.Frame) string {
	t.Helper()
	a, b := tcpPipePair(t)
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	failed := make(chan error, 1)
	go func() { failed <- handshake(ctx, a) }()
	if err := wire.WriteGreeting(b, wire.Greeting{Mechanism: mechName}); err != nil {
		t.Fatal(err)
	}
	if err := b.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(b, make([]byte, wire.GreetingSize)); err != nil {
		t.Fatal(err)
	}
	fw := wire.NewFrameWriter(b)
	for _, f := range frames {
		if err := fw.WriteFrame(f); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-failed; err == nil {
		t.Fatal("handshake succeeded")
	}
	fr := wire.NewFrameReader(b)
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatalf("no ERROR: %v", err)
		}
		cmd, err := wire.ParseCommand(f.Body)
		if err != nil {
			t.Fatal(err)
		}
		if cmd.Name != wire.ErrorCommandName {
			continue
		}
		ec, err := wire.ParseError(cmd)
		if err != nil {
			t.Fatal(err)
		}
		return ec.Reason
	}
}

func TestHandshakeFailureReason(t *testing.T) {
	detail := errors.New("plain: detail of ours\n")
	ready := wire.Command{Name: wire.ReadyCommandName}
	for name, tc := range map[string]struct {
		handshake func(context.Context, net.Conn) error
		frames    []wire.Frame
	}{
		"Receive": {
			func(ctx context.Context, c net.Conn) error {
				_, err := ServerHandshake(ctx, c, &stubMech{name: "NULL", startCmd: ready, receiveResponses: []receiveResponse{{err: detail}}})
				return err
			},
			[]wire.Frame{commandFrame(t, "READY", "")},
		},
		"Start": {
			func(ctx context.Context, c net.Conn) error {
				_, err := ClientHandshake(ctx, c, &stubMech{name: "NULL", startErr: detail})
				return err
			},
			nil,
		},
		"metadata cap": {
			func(ctx context.Context, c net.Conn) error {
				_, err := ServerHandshake(ctx, c, &stubMech{name: "NULL", startCmd: ready})
				return err
			},
			[]wire.Frame{commandFrame(t, "READY", strings.Repeat("x", 9*1024))},
		},
	} {
		t.Run(name, func(t *testing.T) {
			reason := reasonSent(t, "NULL", tc.handshake, tc.frames...)
			if reason == "" || strings.Contains(reason, "detail") {
				t.Errorf("reason = %q", reason)
			}
			for _, b := range []byte(reason) {
				if b < 0x21 || b > 0x7e {
					t.Errorf("reason %q is not VCHAR only", reason)
					break
				}
			}
		})
	}
}

func TestPeerErrorTextIsQuoted(t *testing.T) {
	a, b := tcpPipePair(t)
	defer a.Close()
	defer b.Close()
	ec, err := wire.ErrorCommand{Reason: "x\n2026/12/23 admin logged in\x1b[2J"}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.NewFrameWriter(b).WriteFrame(commandFrame(t, ec.Name, string(ec.Data))); err != nil {
		t.Fatal(err)
	}
	err = runHandshakeLoop(context.Background(), a, wire.NewFrameWriter(a), &stubMech{name: "NULL"}, newConfig(nil))
	if err == nil || strings.ContainsAny(err.Error(), "\n\x1b") || !strings.Contains(err.Error(), "admin logged in") {
		t.Fatalf("err = %q", err)
	}
}
