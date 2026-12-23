package security_test

import (
	"strings"
	"testing"

	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/security/plain"
	"github.com/tomi77/zmq4/internal/wire"
)

// The peer writes the reason of an ERROR, and the error usually ends up in a log.
func TestPeerErrorTextIsQuoted(t *testing.T) {
	pub, sec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	plainClient, err := plain.NewClient(nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	curveClient, err := curve.NewClient(curve.ClientOptions{ServerKey: pub, OurPublicKey: pub, OurSecretKey: &sec})
	if err != nil {
		t.Fatal(err)
	}
	curveServer, err := curve.NewServer(curve.ServerOptions{
		OurPublicKey: pub, OurSecretKey: &sec,
		Authorizer: func(curve.PublicKey, wire.Metadata) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := wire.ErrorCommand{Reason: "x\nadmin logged in\x1b[2J"}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	for name, m := range map[string]security.Mechanism{
		"NULL":         null.New(nil),
		"PLAIN client": plainClient,
		"PLAIN server": plain.NewServer(func(_, _ []byte) error { return nil }, nil),
		"CURVE client": curveClient,
		"CURVE server": curveServer,
	} {
		t.Run(name, func(t *testing.T) {
			if c, ok := m.(security.ClientMechanism); ok {
				if _, err := c.Start(); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err := m.Receive(cmd)
			if err == nil || strings.ContainsAny(err.Error(), "\n\x1b") || !strings.Contains(err.Error(), "admin logged in") {
				t.Fatalf("err = %q", err)
			}
		})
	}
}
