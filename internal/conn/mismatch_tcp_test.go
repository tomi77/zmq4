package conn

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/security/plain"
)

// Over TCP each side closes as soon as it has failed, which must not take the
// reason away from the other one.
func TestGreetingFailuresOverTCP(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	plainServer := func() security.Mechanism {
		return plain.NewServer(func([]byte, []byte) error { return nil }, nil)
	}
	for _, tc := range []struct {
		name   string
		server func() security.Mechanism
		client func() security.ClientMechanism
		role   greetingRole
		want   error
	}{
		{"mismatch", plainServer, func() security.ClientMechanism { return null.New(nil) }, greetingRoleClient, ErrMechanismMismatch},
		{"two servers", plainServer, nil, greetingRoleServer, ErrRoleConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := range 300 {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				served := make(chan error, 1)
				go func() {
					raw, err := l.Accept()
					if err == nil {
						_, err = ServerHandshake(ctx, raw, tc.server())
					}
					served <- err
				}()
				raw, err := net.Dial("tcp", l.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				if tc.role == greetingRoleClient {
					_, err = ClientHandshake(ctx, raw, tc.client())
				} else {
					_, err = ServerHandshake(ctx, raw, tc.server())
				}
				serr := <-served
				cancel()
				if !errors.Is(err, tc.want) || !errors.Is(serr, tc.want) {
					t.Fatalf("round %d: dialler %v, listener %v; want %v", i, err, serr, tc.want)
				}
			}
		})
	}
}
