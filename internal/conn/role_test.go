package conn

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/security/plain"
)

// The greeting no longer rejects two as-server=0 peers, so two PLAIN or CURVE
// clients must still fail, and promptly, in the mechanism state machine.
func TestHandshakeTwoClientsFail(t *testing.T) {
	serverKey, _, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for name, newClient := range map[string]func() (security.ClientMechanism, error){
		"PLAIN": func() (security.ClientMechanism, error) {
			return plain.NewClient([]byte("u"), []byte("p"), nil)
		},
		"CURVE": func() (security.ClientMechanism, error) {
			pub, sec, err := curve.GenerateKeyPair(rand.Reader)
			if err != nil {
				return nil, err
			}
			return curve.NewClient(curve.ClientOptions{
				ServerKey: serverKey, OurPublicKey: pub, OurSecretKey: &sec,
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := tcpPipePair(t)
			defer a.Close()
			defer b.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			mechA, err := newClient()
			if err != nil {
				t.Fatal(err)
			}
			mechB, err := newClient()
			if err != nil {
				t.Fatal(err)
			}
			errs := make(chan error, 2)
			go func() {
				_, err := ClientHandshake(ctx, a, mechA)
				errs <- err
			}()
			go func() {
				_, err := ClientHandshake(ctx, b, mechB)
				errs <- err
			}()
			for range 2 {
				if err := <-errs; err == nil {
					t.Error("handshake between two clients succeeded")
				}
			}
			if ctx.Err() != nil {
				t.Error("handshake only failed because of the deadline")
			}
		})
	}
}
