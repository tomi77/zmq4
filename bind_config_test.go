package zmq4_test

import (
	"crypto/rand"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
)

// failingRand works until told to fail.
type failingRand struct{ fail atomic.Bool }

func (r *failingRand) Read(p []byte) (int, error) {
	if r.fail.Load() {
		return 0, errors.New("out of entropy")
	}
	return rand.Read(p)
}

func TestBindReportsUnusableOptions(t *testing.T) {
	pub, sec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	noEntropy := &failingRand{}
	noEntropy.fail.Store(true)
	for name, tc := range map[string]struct {
		opt  zmq4.Option
		want error // nil = any
	}{
		"PLAIN client":       {zmq4.WithPLAIN("u", "p"), zmq4.ErrSecurityMismatch},
		"CURVE client":       {zmq4.WithCURVE(curve.ClientOptions{ServerKey: pub, OurPublicKey: pub, OurSecretKey: &sec}), zmq4.ErrSecurityMismatch},
		"CURVE, no keys":     {zmq4.WithCURVEServer(curve.ServerOptions{}), nil},
		"CURVE, no secret":   {zmq4.WithCURVEServer(curve.ServerOptions{OurPublicKey: pub}), nil},
		"CURVE, broken Rand": {zmq4.WithCURVEServer(curve.ServerOptions{OurPublicKey: pub, OurSecretKey: &sec, Rand: noEntropy}), nil},
	} {
		t.Run(name, func(t *testing.T) {
			events := make(chan zmq4.SocketEvent, 10)
			s := zmq4.NewPULL(tc.opt, zmq4.WithMonitor(events))
			defer s.Close()
			ep := freeEndpoint(t)
			err := s.Bind(psCtx(t), ep)
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Bind = %v, want %v", err, tc.want)
			}
			ev := <-events
			if ev.Type != zmq4.EventBindFailed || ev.Endpoint != ep || !errors.Is(ev.Err, err) {
				t.Fatalf("event = %+v, want EventBindFailed with the error", ev)
			}
			bindAt(t, zmq4.NewPULL(), ep) // the address was left free
		})
	}
}

func TestLateServerFailureIsReported(t *testing.T) {
	pub, sec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	entropy := &failingRand{}
	events := make(chan zmq4.SocketEvent, 10)
	s := zmq4.NewPULL(zmq4.WithMonitor(events), zmq4.WithCURVEServer(curve.ServerOptions{
		OurPublicKey: pub, OurSecretKey: &sec, Rand: entropy,
	}))
	defer s.Close()
	ep := freeEndpoint(t)
	if err := s.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	entropy.fail.Store(true)
	c, err := net.Dial("tcp", strings.TrimPrefix(ep, "tcp://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.Type != zmq4.EventHandshakeFailed {
				continue
			}
			if ev.Err == nil || !strings.Contains(ev.Err.Error(), "out of entropy") {
				t.Fatalf("Err = %v", ev.Err)
			}
			return
		case <-timeout:
			t.Fatal("no EventHandshakeFailed")
		}
	}
}
