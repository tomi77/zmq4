//go:build libzmq

package libzmq

import (
	"errors"
	"sync/atomic"
	"testing"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
	"github.com/tomi77/zmq4/zap"
)

// A libzmq NULL client of a server with ZAP must not see the handshake succeed
// unless ZAP accepted it.
func TestLibzmqNULLClientWithZAP(t *testing.T) {
	for _, status := range []string{zap.StatusOK, zap.StatusDenied} {
		t.Run(status, func(t *testing.T) {
			router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
				return zap.Reply{StatusCode: status}, nil
			}))
			t.Cleanup(func() { router.Close() })
			ep := freeEndpoint(t)
			pull := zmq4.NewPULL(zmq4.WithZAPDomain(router, "d"))
			t.Cleanup(func() { pull.Close() })
			check(t, pull.Bind(ctx(t), ep))

			push := peer(t, pz.PUSH)
			addr := "inproc://zap-monitor-" + status
			check(t, push.Monitor(addr, pz.EVENT_HANDSHAKE_SUCCEEDED|pz.EVENT_DISCONNECTED))
			watch := peer(t, pz.PAIR)
			check(t, watch.Connect(addr))
			check(t, push.Connect(ep))

			event, _, _, err := watch.RecvEvent(0)
			check(t, err)
			if status == zap.StatusDenied {
				if event != pz.EVENT_DISCONNECTED {
					t.Fatalf("first event = %v, want a disconnect without a handshake", event)
				}
				return
			}
			if event != pz.EVENT_HANDSHAKE_SUCCEEDED {
				t.Fatalf("first event = %v, want a successful handshake", event)
			}
			_, err = push.Send("hi", 0)
			check(t, err)
			msg, err := pull.Recv(ctx(t))
			check(t, err)
			if msg.String() != "hi" {
				t.Fatalf("got %q", msg.String())
			}
		})
	}
}

// After a temporary failure (300) a libzmq client tries again.
func TestLibzmqRetriesAfterTemporaryZAPFailure(t *testing.T) {
	var calls atomic.Int32
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		if calls.Add(1) == 1 {
			return zap.Reply{StatusCode: zap.StatusTemporary}, nil
		}
		return zap.Reply{StatusCode: zap.StatusOK}, nil
	}))
	t.Cleanup(func() { router.Close() })
	ep := freeEndpoint(t)
	pull := zmq4.NewPULL(zmq4.WithZAPDomain(router, "d"))
	t.Cleanup(func() { pull.Close() })
	check(t, pull.Bind(ctx(t), ep))

	push := peer(t, pz.PUSH)
	check(t, push.Connect(ep))
	_, err := push.Send("hi", 0)
	check(t, err)
	msg, err := pull.Recv(ctx(t))
	check(t, err)
	if msg.String() != "hi" || calls.Load() != 2 {
		t.Fatalf("got %q after %d ZAP requests", msg.String(), calls.Load())
	}
}

// A client refused by the Authorizer sees what it would see from ZAP.
func TestLibzmqSeesAuthorizerRefusal(t *testing.T) {
	spub, ssec, err := curve.GenerateKeyPair(nil)
	check(t, err)
	cpub, csec, err := pz.NewCurveKeypair()
	check(t, err)
	rep := zmq4.NewREP(zmq4.WithCURVEServer(curve.ServerOptions{
		OurPublicKey: spub, OurSecretKey: &ssec,
		Authorizer: func(curve.PublicKey, curve.Metadata) error { return errors.New("not on the list") },
	}))
	t.Cleanup(func() { rep.Close() })
	ep := freeEndpoint(t)
	check(t, rep.Bind(ctx(t), ep))

	req := peer(t, pz.REQ)
	check(t, req.ClientAuthCurve(pz.Z85encode(string(spub[:])), cpub, csec))
	const addr = "inproc://authorizer-refusal"
	check(t, req.Monitor(addr, pz.EVENT_HANDSHAKE_FAILED_AUTH))
	watch := peer(t, pz.PAIR)
	check(t, watch.Connect(addr))
	check(t, req.Connect(ep))

	event, _, value, err := watch.RecvEvent(0)
	check(t, err)
	if event != pz.EVENT_HANDSHAKE_FAILED_AUTH || value != 400 {
		t.Fatalf("event = %v %d, want an authentication failure with 400", event, value)
	}
}

// libzmq tells a refused client from a broken connection by the reason of the
// ERROR, which has to be the bare status code. PLAIN is not covered: the libzmq
// client does not recognise a correctly encoded ERROR there.
func TestLibzmqSeesZAPRefusal(t *testing.T) {
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		return zap.Reply{StatusCode: zap.StatusDenied}, nil
	}))
	t.Cleanup(func() { router.Close() })

	for _, mech := range []string{"NULL", "CURVE"} {
		t.Run(mech, func(t *testing.T) {
			opts := []zmq4.Option{zmq4.WithZAPDomain(router, "d")}
			req := peer(t, pz.REQ)
			if mech == "CURVE" {
				opts = append(opts, curveServer(t, req))
			}
			rep := zmq4.NewREP(opts...)
			t.Cleanup(func() { rep.Close() })
			ep := freeEndpoint(t)
			check(t, rep.Bind(ctx(t), ep))

			addr := "inproc://zap-refusal-" + mech
			check(t, req.Monitor(addr, pz.EVENT_HANDSHAKE_FAILED_AUTH))
			watch := peer(t, pz.PAIR)
			check(t, watch.Connect(addr))
			check(t, req.Connect(ep))

			event, _, value, err := watch.RecvEvent(0)
			check(t, err)
			if event != pz.EVENT_HANDSHAKE_FAILED_AUTH || value != 400 {
				t.Fatalf("event = %v %d, want an authentication failure with 400", event, value)
			}
		})
	}
}
