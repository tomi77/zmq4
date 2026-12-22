package zmq4_test

import (
	"crypto/rand"
	"testing"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
	"github.com/tomi77/zmq4/zap"
)

// A server without a callback of its own rejects everyone, unless ZAP decides.
func TestServerWithoutAuthCallback(t *testing.T) {
	serverPub, serverSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		return zap.Reply{StatusCode: zap.StatusOK}, nil
	}))
	t.Cleanup(func() { router.Close() })

	for name, m := range map[string]struct{ server, client zmq4.Option }{
		"PLAIN": {zmq4.WithPLAINServer(nil), zmq4.WithPLAIN("alice", "pw")},
		"CURVE": {
			zmq4.WithCURVEServer(curve.ServerOptions{OurPublicKey: serverPub, OurSecretKey: &serverSec}),
			zmq4.WithCURVE(curve.ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec}),
		},
	} {
		t.Run(name+"/rejects", func(t *testing.T) {
			ep := freeEndpoint(t)
			bindAt(t, zmq4.NewREP(m.server), ep)
			req := zmq4.NewREQ(m.client)
			defer req.Close()
			if err := req.Connect(psCtx(t), ep); err == nil {
				t.Fatal("connected to a server that has nothing to accept with")
			}
		})
		t.Run(name+"/ZAP decides", func(t *testing.T) {
			ep := freeEndpoint(t)
			bindAt(t, zmq4.NewREP(m.server, zmq4.WithZAPDomain(router, "")), ep)
			connectTo(t, zmq4.NewREQ(m.client), ep)
		})
	}
}
