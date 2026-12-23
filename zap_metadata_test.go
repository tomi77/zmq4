package zmq4_test

import (
	"crypto/rand"
	"math"
	"testing"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
	"github.com/tomi77/zmq4/zap"
)

func mechanisms(t *testing.T) map[string]struct{ server, client zmq4.Option } {
	t.Helper()
	serverPub, serverSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	null := zmq4.WithLinger(0)
	return map[string]struct{ server, client zmq4.Option }{
		"NULL":  {null, null},
		"PLAIN": {zmq4.WithPLAINServer(nil), zmq4.WithPLAIN("alice", "pw")},
		"CURVE": {
			zmq4.WithCURVEServer(curve.ServerOptions{OurPublicKey: serverPub, OurSecretKey: &serverSec}),
			zmq4.WithCURVE(curve.ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec}),
		},
	}
}

// What ZAP says about a peer wins over what the peer says about itself.
func TestZAPMetadataBeatsPeerMetadata(t *testing.T) {
	for _, c := range []struct {
		name string
		zap  map[string]string
		want string
	}{
		{"same case", map[string]string{"Identity": "assigned"}, "assigned"},
		{"other case", map[string]string{"identity": "assigned"}, "assigned"},
		{"not assigned", map[string]string{"X-Role": "admin"}, "claimed"},
		// The socket type decides which peers are compatible: the peer's own
		// announcement stands.
		{"socket type", map[string]string{"Socket-Type": "PUB", "Identity": "assigned"}, "assigned"},
	} {
		router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
			return zap.Reply{StatusCode: zap.StatusOK, Metadata: c.zap}, nil
		}))
		t.Cleanup(func() { router.Close() })
		for mech, m := range mechanisms(t) {
			t.Run(c.name+"/"+mech, func(t *testing.T) {
				ep := freeEndpoint(t)
				server := zmq4.NewROUTER(m.server, zmq4.WithZAPDomain(router, "d"))
				bindAt(t, server, ep)
				client := zmq4.NewDEALER(m.client, zmq4.WithIdentity([]byte("claimed")))
				connectTo(t, client, ep)
				if err := client.Send(psCtx(t), zmq4.NewStringMsg("hi")); err != nil {
					t.Fatal(err)
				}
				got, err := server.Recv(psCtx(t))
				if err != nil {
					t.Fatal(err)
				}
				if string(got[0]) != c.want {
					t.Fatalf("routed as %q, want %q", got[0], c.want)
				}
			})
		}
	}
}

// The highest limit must not overflow when CURVE adds its overhead to it.
func TestHighestFrameLimit(t *testing.T) {
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		return zap.Reply{StatusCode: zap.StatusOK}, nil
	}))
	t.Cleanup(func() { router.Close() })
	for mech, m := range mechanisms(t) {
		t.Run(mech, func(t *testing.T) {
			ep := freeEndpoint(t)
			opts := []zmq4.Option{m.client, zmq4.WithMaxFrameSize(math.MaxInt64)}
			server := zmq4.NewPULL(m.server, zmq4.WithZAPDomain(router, "d"), zmq4.WithMaxFrameSize(math.MaxInt64))
			bindAt(t, server, ep)
			client := zmq4.NewPUSH(opts...)
			connectTo(t, client, ep)
			if err := client.Send(psCtx(t), zmq4.NewStringMsg("m")); err != nil {
				t.Fatal(err)
			}
			if _, err := server.Recv(psCtx(t)); err != nil {
				t.Fatal(err)
			}
		})
	}
}
