package zmq4_test

import (
	"strings"
	"testing"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
	"github.com/tomi77/zmq4/zap"
)

// RFC 27: on a temporary failure (300) the server closes the connection without
// an ERROR, so that the client tries again. A refusal (400) is told to it.
func TestZAPTemporaryFailureSendsNoError(t *testing.T) {
	serverPub, serverSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	mechanisms := map[string]struct{ server, client []zmq4.Option }{
		"NULL": {},
		"PLAIN": {
			server: []zmq4.Option{zmq4.WithPLAINServer(func(_, _ []byte) error { return nil })},
			client: []zmq4.Option{zmq4.WithPLAIN("u", "p")},
		},
		"CURVE": {
			server: []zmq4.Option{zmq4.WithCURVEServer(curve.ServerOptions{
				OurPublicKey: serverPub, OurSecretKey: &serverSec,
			})},
			client: []zmq4.Option{zmq4.WithCURVE(curve.ClientOptions{
				ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec,
			})},
		},
	}
	for name, m := range mechanisms {
		for _, status := range []string{"300", "400"} {
			t.Run(name+"/"+status, func(t *testing.T) {
				router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
					return zap.Reply{StatusCode: status}, nil
				}))
				t.Cleanup(func() { router.Close() })
				ep := freeEndpoint(t)
				srv := zmq4.NewPULL(append(m.server, zmq4.WithZAPDomain(router, ""))...)
				bindAt(t, srv, ep)
				t.Cleanup(func() { srv.Close() })

				c := zmq4.NewPUSH(m.client...)
				t.Cleanup(func() { c.Close() })
				err := c.Connect(psCtx(t), ep)
				if err == nil {
					t.Fatal("Connect succeeded")
				}
				// An ERROR shows up in the client's error, with its reason quoted.
				told := strings.Contains(err.Error(), "peer ERROR")
				if told != (status == "400") || told && !strings.Contains(err.Error(), `"400"`) {
					t.Errorf("Connect = %v", err)
				}
			})
		}
	}
}
