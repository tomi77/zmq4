package zmq4_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/zap"
)

// A NULL client must not believe it is connected before ZAP has let it in, and
// one that ZAP rejects must be told so by Connect.
func TestNULLWithZAP(t *testing.T) {
	for _, status := range []string{zap.StatusOK, zap.StatusDenied} {
		for _, transport := range []string{"tcp", "inproc", "ipc"} {
			t.Run(status+"/"+transport, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
					// Long enough for a premature READY to get there first.
					time.Sleep(20 * time.Millisecond)
					return zap.Reply{StatusCode: status}, nil
				}))
				defer router.Close()

				var ep string
				switch transport {
				case "tcp":
					ep = freeEndpoint(t)
				case "inproc":
					ep = "inproc://null-zap-" + status
				case "ipc":
					ep = "ipc://" + filepath.Join(t.TempDir(), "s")
				}
				pull := zmq4.NewPULL(zmq4.WithZAPDomain(router, "d"))
				defer pull.Close()
				if err := pull.Bind(ctx, ep); err != nil {
					t.Fatal(err)
				}
				push := zmq4.NewPUSH()
				defer push.Close()
				err := push.Connect(ctx, ep)
				if status == zap.StatusDenied {
					if err == nil {
						t.Fatal("Connect of a rejected client succeeded")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				sendN(t, push.Send, 1)
				recvN(t, pull.Recv, 1)
			})
		}
	}
}
