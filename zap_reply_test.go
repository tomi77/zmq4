package zmq4_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/zap"
)

func zapServer(t *testing.T, server zmq4.Option, reply zap.Reply, fail error, extra ...zmq4.Option) string {
	t.Helper()
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) { return reply, fail }))
	t.Cleanup(func() { router.Close() })
	ep := freeEndpoint(t)
	opts := append([]zmq4.Option{zmq4.WithZAPDomain(router, "d"), server}, extra...)
	bindAt(t, zmq4.NewREP(opts...), ep)
	return ep
}

// The ERROR reason is the bare status code, which is what libzmq looks for.
func TestZAPRefusalReasonIsStatusCode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for name, m := range mechanisms(t) {
		for _, tc := range []struct {
			code string
			fail error
		}{{"400", nil}, {"500", errors.New("handler broke")}} {
			t.Run(name+"/"+tc.code, func(t *testing.T) {
				reply := zap.Reply{StatusCode: zap.StatusDenied}
				ep := zapServer(t, m.server, reply, tc.fail)
				req := zmq4.NewREQ(m.client)
				defer req.Close()
				err := req.Connect(ctx, ep)
				if err == nil || !strings.HasSuffix(err.Error(), `peer ERROR: "`+tc.code+`"`) {
					t.Fatalf("Connect = %v; want the reason %s", err, tc.code)
				}
			})
		}
	}
}

func TestZAPUserIDIsReportedToMonitor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for name, m := range mechanisms(t) {
		t.Run(name, func(t *testing.T) {
			events := make(chan zmq4.SocketEvent, 16)
			ep := zapServer(t, m.server, zap.Reply{StatusCode: zap.StatusOK, UserID: "alice"}, nil, zmq4.WithMonitor(events))
			req := zmq4.NewREQ(m.client)
			defer req.Close()
			if err := req.Connect(ctx, ep); err != nil {
				t.Fatal(err)
			}
			for {
				select {
				case e := <-events:
					if e.Type != zmq4.EventHandshakeSucceeded {
						continue
					}
					if e.UserID != "alice" {
						t.Fatalf("UserID = %q", e.UserID)
					}
					return
				case <-ctx.Done():
					t.Fatal("no handshake event")
				}
			}
		})
	}
}
