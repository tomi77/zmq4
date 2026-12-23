package zmq4_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/zap"
)

func TestMaxMessageSize(t *testing.T) {
	big := func(frames, size int) zmq4.Message {
		m := make(zmq4.Message, frames)
		for i := range m {
			m[i] = make([]byte, size)
		}
		return m
	}
	// Accepts the CURVE clients, for which the server has no callback.
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		return zap.Reply{StatusCode: zap.StatusOK}, nil
	}))
	t.Cleanup(func() { router.Close() })
	for name, m := range mechanisms(t) {
		if name == "PLAIN" {
			continue // framed like NULL
		}
		for i, over := range []zmq4.Message{
			big(100, 0),  // nothing but frames
			big(2, 3000), // frames that fit one at a time
			big(1, 5000),
		} {
			t.Run(fmt.Sprintf("%s/%d", name, i), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				ep := freeEndpoint(t)
				pull := zmq4.NewPULL(zmq4.WithMaxMessageSize(4096), zmq4.WithZAPDomain(router, "d"), m.server)
				bindAt(t, pull, ep)
				push := zmq4.NewPUSH(zmq4.WithReconnect(0, 0), m.client)
				connectTo(t, push, ep)

				fits := big(4, 512)
				if err := push.Send(ctx, fits); err != nil {
					t.Fatal(err)
				}
				if got, err := pull.Recv(ctx); err != nil || len(got) != len(fits) {
					t.Fatalf("Recv = %d frames, %v", len(got), err)
				}
				if err := push.Send(ctx, over); err != nil {
					t.Fatal(err)
				}
				short, done := context.WithTimeout(ctx, 300*time.Millisecond)
				defer done()
				if got, err := pull.Recv(short); err == nil {
					t.Fatalf("received a message of %d frames over the limit", len(got))
				}
			})
		}
	}
}
