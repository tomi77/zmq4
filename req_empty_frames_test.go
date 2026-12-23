package zmq4_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// Only the delimiter is REQ's; empty frames after it belong to the reply.
func TestREQKeepsLeadingEmptyFramesOfReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, ep := range []string{freeEndpoint(t), "inproc://req-empty-frames"} {
		rep := zmq4.NewREP()
		bindAt(t, rep, ep)
		req := zmq4.NewREQ()
		connectTo(t, req, ep)
		for _, want := range []zmq4.Message{{{}, []byte("x")}, {{}}} {
			if err := req.Send(ctx, want); err != nil {
				t.Fatal(err)
			}
			got, err := rep.Recv(ctx)
			if err != nil || len(got) != len(want) {
				t.Fatalf("%s: request = %q, %v; want %q", ep, got, err, want)
			}
			if err := rep.Send(ctx, got); err != nil {
				t.Fatal(err)
			}
			got, err = req.Recv(ctx)
			if err != nil || len(got) != len(want) || !reflect.DeepEqual(string(got[len(got)-1]), string(want[len(want)-1])) {
				t.Fatalf("%s: reply = %q, %v; want %q", ep, got, err, want)
			}
		}
	}
}
