package zmq4_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// Recv has nothing to wait for while Send is still looking for a peer.
func TestREQRecvDuringBlockedSend(t *testing.T) {
	ep := freeEndpoint(t)
	req := zmq4.NewREQ()
	defer req.Close()
	if err := req.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() { sent <- req.Send(psCtx(t), zmq4.NewStringMsg("q")) }()
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := req.Recv(ctx); !errors.Is(err, zmq4.ErrState) {
		t.Fatalf("Recv = %v, want ErrState", err)
	}

	// The Send goes on undisturbed.
	rep := zmq4.NewREP()
	connectTo(t, rep, ep)
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	if _, err := rep.Recv(psCtx(t)); err != nil {
		t.Fatal(err)
	}
	if err := rep.Send(psCtx(t), zmq4.NewStringMsg("a")); err != nil {
		t.Fatal(err)
	}
	if got, err := req.Recv(psCtx(t)); err != nil || got.String() != "a" {
		t.Fatalf("Recv = %q, %v", got, err)
	}
}
