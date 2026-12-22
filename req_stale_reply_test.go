package zmq4_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func expiringCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}

func reqRepOverTCP(t *testing.T) (*zmq4.REQ, *zmq4.REP) {
	t.Helper()
	rep, req := zmq4.NewREP(), zmq4.NewREQ()
	t.Cleanup(func() { req.Close(); rep.Close() })
	ep := freeEndpoint(t)
	if err := rep.Bind(psCtx(t), ep); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := req.Connect(psCtx(t), ep); err != nil {
		t.Fatalf("connect: %v", err)
	}
	return req, rep
}

func answer(t *testing.T, rep *zmq4.REP) {
	t.Helper()
	m, err := rep.Recv(psCtx(t))
	if err != nil {
		t.Fatalf("REP.Recv: %v", err)
	}
	if err := rep.Send(psCtx(t), zmq4.NewStringMsg("reply-to-"+m.String())); err != nil {
		t.Fatalf("REP.Send: %v", err)
	}
}

// As in libzmq, a timed-out Recv does not abandon the request: the late reply
// must never be taken for the answer to a later one.
func TestREQStaysWaitingAfterRecvTimeout(t *testing.T) {
	req, rep := reqRepOverTCP(t)
	if err := req.Send(psCtx(t), zmq4.NewStringMsg("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := req.Recv(expiringCtx(t)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Recv = %v, want DeadlineExceeded", err)
	}
	if err := req.Send(psCtx(t), zmq4.NewStringMsg("two")); !errors.Is(err, zmq4.ErrState) {
		t.Fatalf("Send after timeout = %v, want ErrState", err)
	}

	answer(t, rep)
	for _, want := range []string{"one", "two"} {
		if want == "two" {
			if err := req.Send(psCtx(t), zmq4.NewStringMsg(want)); err != nil {
				t.Fatal(err)
			}
			answer(t, rep)
		}
		r, err := req.Recv(psCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		if r.String() != "reply-to-"+want {
			t.Fatalf("got %q, want reply to %q", r.String(), want)
		}
	}
}

func TestREQDiscardsSurplusReply(t *testing.T) {
	router, req := zmq4.NewROUTER(), zmq4.NewREQ()
	t.Cleanup(func() { req.Close(); router.Close() })
	ep := freeEndpoint(t)
	if err := router.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	if err := req.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	exchange := func(request string, replies ...string) {
		t.Helper()
		if err := req.Send(psCtx(t), zmq4.NewStringMsg(request)); err != nil {
			t.Fatal(err)
		}
		m, err := router.Recv(psCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range replies {
			if err := router.Send(psCtx(t), zmq4.Message{m[0], nil, []byte(r)}); err != nil {
				t.Fatal(err)
			}
		}
		got, err := req.Recv(psCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		if got.String() != replies[0] {
			t.Fatalf("request %q got %q, want %q", request, got.String(), replies[0])
		}
		time.Sleep(100 * time.Millisecond) // let the surplus reply arrive
	}
	exchange("one", "first", "duplicate")
	exchange("two", "second")
}

// The only way out of waiting, besides the reply, is losing the peer.
func TestREQIdleAgainWhenPeerLeavesAfterTimeout(t *testing.T) {
	req, rep := reqRepOverTCP(t)
	if err := req.Send(psCtx(t), zmq4.NewStringMsg("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := req.Recv(expiringCtx(t)); err == nil {
		t.Fatal("expected a timeout")
	}
	rep.Close()
	if _, err := req.Recv(psCtx(t)); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv = %v, want EOF", err)
	}
	if _, err := req.Recv(psCtx(t)); !errors.Is(err, zmq4.ErrState) {
		t.Fatalf("Recv when idle = %v, want ErrState", err)
	}
}
