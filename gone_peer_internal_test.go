package zmq4

import (
	"context"
	"errors"
	"testing"
)

// A peer can leave between being chosen and the message being queued.
func TestSendToDepartedPeer(t *testing.T) {
	gone := func() *pipe {
		p := newPipe(nil, []byte("gone"), 1, 1, Block)
		close(p.done)
		return p
	}

	router := NewROUTER()
	defer router.Close()
	router.base.pipes.add(gone())
	if err := router.Send(context.Background(), Message{[]byte("gone"), []byte("x")}); !errors.Is(err, ErrNoRoute) {
		t.Errorf("ROUTER.Send = %v, want ErrNoRoute", err)
	}

	rep := NewREP()
	defer rep.Close()
	rep.recv, rep.envPipe = true, gone()
	if err := rep.Send(context.Background(), Message{[]byte("x")}); err != nil {
		t.Errorf("REP.Send = %v, want the reply dropped", err)
	}
}
