package zmq4

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Send queues a frame for every peer or for none, so that a subscription it
// failed to add leaves nothing behind that no cancel would reach.
func TestXSUBSendIsAllOrNothing(t *testing.T) {
	for name, stuckFirst := range map[string]bool{"stuck first": true, "stuck last": false} {
		t.Run(name, func(t *testing.T) {
			s := NewXSUB()
			defer s.Close()
			stuck := newPipe(nil, []byte("1"), 1, 1, Block)
			free := newPipe(nil, []byte("2"), 8, 1, Block)
			if stuckFirst {
				s.base.pipes.add(stuck)
				s.base.pipes.add(free)
			} else {
				s.base.pipes.add(free)
				s.base.pipes.add(stuck)
			}
			send := func(frame string) error {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
				defer cancel()
				return s.Send(ctx, NewStringMsg(frame))
			}
			take := func(p *pipe) (got []string) {
				for len(p.outCh) > 0 {
					got = append(got, (<-p.outCh).body.String())
					p.room.freed()
				}
				return got
			}

			for _, frame := range []string{"\x01a", "\x00a"} {
				stuck.outCh <- pipeMsg{body: Message{[]byte("filler")}}
				if err := send(frame); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Send(%q) = %v, want DeadlineExceeded", frame, err)
				}
				if got := take(free); len(got) != 0 {
					t.Fatalf("Send(%q) failed, but a peer was told %q", frame, got)
				}
				take(stuck)
				if err := send(frame); err != nil {
					t.Fatalf("retry of %q: %v", frame, err)
				}
				for _, p := range []*pipe{stuck, free} {
					if got := take(p); len(got) != 1 || got[0] != frame {
						t.Fatalf("after %q a peer was told %q", frame, got)
					}
				}
			}
		})
	}
}

// A Send that waits goes on as soon as the full peer has room.
func TestXSUBSendGoesOnWhenThereIsRoom(t *testing.T) {
	s := NewXSUB()
	defer s.Close()
	full := newPipe(nil, []byte("1"), 1, 1, Block)
	full.outCh <- pipeMsg{}
	s.base.pipes.add(full)
	sent := make(chan error, 1)
	go func() { sent <- s.Send(context.Background(), NewStringMsg("\x01a")) }()
	time.Sleep(20 * time.Millisecond)
	<-full.outCh
	full.room.freed()
	select {
	case err := <-sent:
		if err != nil || len(full.outCh) != 1 {
			t.Fatalf("Send = %v with %d queued", err, len(full.outCh))
		}
	case <-time.After(time.Second):
		t.Fatal("Send does not notice the room")
	}
}
