package zmq4

import (
	"context"
	"testing"
	"time"
)

// "a" is held once. A cancel and then a subscribe leave it held once, so the
// subscribe has to be the last thing a peer is told. The pipes have no
// goroutines. The cancel waits on one that is full, which then leaves the set,
// so that the subscribe does not have to.
func TestXSUBChangesReachPeersInOrder(t *testing.T) {
	ctx := context.Background()
	for name, subscribe := range map[string]func(*XSUB) error{
		"Subscribe": func(s *XSUB) error { return s.Subscribe("a") },
		"Send":      func(s *XSUB) error { return s.Send(ctx, NewStringMsg("\x01a")) },
	} {
		t.Run(name, func(t *testing.T) {
			s := NewXSUB()
			if err := s.Subscribe("a"); err != nil {
				t.Fatal(err)
			}
			full := newPipe(nil, []byte("1"), 1, 1, Block)
			full.outCh <- pipeMsg{}
			free := newPipe(nil, []byte("2"), 8, 1, Block)
			s.base.pipes.add(full)
			s.base.pipes.add(free)

			done := make(chan error, 2)
			go func() { done <- s.Send(ctx, NewStringMsg("\x00a")) }()
			for held := 1; held != 0; {
				time.Sleep(time.Millisecond)
				s.state.mu.Lock()
				held = s.state.subs["a"]
				s.state.mu.Unlock()
			}
			s.base.pipes.remove(full)
			go func() { done <- subscribe(s) }()
			time.Sleep(50 * time.Millisecond)
			close(full.done)
			for range 2 {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			last := ""
			for len(free.outCh) > 0 {
				last = (<-free.outCh).body.String()
			}
			if last != "\x01a" {
				t.Fatalf("the last change sent is %q", last)
			}
		})
	}
}

// Waiting behind another change ends with the context too.
func TestXSUBSendBehindSubscribeHonoursContext(t *testing.T) {
	s := NewXSUB()
	full := newPipe(nil, []byte("1"), 1, 1, Block)
	full.outCh <- pipeMsg{}
	s.base.pipes.add(full)
	done := make(chan error, 1)
	go func() { done <- s.Subscribe("a") }()
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	sent := make(chan error, 1)
	go func() { sent <- s.Send(ctx, NewStringMsg("\x01b")) }()
	select {
	case err := <-sent:
		if err != context.DeadlineExceeded {
			t.Fatalf("Send = %v, want DeadlineExceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Send ignores its context")
	}
	close(full.done)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
