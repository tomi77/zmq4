package zmq4

import (
	"slices"
	"testing"

	"github.com/tomi77/zmq4/internal/conn"
)

func queuedBodies(msgs []conn.Outgoing) (s []string) {
	for _, m := range msgs {
		s = append(s, string(m.Body[0]))
	}
	return s
}

// What a failed write did not start on goes out first the next time, ahead of
// what was held already and of the queue, and in the order it was sent.
func TestHeldMessagesKeepTheirOrder(t *testing.T) {
	p := newPipe(nil, nil, 1000, 1, Block)
	for _, s := range []string{"d", "e"} {
		p.outCh <- pipeMsg{body: NewMsg([]byte(s))}
	}
	p.held.putBack([]conn.Outgoing{{Body: NewMsg([]byte("c"))}})
	p.held.putBack([]conn.Outgoing{{Body: NewMsg([]byte("a"))}, {Body: NewMsg([]byte("b"))}})
	if p.held.len() != 3 {
		t.Fatalf("held = %d, want 3", p.held.len())
	}

	p.room = &roomSignal{}
	if !p.gather(nil) {
		t.Fatal("nothing gathered")
	}
	if got, want := queuedBodies(p.batch.msgs), []string{"a", "b", "c", "d", "e"}; !slices.Equal(got, want) {
		t.Fatalf("batch = %q, want %q", got, want)
	}
	if p.held.len() != 0 {
		t.Fatalf("held = %d after gather", p.held.len())
	}
}

// A small send queue keeps writing message by message, so that its HWM means
// what it did.
func TestBatchStaysWithinTheQueue(t *testing.T) {
	for hwm, want := range map[int]int{1: 1, 8: 1, 16: 2, 1000: 64, 100000: 64} {
		if got := batchLimit(hwm); got != want {
			t.Errorf("batchLimit(%d) = %d, want %d", hwm, got, want)
		}
	}
}

// Peers with messages waiting are served in turn.
func TestRecvQueuedTakesTurns(t *testing.T) {
	ps := newPipeSet()
	for _, name := range []string{"a", "b", "c"} {
		p := newPipe(nil, []byte(name), 1, 4, Block)
		for range 2 {
			p.inCh <- NewMsg([]byte(name))
		}
		ps.add(p)
	}
	var got []string
	for {
		msg, p := ps.recvQueued()
		if p == nil {
			break
		}
		got = append(got, string(msg[0]))
	}
	if want := []string{"a", "b", "c", "a", "b", "c"}; !slices.Equal(got, want) {
		t.Fatalf("order = %q, want %q", got, want)
	}
}
