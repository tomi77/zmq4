package zmq4

import (
	"sync"
	"testing"
	"time"
)

// A concurrent Recv may empty a departed peer's closed queue. That is not a
// message.
func TestDepartedQueueEmptiedByAnotherRecv(t *testing.T) {
	for end := time.Now().Add(time.Second); time.Now().Before(end); {
		ps := newPipeSet()
		p := newPipe(nil, []byte("a"), 1, 1, Block)
		ps.add(p)
		p.inCh <- NewStringMsg("x")
		p.closeInCh()
		ps.retire(p)
		var msg Message
		var from *pipe
		var wg sync.WaitGroup
		wg.Go(func() { <-p.inCh })
		wg.Go(func() { msg, from = ps.recvDeparted() })
		wg.Wait()
		if from != nil && msg == nil {
			t.Fatal("recvDeparted returned a peer and no message")
		}
	}
}
