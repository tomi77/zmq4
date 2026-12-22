package zmq4

import (
	"context"
	"testing"
)

// PUB.Send makes one copy of a message for all matching subscribers, not one
// per subscriber. The pipes have no goroutines, so the queues can be inspected.
func TestPUBSendCopiesOnceForAllSubscribers(t *testing.T) {
	pub := NewPUB()
	var pipes [3]*pubPipe
	for i := range pipes {
		pipes[i] = newPubPipe(nil, nil, 1)
		pipes[i].addSub([]byte("t"))
		pub.pubPipes.add(pipes[i])
	}

	msg := NewStringMsg("t", "payload")
	if err := pub.Send(context.Background(), msg); err != nil {
		t.Fatal(err)
	}

	first := <-pipes[0].outCh
	if &first[1][0] == &msg[1][0] {
		t.Fatal("the queued message aliases the caller's buffer")
	}
	for i, pp := range pipes[1:] {
		if got := <-pp.outCh; &got[1][0] != &first[1][0] {
			t.Fatalf("subscriber %d got its own copy", i+1)
		}
	}
}
