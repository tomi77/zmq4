package zmq4_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// Once the last message of a departed peer has been received, Poll must not
// promise another: Recv would block.
func TestPollAfterDrainingDepartedPeers(t *testing.T) {
	for round, end := 0, time.Now().Add(5*time.Second); time.Now().Before(end); round++ {
		name := fmt.Sprintf("inproc://drained-%d", round)
		pull := zmq4.NewPULL()
		if err := pull.Bind(psCtx(t), name); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				push := zmq4.NewPUSH(zmq4.WithLinger(time.Second))
				defer push.Close()
				if err := push.Connect(context.Background(), name); err != nil {
					t.Error(err)
					return
				}
				for range 5 {
					push.Send(context.Background(), zmq4.NewStringMsg("x")) //nolint:errcheck
				}
			})
		}
		recvN(t, pull.Recv, 20)
		wg.Wait()
		poller := zmq4.NewPoller()
		poller.Add(pull, zmq4.POLLIN)
		ready, err := poller.Poll(0)
		pull.Close()
		if err != nil || len(ready) != 0 {
			t.Fatalf("round %d: Poll = %d events, %v, with nothing left to receive", round, len(ready), err)
		}
	}
}
