package zmq4_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// A Recv that is already blocked must see messages from a peer that connects
// afterwards, however many peers were there when it started waiting.
func TestRecvSeesPeerThatJoinsWhileBlocked(t *testing.T) {
	for _, already := range []int{0, 1, 2, 3} {
		t.Run(fmt.Sprintf("peers=%d", already), func(t *testing.T) {
			pull := zmq4.NewPULL()
			t.Cleanup(func() { pull.Close() })
			ep := freeEndpoint(t)
			if err := pull.Bind(psCtx(t), ep); err != nil {
				t.Fatalf("bind: %v", err)
			}
			connect := func() *zmq4.PUSH {
				push := zmq4.NewPUSH()
				t.Cleanup(func() { push.Close() })
				if err := push.Connect(psCtx(t), ep); err != nil {
					t.Fatalf("connect: %v", err)
				}
				return push
			}
			for range already {
				connect() // stays silent
			}
			time.Sleep(100 * time.Millisecond) // let the accept side register them

			got := make(chan error, 1)
			ctx := psCtx(t)
			go func() {
				_, err := pull.Recv(ctx)
				got <- err
			}()
			time.Sleep(100 * time.Millisecond) // let Recv block

			if err := connect().Send(psCtx(t), zmq4.NewStringMsg("late")); err != nil {
				t.Fatalf("send: %v", err)
			}
			if err := <-got; err != nil {
				t.Fatalf("Recv: %v", err)
			}
		})
	}
}
