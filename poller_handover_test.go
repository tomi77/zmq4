package zmq4

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// A Poller that gives up because another of its sockets was closed must not
// keep the signal it took.
func TestClosedSocketDoesNotSwallowAWakeup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for round := range 20 {
		name := fmt.Sprintf("inproc://handover-%d", round)
		x, push, y := NewPULL(), NewPUSH(), NewPULL()
		defer x.Close()
		defer push.Close()
		if err := x.Bind(ctx, name); err != nil {
			t.Fatal(err)
		}
		if err := push.Connect(ctx, name); err != nil {
			t.Fatal(err)
		}
		for len(x.base.pipes.all()) == 0 {
			time.Sleep(time.Millisecond)
		}
		a, b := NewPoller(), NewPoller()
		a.Add(x, POLLIN) //nolint:errcheck
		a.Add(y, POLLIN) //nolint:errcheck
		b.Add(x, POLLIN) //nolint:errcheck
		done := make(chan struct{})
		go func() { a.Poll(time.Second); close(done) }() //nolint:errcheck
		time.Sleep(10 * time.Millisecond)                // a waits first, so it gets the signal
		got := make(chan int, 1)
		go func() {
			ready, _ := b.Poll(200 * time.Millisecond)
			got <- len(ready)
		}()
		time.Sleep(10 * time.Millisecond)
		in := x.base.pipes.all()[0]
		in.inCh <- NewStringMsg("x")
		in.inReady <- struct{}{}
		y.Close()
		if n := <-got; n != 1 {
			t.Fatalf("round %d: the other Poller saw %d sockets", round, n)
		}
		<-done
	}
}
