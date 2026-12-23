package zmq4_test

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/zap"
)

// The requests of clients whose handshake is over must not hold up the others.
func TestZAPSkipsAbandonedRequests(t *testing.T) {
	const clients = 40
	var calls atomic.Int32
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		calls.Add(1)
		time.Sleep(100 * time.Millisecond)
		return zap.Reply{StatusCode: "200"}, nil
	}))
	t.Cleanup(func() { router.Close() })
	ep := freeEndpoint(t)
	srv := zmq4.NewPULL(zmq4.WithZAPDomain(router, ""), zmq4.WithHandshakeTimeout(500*time.Millisecond))
	bindAt(t, srv, ep)
	t.Cleanup(func() { srv.Close() })

	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			c := zmq4.NewPUSH()
			defer c.Close()
			c.Connect(psCtx(t), ep) //nolint:errcheck
		})
	}
	wg.Wait()
	time.Sleep(300 * time.Millisecond) // the call under way ends
	before, start := calls.Load(), time.Now()
	c := zmq4.NewPUSH()
	connectTo(t, c, ep)
	if took := time.Since(start); took > 400*time.Millisecond {
		t.Errorf("a new client waited %v", took)
	}
	if n := calls.Load() - before; n != 1 || before > 8 {
		t.Errorf("handler calls: %d for the clients, then %d for the new one", before, n)
	}
}

// Behind a handler that hangs, nothing piles up past the handshake timeout.
func TestZAPHungHandlerDoesNotPileUp(t *testing.T) {
	release := make(chan struct{})
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		<-release
		return zap.Reply{StatusCode: "200"}, nil
	}))
	t.Cleanup(func() { router.Close() })
	t.Cleanup(func() { close(release) })
	ep := freeEndpoint(t)
	srv := zmq4.NewPULL(zmq4.WithZAPDomain(router, ""), zmq4.WithHandshakeTimeout(200*time.Millisecond))
	bindAt(t, srv, ep)
	t.Cleanup(func() { srv.Close() })

	before := runtime.NumGoroutine()
	for range 30 {
		c := zmq4.NewPUSH()
		c.Connect(psCtx(t), ep) //nolint:errcheck
		c.Close()
	}
	deadline := time.Now().Add(2 * time.Second)
	// One call is still in the handler.
	for runtime.NumGoroutine() > before+5 {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines: %d before, %d after the handshakes", before, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
