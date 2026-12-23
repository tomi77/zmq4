package zmq4_test

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

type connector interface {
	Bind(context.Context, string) error
	Connect(context.Context, string) error
	Close() error
}

func everySocket() map[string]func() connector {
	return map[string]func() connector{
		"REQ":    func() connector { return zmq4.NewREQ() },
		"REP":    func() connector { return zmq4.NewREP() },
		"DEALER": func() connector { return zmq4.NewDEALER() },
		"ROUTER": func() connector { return zmq4.NewROUTER() },
		"PUSH":   func() connector { return zmq4.NewPUSH() },
		"PULL":   func() connector { return zmq4.NewPULL() },
		"PAIR":   func() connector { return zmq4.NewPAIR() },
		"PUB":    func() connector { return zmq4.NewPUB() },
		"SUB":    func() connector { return zmq4.NewSUB() },
		"XPUB":   func() connector { return zmq4.NewXPUB() },
		"XSUB":   func() connector { return zmq4.NewXSUB() },
	}
}

func TestBindAndConnectAfterClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	server := zmq4.NewROUTER()
	defer server.Close()
	ep := freeEndpoint(t)
	if err := server.Bind(ctx, ep); err != nil {
		t.Fatal(err)
	}
	for name, open := range everySocket() {
		t.Run(name, func(t *testing.T) {
			s := open()
			s.Close()
			if err := s.Connect(ctx, ep); !errors.Is(err, zmq4.ErrClosed) {
				t.Errorf("Connect = %v, want ErrClosed", err)
			}
			free := freeEndpoint(t)
			if err := s.Bind(ctx, free); !errors.Is(err, zmq4.ErrClosed) {
				t.Errorf("Bind = %v, want ErrClosed", err)
			}
			if c, err := net.Dial("tcp", strings.TrimPrefix(free, "tcp://")); err == nil {
				c.Close()
				t.Error("something is listening after Bind on a closed socket")
			}
		})
	}
}

// Close must end a Connect that is still waiting.
func TestCloseInterruptsConnect(t *testing.T) {
	// Accepts connections and never says anything.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	for _, ep := range []string{"inproc://never-bound", "tcp://" + ln.Addr().String()} {
		t.Run(ep[:3], func(t *testing.T) {
			s := zmq4.NewDEALER(zmq4.WithHandshakeTimeout(time.Minute))
			done := make(chan error, 1)
			go func() { done <- s.Connect(context.Background(), ep) }()
			time.Sleep(100 * time.Millisecond)

			start := time.Now()
			s.Close()
			if d := time.Since(start); d > time.Second {
				t.Errorf("Close took %v", d)
			}
			select {
			case err := <-done:
				if !errors.Is(err, zmq4.ErrClosed) {
					t.Errorf("Connect = %v, want ErrClosed", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Connect is still blocked after Close")
			}
		})
	}
}

// Connect and Bind racing Close must leave nothing behind.
func TestCloseRacingConnectAndBind(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	server := zmq4.NewROUTER()
	defer server.Close()
	ep := freeEndpoint(t)
	if err := server.Bind(ctx, ep); err != nil {
		t.Fatal(err)
	}
	before := runtime.NumGoroutine()
	for i := range 100 {
		s := zmq4.NewDEALER()
		var wg sync.WaitGroup
		for _, f := range []func(){
			func() { s.Connect(ctx, ep) },
			func() { s.Bind(ctx, "tcp://127.0.0.1:*") },
			func() {
				time.Sleep(time.Duration(i%20) * 50 * time.Microsecond)
				s.Close()
			},
		} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				f()
			}()
		}
		wg.Wait()
	}
	for deadline := time.Now().Add(10 * time.Second); runtime.NumGoroutine() > before+5; {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines: %d before, %d after", before, runtime.NumGoroutine())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
