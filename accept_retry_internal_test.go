package zmq4

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

// failingListener fails every Accept until it is closed.
type failingListener struct {
	calls     chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func newFailingListener() *failingListener {
	return &failingListener{calls: make(chan struct{}, 100), closed: make(chan struct{})}
}

func (l *failingListener) Accept() (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	default:
	}
	select {
	case l.calls <- struct{}{}:
	default:
	}
	return nil, errors.New("accept: too many open files")
}

func (l *failingListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *failingListener) Addr() net.Addr { return &net.TCPAddr{} }

func startAcceptLoop(events chan SocketEvent) (*PULL, *failingListener) {
	s := NewPULL(WithMonitor(events))
	ln := newFailingListener()
	s.base.listeners = append(s.base.listeners, ln)
	s.base.wg.Add(1)
	go s.base.acceptLoop(ln, "PULL")
	return s, ln
}

// A passing Accept error, such as running out of descriptors, must not end the
// listener.
func TestAcceptLoopRetriesAfterError(t *testing.T) {
	events := make(chan SocketEvent, 100)
	s, ln := startAcceptLoop(events)
	defer s.Close()
	for i := range 3 {
		select {
		case <-ln.calls:
		case <-time.After(2 * time.Second):
			t.Fatalf("Accept called %d times, want at least 3", i)
		}
	}
	if ev := <-events; ev.Type != EventAcceptFailed || ev.Err == nil {
		t.Fatalf("event = %+v, want EventAcceptFailed", ev)
	}
}

// Close must not wait out the retry delay.
func TestCloseInterruptsAcceptRetry(t *testing.T) {
	s, ln := startAcceptLoop(nil)
	for range 9 { // long enough for the delay to reach its cap
		select {
		case <-ln.calls:
		case <-time.After(2 * time.Second):
			t.Fatal("Accept was not retried")
		}
	}
	start := time.Now()
	s.Close()
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("Close took %v", d)
	}
}

// A listener that is closed under the loop ends it.
func TestAcceptLoopStopsOnClosedListener(t *testing.T) {
	s, ln := startAcceptLoop(nil)
	ln.Close()
	done := make(chan struct{})
	go func() {
		s.base.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the accept loop did not return")
	}
	s.Close()
}
