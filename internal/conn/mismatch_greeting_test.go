package conn

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/security/plain"
)

// lateWriter holds every write back, so that a server notices the mismatch
// before its greeting is out.
type lateWriter struct{ net.Conn }

func (w lateWriter) Write(p []byte) (int, error) {
	time.Sleep(50 * time.Millisecond)
	return w.Conn.Write(p)
}

// The client has to learn why the handshake failed, which takes the whole
// greeting of the server.
func TestMechanismMismatchReachesBothSides(t *testing.T) {
	a, b := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	served := make(chan error, 1)
	go func() {
		srv := plain.NewServer(func([]byte, []byte) error { return nil }, nil)
		_, err := ServerHandshake(ctx, lateWriter{b}, srv)
		served <- err
	}()
	_, err := ClientHandshake(ctx, a, null.New(nil))
	if !errors.Is(err, ErrMechanismMismatch) {
		t.Errorf("client: %v, want ErrMechanismMismatch", err)
	}
	if err := <-served; !errors.Is(err, ErrMechanismMismatch) {
		t.Errorf("server: %v, want ErrMechanismMismatch", err)
	}
}
