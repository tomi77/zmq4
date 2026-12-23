package conn

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security/plain"
	"github.com/tomi77/zmq4/internal/wire"
)

// lateGreeting holds up the first write, which is the greeting.
type lateGreeting struct {
	net.Conn
	writes atomic.Int32
}

func (c *lateGreeting) Write(b []byte) (int, error) {
	if c.writes.Add(1) == 1 {
		time.Sleep(50 * time.Millisecond)
	}
	return c.Conn.Write(b)
}

// A peer that does not wait for our greeting must still get it first.
func TestServerSendsGreetingBeforeAnyCommand(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	mech := plain.NewServer(func(_, _ []byte) error { return nil },
		wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("PULL")}})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ServerHandshake(ctx, &lateGreeting{Conn: server}, mech) //nolint:errcheck
	}()
	defer func() { <-done }()

	if err := wire.WriteGreeting(client, wire.Greeting{Mechanism: "PLAIN"}); err != nil {
		t.Fatal(err)
	}
	// HELLO with an empty user name and password, not waiting for anything.
	body, err := wire.EncodeCommand(wire.Command{Name: "HELLO", Data: []byte{0, 0}})
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.NewFrameWriter(client).WriteFrame(wire.Frame{Kind: wire.FrameCommand, Body: body}); err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 1)
	client.SetReadDeadline(time.Now().Add(time.Second)) //nolint:errcheck
	if _, err := io.ReadFull(client, first); err != nil || first[0] != 0xFF {
		t.Fatalf("first byte = %#x, %v; want the greeting", first[0], err)
	}
	client.Close()
}
