package zmq4

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

type failingWrites struct {
	net.Conn
	fail atomic.Bool
}

func (c *failingWrites) Write(b []byte) (int, error) {
	if c.fail.Load() {
		return 0, &net.OpError{Op: "write", Err: os.NewSyscallError("write", syscall.ETIMEDOUT)}
	}
	return c.Conn.Write(b)
}

// Any failed write ends the use of a pipe, even while its reader is stuck on a
// full queue and cannot notice.
func TestWriteTimeoutLeavesNoPipeWithoutWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	cc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	sc, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	meta := wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("DEALER")}}
	peerCh := make(chan *conn.Conn, 1)
	go func() {
		c, _ := conn.ClientHandshake(ctx, cc, null.New(meta))
		peerCh <- c
	}()
	bad := &failingWrites{Conn: sc}
	c, err := conn.ServerHandshake(ctx, bad, null.New(meta))
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peerCh
	defer peer.Close()
	d := NewDEALER(WithRcvHWM(1))
	defer d.Close()
	if _, err := d.base.addConn(c, "DEALER", nil); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := peer.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: []byte("in")}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	bad.fail.Store(true)
	if err := d.Send(ctx, NewStringMsg("trigger")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if err := d.Send(short, NewStringMsg("m")); err == nil {
		t.Fatal("Send queued a message on a pipe that has no writer")
	}
}
