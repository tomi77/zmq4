package zmq4_test

import (
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// RFC 37: the NULL mechanism has no roles, and as-server is zero.
func TestNULLGreetingHasNoServer(t *testing.T) {
	ep := freeEndpoint(t)
	s := zmq4.NewPULL()
	t.Cleanup(func() { s.Close() })
	bindAt(t, s, ep)
	c, err := net.Dial("tcp", strings.TrimPrefix(ep, "tcp://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	hello := make([]byte, 64)
	hello[0], hello[9], hello[10], hello[11] = 0xff, 0x7f, 3, 1
	copy(hello[12:], "NULL")
	if _, err := c.Write(hello); err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	got := make([]byte, 64)
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatal(err)
	}
	if got[32] != 0 {
		t.Fatalf("as-server = %d", got[32])
	}
}

// A small frame limit is one on messages: the connection's own commands pass.
func TestSmallMaxFrameSizeKeepsHeartbeats(t *testing.T) {
	ep := freeEndpoint(t)
	events := make(chan zmq4.SocketEvent, 64)
	pull := zmq4.NewPULL(zmq4.WithMaxFrameSize(4), zmq4.WithMonitor(events),
		zmq4.WithHeartbeat(20*time.Millisecond, time.Second))
	push := zmq4.NewPUSH()
	t.Cleanup(func() { pull.Close(); push.Close() })
	bindAt(t, pull, ep)
	connectTo(t, push, ep)
	time.Sleep(200 * time.Millisecond)
	for len(events) > 0 {
		if ev := <-events; ev.Type == zmq4.EventDisconnected {
			t.Fatal("dropped while idle")
		}
	}
	for _, body := range []string{"four", "longer than four"} {
		if err := push.Send(psCtx(t), zmq4.NewStringMsg(body)); err != nil {
			t.Fatal(err)
		}
	}
	if m, err := pull.Recv(psCtx(t)); err != nil || m.String() != "four" {
		t.Fatalf("Recv = %q, %v", m, err)
	}
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.Type == zmq4.EventDisconnected {
				return // for the frame that is too large
			}
		case <-deadline:
			t.Fatal("the oversized frame was accepted")
		}
	}
}
