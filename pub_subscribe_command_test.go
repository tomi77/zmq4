package zmq4_test

// libzmq sends subscriptions to ZMTP 3.1 peers as SUBSCRIBE / CANCEL commands
// (RFC 37) rather than as 0x01 / 0x00 message frames. These tests drive PUB and
// XPUB with a raw ZMTP peer that does the same, so no libzmq is needed.

import (
	"context"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/transport"
	"github.com/tomi77/zmq4/internal/wire"
)

// rawSUB connects to endpoint and completes a NULL handshake as a SUB socket.
func rawSUB(t *testing.T, ctx context.Context, endpoint string) *conn.Conn {
	t.Helper()
	raw, err := transport.Dial(ctx, endpoint)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c, err := conn.ClientHandshake(ctx, raw, null.New(wire.Metadata{
		{Name: []byte("Socket-Type"), Value: []byte("SUB")},
	}))
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func writeCommand(t *testing.T, c *conn.Conn, name, topic string) {
	t.Helper()
	body, err := wire.EncodeCommand(wire.Command{Name: name, Data: []byte(topic)})
	if err != nil {
		t.Fatalf("encode %s: %v", name, err)
	}
	if err := c.WriteFrame(wire.Frame{Kind: wire.FrameCommand, Body: body}); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// readBodies starts the single reader of c and returns the message bodies.
func readBodies(c *conn.Conn) <-chan string {
	ch := make(chan string, 1024)
	go func() {
		defer close(ch)
		for {
			f, err := c.ReadFrame()
			if err != nil {
				return
			}
			ch <- string(f.Body)
		}
	}()
	return ch
}

// sendUntil publishes msg repeatedly until got yields it: subscriptions are
// applied asynchronously (slow joiner).
func sendUntil(t *testing.T, ctx context.Context, send func(context.Context, zmq4.Message) error, got <-chan string, msg string) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := send(ctx, zmq4.NewStringMsg(msg)); err != nil {
			t.Fatalf("send: %v", err)
		}
		select {
		case b, ok := <-got:
			if !ok {
				t.Fatalf("connection closed while waiting for %q", msg)
			}
			if b == msg {
				return
			}
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("%q was never delivered", msg)
		}
	}
}

func TestPUBHonoursSubscribeAndCancelCommands(t *testing.T) {
	ctx := psCtx(t)
	endpoint := freeEndpoint(t)
	pub := zmq4.NewPUB()
	t.Cleanup(func() { pub.Close() })
	if err := pub.Bind(ctx, endpoint); err != nil {
		t.Fatalf("bind: %v", err)
	}
	c := rawSUB(t, ctx, endpoint)
	got := readBodies(c)

	writeCommand(t, c, wire.SubscribeCommandName, "a")
	sendUntil(t, ctx, pub.Send, got, "a-1")

	writeCommand(t, c, wire.CancelCommandName, "a")
	// Commands are processed in order: once "b-1" arrives, the CANCEL has
	// been applied too.
	writeCommand(t, c, wire.SubscribeCommandName, "b")
	sendUntil(t, ctx, pub.Send, got, "b-1")

	for _, m := range []string{"a-2", "b-2"} {
		if err := pub.Send(ctx, zmq4.NewStringMsg(m)); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	for {
		select {
		case b := <-got:
			switch b {
			case "a-2":
				t.Fatal("message delivered after CANCEL")
			case "b-2":
				return
			}
		case <-ctx.Done():
			t.Fatal("b-2 was never delivered")
		}
	}
}

func TestXPUBReportsSubscribeCommandsAsMessages(t *testing.T) {
	ctx := psCtx(t)
	endpoint := freeEndpoint(t)
	xpub := zmq4.NewXPUB()
	t.Cleanup(func() { xpub.Close() })
	if err := xpub.Bind(ctx, endpoint); err != nil {
		t.Fatalf("bind: %v", err)
	}
	c := rawSUB(t, ctx, endpoint)

	for _, step := range []struct{ command, want string }{
		{wire.SubscribeCommandName, "\x01topic"},
		{wire.CancelCommandName, "\x00topic"},
	} {
		writeCommand(t, c, step.command, "topic")
		msg, err := xpub.Recv(ctx)
		if err != nil {
			t.Fatalf("Recv after %s: %v", step.command, err)
		}
		if msg.String() != step.want {
			t.Fatalf("after %s got %q, want %q", step.command, msg.String(), step.want)
		}
	}
}
