package zmq4_test

import (
	"testing"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/transport"
	"github.com/tomi77/zmq4/internal/wire"
)

// Commands are part of the protocol, never application data.
func TestCommandsNotDeliveredAsMessages(t *testing.T) {
	ctx := psCtx(t)
	ep := freeEndpoint(t)
	router := zmq4.NewROUTER()
	t.Cleanup(func() { router.Close() })
	if err := router.Bind(ctx, ep); err != nil {
		t.Fatal(err)
	}
	raw, err := transport.Dial(ctx, ep)
	if err != nil {
		t.Fatal(err)
	}
	c, err := conn.ClientHandshake(ctx, raw, null.New(wire.Metadata{
		{Name: []byte("Socket-Type"), Value: []byte("DEALER")},
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	writeCommand(t, c, "PING", "\x00\x00")
	writeCommand(t, c, "SUBSCRIBE", "topic") // meaningless to a ROUTER
	writeCommand(t, c, "FUTURE", "")
	if err := c.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: []byte("real")}); err != nil {
		t.Fatal(err)
	}
	m, err := router.Recv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(m[1]); got != "real" {
		t.Fatalf("first message is %q", got)
	}
}
