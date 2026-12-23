package conn

import (
	"context"
	"math"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

func commandFrame(t *testing.T, name string, data string) wire.Frame {
	t.Helper()
	body, err := wire.EncodeCommand(wire.Command{Name: name, Data: []byte(data)})
	if err != nil {
		t.Fatal(err)
	}
	return wire.Frame{Kind: wire.FrameCommand, Body: body}
}

// nullPair returns a handshaken NULL connection over TCP and the raw net.Conn
// of its peer.
func nullPair(t *testing.T, opts ...Option) (*Conn, net.Conn) {
	t.Helper()
	a, b := tcpPipePair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	meta := func(socketType string) wire.Metadata {
		return wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte(socketType)}}
	}
	done := make(chan *Conn, 1)
	go func() {
		c, err := ServerHandshake(ctx, b, null.New(meta("PULL")), opts...)
		if err != nil {
			t.Error(err)
		}
		done <- c
	}()
	if _, err := ClientHandshake(ctx, a, null.New(meta("PUSH"))); err != nil {
		t.Fatal(err)
	}
	c := <-done
	if c == nil {
		t.FailNow()
	}
	t.Cleanup(func() { c.Close() })
	return c, a
}

// readInBackground returns the first frame c.ReadFrame hands to its caller.
func readInBackground(c *Conn) <-chan string {
	got := make(chan string, 1)
	go func() {
		f, err := c.ReadFrame()
		if err != nil {
			got <- err.Error()
			return
		}
		got <- string(f.Body)
	}()
	return got
}

func expect(t *testing.T, got <-chan string, want string) {
	t.Helper()
	select {
	case s := <-got:
		if s != want {
			t.Fatalf("ReadFrame = %q, want %q", s, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("ReadFrame did not return %q", want)
	}
}

// PING is answered with its context and neither it nor PONG reaches the caller.
// The peer reads nothing until the message has arrived: the reader must not
// wait for the PONG to be written.
func TestPINGAnsweredAndHidden(t *testing.T) {
	c, peer := nullPair(t)
	got := readInBackground(c)
	fw := wire.NewFrameWriter(peer)
	for _, f := range []wire.Frame{
		commandFrame(t, "PING", "\x00\x01ctx"),
		commandFrame(t, "PONG", "ignored"),
		{Kind: wire.FrameMessage, Body: []byte("real")},
	} {
		if err := fw.WriteFrame(f); err != nil {
			t.Fatal(err)
		}
	}
	expect(t, got, "real")

	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	f, err := wire.NewFrameReader(peer).ReadFrame()
	if err != nil {
		t.Fatalf("no PONG: %v", err)
	}
	if want := commandFrame(t, "PONG", "ctx"); f.Kind != wire.FrameCommand || string(f.Body) != string(want.Body) {
		t.Fatalf("got %+v, want PONG with the PING's context", f)
	}
}

// A peer that pings without reading must not pile up writers.
func TestPINGFloodBounded(t *testing.T) {
	c, peer := nullPair(t)
	got := readInBackground(c)
	before := runtime.NumGoroutine()
	fw := wire.NewFrameWriter(peer)
	for range 100 {
		if err := fw.WriteFrame(commandFrame(t, "PING", "\x00\x00")); err != nil {
			t.Fatal(err)
		}
	}
	if extra := runtime.NumGoroutine() - before; extra > 2 {
		t.Fatalf("%d extra goroutines", extra)
	}
	if err := fw.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: []byte("real")}); err != nil {
		t.Fatal(err)
	}
	expect(t, got, "real")
}

func TestPINGAnsweredUnderCURVE(t *testing.T) {
	client, server := curveConnPair(t)
	got := readInBackground(server)
	if err := client.WriteFrame(commandFrame(t, "PING", "\x00\x00ctx")); err != nil {
		t.Fatal(err)
	}
	if err := client.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: []byte("real")}); err != nil {
		t.Fatal(err)
	}
	expect(t, got, "real")

	sealed, err := client.fr.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	f, err := client.mech.Unwrap(sealed)
	if err != nil {
		t.Fatal(err)
	}
	if want := commandFrame(t, "PONG", "ctx"); string(f.Body) != string(want.Body) {
		t.Fatalf("got %+v, want PONG with the PING's context", f)
	}
}

func TestHugeFrameClaimIsAnError(t *testing.T) {
	c, peer := nullPair(t, WithMaxFrameBodySize(math.MaxInt64))
	go func() {
		peer.Write([]byte{0x02, 0x40, 0, 0, 0, 0, 0, 0, 0}) // claims 1<<62 bytes
		peer.Close()
	}()
	if _, err := c.ReadFrame(); err == nil {
		t.Fatal("no error")
	}
}
