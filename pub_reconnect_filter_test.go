package zmq4_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

// listenAsSUB returns an endpoint for a publisher to connect to, and a function
// that takes its next connection as a SUB without subscribing to anything.
func listenAsSUB(t *testing.T) (ep string, accept func() *conn.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return "tcp://" + ln.Addr().String(), func() *conn.Conn {
		ln.(*net.TCPListener).SetDeadline(time.Now().Add(5 * time.Second))
		raw, err := ln.Accept()
		if err != nil {
			t.Error(err)
			return nil
		}
		c, err := conn.ServerHandshake(psCtx(t), raw, null.New(wire.Metadata{
			{Name: []byte("Socket-Type"), Value: []byte("SUB")},
		}))
		if err != nil {
			t.Error(err)
			return nil
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
}

// connectToRaw connects s to the raw subscriber that accept takes in.
func connectToRaw(t *testing.T, s socket, ep string, accept func() *conn.Conn) *conn.Conn {
	t.Helper()
	first := make(chan *conn.Conn, 1)
	go func() { first <- accept() }()
	connectTo(t, s, ep)
	c := <-first
	if c == nil {
		t.FailNow()
	}
	return c
}

// A subscriber that is back is still sent what it had asked for before, until
// its subscriptions arrive and also if they do not.
func TestPublisherKeepsFilterAcrossReconnects(t *testing.T) {
	for name, pub := range map[string]msgSocket{
		"PUB":  zmq4.NewPUB(fastReconnect),
		"XPUB": zmq4.NewXPUB(fastReconnect),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := psCtx(t)
			ep, accept := listenAsSUB(t)
			c := connectToRaw(t, pub, ep, accept)
			writeCommand(t, c, wire.SubscribeCommandName, "a")
			sendUntil(t, ctx, pub.Send, readBodies(c), "a-first")
			for range 2 {
				c.Close()
				c = accept()
				if c == nil {
					t.FailNow()
				}
				time.Sleep(50 * time.Millisecond) // the publisher has the connection too
			}
			got := readBodies(c)
			sendUntil(t, ctx, pub.Send, got, "a-again")

			writeCommand(t, c, wire.CancelCommandName, "a")
			writeCommand(t, c, wire.SubscribeCommandName, "b")
			sendUntil(t, ctx, pub.Send, got, "b")
			pub.Send(ctx, zmq4.NewStringMsg("a-cancelled"))
			pub.Send(ctx, zmq4.NewStringMsg("b-end"))
			for body := range got {
				if body == "a-cancelled" {
					t.Fatal("sent after the cancel")
				}
				if body == "b-end" {
					return
				}
			}
			t.Fatal("the connection ended")
		})
	}
}

// XPUB reports what the peer asks for on each connection, not what it kept.
func TestXPUBReportsOnlyWhatTheNewConnectionAsks(t *testing.T) {
	ep, accept := listenAsSUB(t)
	xpub := zmq4.NewXPUB(fastReconnect)
	c := connectToRaw(t, xpub, ep, accept)
	writeCommand(t, c, wire.SubscribeCommandName, "a")
	writeCommand(t, c, wire.SubscribeCommandName, "b")
	if got := fmt.Sprintf("%q", notifications(xpub)); got != `["\x01a" "\x01b"]` {
		t.Fatalf("first connection: %s", got)
	}
	c.Close()
	c = accept()
	if c == nil {
		t.FailNow()
	}
	if got := notifications(xpub); len(got) != 2 || got[0][0] != 0 || got[1][0] != 0 {
		t.Fatalf("after the loss: %q", got)
	}
	writeCommand(t, c, wire.CancelCommandName, "b")
	writeCommand(t, c, wire.SubscribeCommandName, "a")
	if got := fmt.Sprintf("%q", notifications(xpub)); got != `["\x01a"]` {
		t.Fatalf("second connection: %s", got)
	}
	c.Close()
	if got := fmt.Sprintf("%q", notifications(xpub)); got != `["\x00a"]` {
		t.Fatalf("after the second loss: %s", got)
	}
}

// Once the loss of a connection is reported, nothing is sent to it any more.
func TestPublisherKeepsWhatIsSentAfterDisconnect(t *testing.T) {
	const topics = 2000
	for round := range 5 {
		events := make(chan zmq4.SocketEvent, 64)
		ep, accept := listenAsSUB(t)
		xpub := zmq4.NewXPUB(fastReconnect, zmq4.WithRcvHWM(3*topics), zmq4.WithMonitor(events))
		c := connectToRaw(t, xpub, ep, accept)
		writeCommand(t, c, wire.SubscribeCommandName, "t")
		// Their cancelling takes a moment when the connection is lost.
		for i := range topics {
			writeCommand(t, c, wire.SubscribeCommandName, fmt.Sprint(i))
		}
		for range topics + 1 {
			if _, err := xpub.Recv(psCtx(t)); err != nil {
				t.Fatal(err)
			}
		}
		c.Close()
		waitDisconnected(t, events)
		const n = 20
		for i := range n {
			if err := xpub.Send(context.Background(), zmq4.NewStringMsg(fmt.Sprint("t", i))); err != nil {
				t.Fatal(err)
			}
		}
		c = accept()
		if c == nil {
			t.FailNow()
		}
		time.AfterFunc(2*time.Second, func() { c.Close() })
		for i := range n {
			f, err := c.ReadFrame()
			if err != nil {
				t.Fatalf("round %d: message %d never arrived", round, i)
			}
			if want := fmt.Sprint("t", i); !strings.HasPrefix(string(f.Body), want) {
				t.Fatalf("round %d: received %q, want %q", round, f.Body, want)
			}
		}
		xpub.Close()
	}
}

// XPUB tells of the subscription of every connection, although its filter still
// holds it from the one before.
func TestXPUBReportsResubscriptionAfterReconnect(t *testing.T) {
	ctx := psCtx(t)
	ep, accept := listenAsSUB(t)
	xpub := zmq4.NewXPUB(fastReconnect)
	c := connectToRaw(t, xpub, ep, accept)
	for round := range 3 {
		writeCommand(t, c, wire.SubscribeCommandName, "a")
		for _, want := range []string{"\x01a", "\x00a"} {
			m, err := xpub.Recv(ctx)
			if err != nil || string(m[0]) != want {
				t.Fatalf("round %d: Recv = %q, %v; want %q", round, m, err, want)
			}
			if want == "\x01a" {
				c.Close()
			}
		}
		if c = accept(); c == nil {
			t.FailNow()
		}
	}
}
