package zmq4_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func named(id string, opts ...zmq4.Option) []zmq4.Option {
	return append([]zmq4.Option{zmq4.WithIdentity([]byte(id))}, opts...)
}

// routedTo sends to identity x and reports whether d receives it.
func routedTo(t *testing.T, r *zmq4.ROUTER, d *zmq4.DEALER) bool {
	t.Helper()
	if err := r.Send(psCtx(t), zmq4.Message{[]byte("x"), []byte("ping")}); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := d.Recv(ctx)
	return err == nil
}

// from returns the body of the next message r receives from anyone.
func from(t *testing.T, r *zmq4.ROUTER) string {
	t.Helper()
	msg, err := r.Recv(psCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	return string(msg[1])
}

func say(t *testing.T, d *zmq4.DEALER, what string) {
	t.Helper()
	if err := d.Send(psCtx(t), zmq4.NewStringMsg(what)); err != nil {
		t.Fatal(err)
	}
}

func identityEndpoint(t *testing.T, transport string) string {
	t.Helper()
	if transport == "inproc" {
		return "inproc://" + t.Name()
	}
	return freeEndpoint(t)
}

// The first peer keeps an identity for as long as it is there.
func TestROUTERKeepsFirstOfAnIdentity(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		t.Run(transport, func(t *testing.T) {
			ep := identityEndpoint(t, transport)
			r := zmq4.NewROUTER()
			bindAt(t, r, ep)
			first := zmq4.NewDEALER(named("x")...)
			connectTo(t, first, ep)
			say(t, first, "1")
			if got := from(t, r); got != "1" {
				t.Fatalf("got %q", got)
			}

			second := zmq4.NewDEALER(named("x")...)
			connectTo(t, second, ep)
			time.Sleep(300 * time.Millisecond)
			if !routedTo(t, r, first) {
				t.Fatal("the first peer lost its route")
			}
			say(t, first, "still here")
			if got := from(t, r); got != "still here" {
				t.Fatalf("got %q", got)
			}

			if transport == "inproc" {
				return // no reconnect to be admitted by
			}
			// Once the first has gone, the second gets in by retrying.
			first.Close()
			deadline := time.Now().Add(5 * time.Second)
			for !routedTo(t, r, second) {
				if time.Now().After(deadline) {
					t.Fatal("the second peer was never admitted")
				}
				time.Sleep(50 * time.Millisecond)
			}
		})
	}
}

func TestROUTERHandover(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		t.Run(transport, func(t *testing.T) {
			ep := identityEndpoint(t, transport)
			r := zmq4.NewROUTER(zmq4.WithRouterHandover())
			bindAt(t, r, ep)
			events := make(chan zmq4.SocketEvent, 16)
			first := zmq4.NewDEALER(named("x", zmq4.WithReconnect(0, 0), zmq4.WithMonitor(events))...)
			connectTo(t, first, ep)
			say(t, first, "1")
			from(t, r)

			second := zmq4.NewDEALER(named("x")...)
			connectTo(t, second, ep)
			say(t, second, "2")
			if got := from(t, r); got != "2" {
				t.Fatalf("got %q", got)
			}
			if !routedTo(t, r, second) {
				t.Fatal("the new peer did not get the route")
			}
			time.Sleep(200 * time.Millisecond)
			if !disconnected(events) {
				t.Fatal("the old peer stayed connected")
			}
		})
	}
}

// Connect says so when the identity of the peer it reached is taken, whether
// the holder is connected or being redialled.
func TestROUTERConnectDuplicateIdentity(t *testing.T) {
	one, two := freeEndpoint(t), freeEndpoint(t)
	server := zmq4.NewDEALER(named("x")...)
	bindAt(t, server, one)
	other := zmq4.NewDEALER(named("x")...)
	bindAt(t, other, two)

	r := zmq4.NewROUTER()
	connectTo(t, r, one)
	if err := r.Connect(psCtx(t), two); !errors.Is(err, zmq4.ErrDuplicateIdentity) {
		t.Fatalf("Connect = %v, want ErrDuplicateIdentity", err)
	}

	server.Close()
	time.Sleep(200 * time.Millisecond)
	if err := r.Connect(psCtx(t), two); !errors.Is(err, zmq4.ErrDuplicateIdentity) {
		t.Fatalf("Connect while the holder is away = %v, want ErrDuplicateIdentity", err)
	}

	// The holder's own endpoint may of course come back.
	again := zmq4.NewDEALER(named("x")...)
	bindAt(t, again, one)
	deadline := time.Now().Add(5 * time.Second)
	for !routedTo(t, r, again) {
		if time.Now().After(deadline) {
			t.Fatal("the holder was not taken back")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
