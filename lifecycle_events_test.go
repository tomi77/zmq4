package zmq4_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/curve"
)

// endingEvents reads events until none arrives for a while, and returns the
// types of the ones that end a connection, and the error of the last of them.
func endingEvents(events <-chan zmq4.SocketEvent) (types []zmq4.EventType, err error) {
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return types, err
			}
			if ev.Type == zmq4.EventDisconnected || ev.Type == zmq4.EventClosed {
				types, err = append(types, ev.Type), ev.Err
			}
		case <-time.After(200 * time.Millisecond):
			return types, err
		}
	}
}

func checkTurnedAway(t *testing.T, events <-chan zmq4.SocketEvent, want error) {
	t.Helper()
	types, err := endingEvents(events)
	if len(types) != 1 || types[0] != zmq4.EventDisconnected || !errors.Is(err, want) {
		t.Fatalf("final events %v with %v, want one EventDisconnected with %v", types, err, want)
	}
}

func TestRefusedConnectIsReported(t *testing.T) {
	ep := freeEndpoint(t)
	pull := zmq4.NewPULL()
	bindAt(t, pull, ep)
	t.Cleanup(func() { pull.Close() })

	events := make(chan zmq4.SocketEvent, 16)
	sub := zmq4.NewSUB(zmq4.WithMonitor(events))
	t.Cleanup(func() { sub.Close() })
	if err := sub.Connect(psCtx(t), ep); !errors.Is(err, zmq4.ErrIncompatiblePeer) {
		t.Fatalf("Connect = %v", err)
	}
	checkTurnedAway(t, events, zmq4.ErrIncompatiblePeer)
}

func TestRefusedRedialIsReported(t *testing.T) {
	ep := freeEndpoint(t)
	first := zmq4.NewPULL()
	bindAt(t, first, ep)

	events := make(chan zmq4.SocketEvent, 64)
	push := zmq4.NewPUSH(zmq4.WithMonitor(events), zmq4.WithReconnect(10*time.Millisecond, 10*time.Millisecond))
	t.Cleanup(func() { push.Close() })
	connectTo(t, push, ep)
	first.Close()
	second := zmq4.NewPUB() // no peer for a PUSH
	t.Cleanup(func() { second.Close() })
	bindAt(t, second, ep)

	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.Type == zmq4.EventDisconnected && errors.Is(ev.Err, zmq4.ErrIncompatiblePeer) {
				return
			}
		case <-deadline:
			t.Fatal("no event for a refused redial")
		}
	}
}

// A connection whose mechanism cannot even be set up is reported as a failed
// handshake, like any other.
func TestBrokenClientOptionsAreReported(t *testing.T) {
	ep := freeEndpoint(t)
	pull := zmq4.NewPULL()
	bindAt(t, pull, ep)
	t.Cleanup(func() { pull.Close() })

	events := make(chan zmq4.SocketEvent, 16)
	push := zmq4.NewPUSH(zmq4.WithMonitor(events), zmq4.WithCURVE(curve.ClientOptions{}))
	err := push.Connect(psCtx(t), ep)
	if err == nil {
		t.Fatal("Connect succeeded")
	}
	push.Close()
	for ev := range events {
		if ev.Type == zmq4.EventHandshakeFailed && ev.Err != nil {
			return
		}
	}
	t.Fatalf("no EventHandshakeFailed, Connect = %v", err)
}

// Every handshake that the monitor reports is followed by one final event, even
// when a socket closes at the same moment.
func TestFinalEventWhileClosing(t *testing.T) {
	types := map[string]func(...zmq4.Option) (server, client socket){
		"push-pull": func(o ...zmq4.Option) (socket, socket) { return zmq4.NewPULL(o...), zmq4.NewPUSH(o...) },
		"pair":      func(o ...zmq4.Option) (socket, socket) { return zmq4.NewPAIR(o...), zmq4.NewPAIR(o...) },
		"dealer-router": func(o ...zmq4.Option) (socket, socket) {
			return zmq4.NewROUTER(o...), zmq4.NewDEALER(o...)
		},
		"pub-sub": func(o ...zmq4.Option) (socket, socket) { return zmq4.NewPUB(o...), zmq4.NewSUB(o...) },
	}
	for name, make_ := range types {
		for _, transport := range []string{"tcp", "inproc"} {
			for _, watched := range []string{"server", "client"} {
				t.Run(name+"/"+transport+"/"+watched, func(t *testing.T) {
					for round := range 150 {
						events := make(chan zmq4.SocketEvent, 64)
						var serverOpts, clientOpts []zmq4.Option
						if watched == "server" {
							serverOpts = append(serverOpts, zmq4.WithMonitor(events))
						} else {
							clientOpts = append(clientOpts, zmq4.WithMonitor(events))
						}
						server, _ := make_(serverOpts...)
						_, client := make_(clientOpts...)
						ep := fmt.Sprintf("inproc://final-%s-%s-%d", name, watched, round)
						if transport == "tcp" {
							ep = freeEndpoint(t)
						}
						bindAt(t, server, ep)
						connectTo(t, client, ep)

						var seen []zmq4.SocketEvent
						for watched == "server" {
							ev := <-events
							seen = append(seen, ev)
							if ev.Type == zmq4.EventHandshakeSucceeded {
								break
							}
						}
						done := make(chan struct{})
						go func() {
							defer close(done)
							time.Sleep(time.Duration(round%7) * 20 * time.Microsecond)
							client.Close()
						}()
						time.Sleep(time.Duration(round%5) * 20 * time.Microsecond)
						server.Close()
						<-done
						for ev := range events {
							seen = append(seen, ev)
						}
						checkBalanced(t, round, seen)
					}
				})
			}
		}
	}
}

// The same when Close overtakes Connect.
func TestFinalEventWhenCloseOvertakesConnect(t *testing.T) {
	ep := freeEndpoint(t)
	pull := zmq4.NewPULL()
	bindAt(t, pull, ep)
	t.Cleanup(func() { pull.Close() })
	for round := range 600 {
		events := make(chan zmq4.SocketEvent, 64)
		push := zmq4.NewPUSH(zmq4.WithMonitor(events))
		done := make(chan struct{})
		go func() {
			defer close(done)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			push.Connect(ctx, ep) //nolint:errcheck
		}()
		time.Sleep(time.Duration(round%40) * 10 * time.Microsecond)
		push.Close()
		<-done
		var seen []zmq4.SocketEvent
		for ev := range events {
			seen = append(seen, ev)
		}
		checkBalanced(t, round, seen)
	}
}

func checkBalanced(t *testing.T, round int, seen []zmq4.SocketEvent) {
	t.Helper()
	shaken, final := 0, 0
	for _, ev := range seen {
		switch ev.Type {
		case zmq4.EventHandshakeSucceeded:
			shaken++
		case zmq4.EventDisconnected, zmq4.EventClosed:
			final++
		}
	}
	if shaken != final {
		t.Fatalf("round %d: %d handshakes, %d final events: %v", round, shaken, final, seen)
	}
}
