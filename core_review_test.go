package zmq4_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func within(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// A ROUTER that keeps the queue of a lost connection never loses the route.
func TestROUTERRouteWhileConnectionIsLost(t *testing.T) {
	for round, end := 0, time.Now().Add(4*time.Second); time.Now().Before(end); round++ {
		ep := freeEndpoint(t)
		d := zmq4.NewDEALER(zmq4.WithIdentity([]byte("D")))
		bindAt(t, d, ep)
		r := zmq4.NewROUTER(zmq4.WithSndHWM(100000))
		connectTo(t, r, ep)
		go func() { time.Sleep(time.Millisecond); d.Close() }()
		for e := time.Now().Add(8 * time.Millisecond); time.Now().Before(e); {
			if err := r.Send(psCtx(t), zmq4.NewStringMsg("D", "x")); err != nil {
				t.Fatalf("round %d: Send = %v", round, err)
			}
		}
		r.Close()
		d.Close()
	}
}

// A backlog left by a departed peer must not shut out a connected one.
func TestDepartedPeerDoesNotStarveLiveOne(t *testing.T) {
	ep := freeEndpoint(t)
	events := make(chan zmq4.SocketEvent, 16)
	pull := zmq4.NewPULL(zmq4.WithMonitor(events))
	bindAt(t, pull, ep)
	t.Cleanup(func() { pull.Close() })
	gone := zmq4.NewPUSH(zmq4.WithLinger(time.Second))
	connectTo(t, gone, ep)
	live := zmq4.NewPUSH()
	connectTo(t, live, ep)
	t.Cleanup(func() { live.Close() })
	for range 200 {
		if err := gone.Send(psCtx(t), zmq4.NewStringMsg("old")); err != nil {
			t.Fatal(err)
		}
	}
	if err := live.Send(psCtx(t), zmq4.NewStringMsg("live")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // both have their messages queued
	gone.Close()
	waitDisconnected(t, events)
	for i := range 201 {
		m, err := pull.Recv(psCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		if string(m[0]) == "live" {
			if i > 4 {
				t.Fatalf("the live peer was served only after %d messages", i)
			}
			return
		}
	}
	t.Fatal("the live peer was never served")
}

// What a departed peer sent comes before what its successor sends.
func TestDepartedPeerComesBeforeItsSuccessor(t *testing.T) {
	for _, ep := range []string{freeEndpoint(t), "inproc://successor"} {
		events := make(chan zmq4.SocketEvent, 16)
		pair := zmq4.NewPAIR(zmq4.WithMonitor(events))
		bindAt(t, pair, ep)
		t.Cleanup(func() { pair.Close() })
		for _, body := range []string{"old", "new"} {
			c := zmq4.NewPAIR(zmq4.WithLinger(time.Second))
			connectTo(t, c, ep)
			for range 20 {
				if err := c.Send(psCtx(t), zmq4.NewStringMsg(body)); err != nil {
					t.Fatal(err)
				}
			}
			c.Close()
			waitDisconnected(t, events)
		}
		for i := range 40 {
			want := "old"
			if i >= 20 {
				want = "new"
			}
			m, err := pair.Recv(psCtx(t))
			if err != nil || string(m[0]) != want {
				t.Fatalf("%s: message %d = %q, %v; want %q", ep, i, m, err, want)
			}
		}
	}
}

// Only one Recv can get the reply or learn that the peer is gone.
func TestREQConcurrentRecvWhenThePeerLeaves(t *testing.T) {
	ep := freeEndpoint(t)
	rep := zmq4.NewREP()
	bindAt(t, rep, ep)
	req := zmq4.NewREQ(zmq4.WithReconnect(0, 0))
	connectTo(t, req, ep)
	t.Cleanup(func() { req.Close() })
	if err := req.Send(psCtx(t), zmq4.NewStringMsg("q")); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 2)
	for range 2 {
		go func() { _, err := req.Recv(psCtx(t)); errs <- err }()
	}
	time.Sleep(100 * time.Millisecond)
	rep.Close()
	a, b := <-errs, <-errs
	if errors.Is(a, zmq4.ErrState) {
		a, b = b, a
	}
	if errors.Is(a, zmq4.ErrState) || !errors.Is(b, zmq4.ErrState) {
		t.Fatalf("Recv = %v and %v; want one of them ErrState", a, b)
	}
}

// A request sent after the peer was found gone goes to another one.
func TestREQRetryAvoidsTheLostPeer(t *testing.T) {
	for round, end := 0, time.Now().Add(5*time.Second); time.Now().Before(end); round++ {
		n1, n2 := fmt.Sprintf("inproc://retry-a%d", round), fmt.Sprintf("inproc://retry-b%d", round)
		r1, r2, req := zmq4.NewREP(), zmq4.NewREP(), zmq4.NewREQ()
		bindAt(t, r1, n1)
		bindAt(t, r2, n2)
		connectTo(t, req, n1)
		if err := req.Send(psCtx(t), zmq4.NewStringMsg("1")); err != nil {
			t.Fatal(err)
		}
		connectTo(t, req, n2)
		go r1.Close()
		if _, err := req.Recv(psCtx(t)); err != nil {
			if err := req.Send(psCtx(t), zmq4.NewStringMsg("2")); err != nil {
				t.Fatal(err)
			}
			if _, err := r2.Recv(within(t, time.Second)); err != nil {
				t.Fatalf("round %d: the retry never reached the live peer: %v", round, err)
			}
		}
		req.Close()
		r1.Close()
		r2.Close()
	}
}

// Without the empty delimiter frame a message is not a reply.
func TestREQIgnoresRepliesWithoutDelimiter(t *testing.T) {
	ep := freeEndpoint(t)
	req := zmq4.NewREQ()
	bindAt(t, req, ep)
	t.Cleanup(func() { req.Close() })
	rep := rawPeer(t, ep, "REP")
	p := zmq4.NewPoller()
	if err := p.Add(req, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}
	if err := req.Send(psCtx(t), zmq4.NewStringMsg("q")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := rep.ReadFrame(); err != nil {
			t.Fatal(err)
		}
	}
	write(t, rep, "junk")
	if ready, err := p.Poll(100 * time.Millisecond); err != nil || len(ready) != 0 {
		t.Fatalf("Poll = %v, %v before there is a reply", ready, err)
	}
	write(t, rep, "", "real")
	if m, err := req.Recv(psCtx(t)); err != nil || len(m) != 1 || string(m[0]) != "real" {
		t.Fatalf("Recv = %q, %v", m, err)
	}
}

func TestREPRecvAfterCloseWithReplyOwed(t *testing.T) {
	rep, req := zmq4.NewREP(), zmq4.NewREQ()
	bindAt(t, rep, "inproc://owed")
	connectTo(t, req, "inproc://owed")
	t.Cleanup(func() { req.Close() })
	if err := req.Send(psCtx(t), zmq4.NewStringMsg("q")); err != nil {
		t.Fatal(err)
	}
	if _, err := rep.Recv(psCtx(t)); err != nil {
		t.Fatal(err)
	}
	rep.Close()
	if _, err := rep.Recv(psCtx(t)); !errors.Is(err, zmq4.ErrClosed) {
		t.Fatalf("Recv = %v; want ErrClosed", err)
	}
}

func TestPollClosedSocketWithQueuedMessages(t *testing.T) {
	ep := freeEndpoint(t)
	pull, push := zmq4.NewPULL(), zmq4.NewPUSH()
	bindAt(t, pull, ep)
	connectTo(t, push, ep)
	t.Cleanup(func() { push.Close() })
	for range 2 {
		if err := push.Send(psCtx(t), zmq4.NewStringMsg("x")); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	pull.Close()
	p := zmq4.NewPoller()
	if err := p.Add(pull, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}
	if ready, err := p.Poll(time.Second); !errors.Is(err, zmq4.ErrClosed) {
		t.Fatalf("Poll = %v, %v; want ErrClosed", ready, err)
	}
}

func TestTwoPollersBothSeeAMessage(t *testing.T) {
	ep := freeEndpoint(t)
	pull, push := zmq4.NewPULL(), zmq4.NewPUSH()
	bindAt(t, pull, ep)
	connectTo(t, push, ep)
	t.Cleanup(func() { pull.Close(); push.Close() })
	got := make(chan int, 2)
	for range 2 {
		p := zmq4.NewPoller()
		if err := p.Add(pull, zmq4.POLLIN); err != nil {
			t.Fatal(err)
		}
		go func() {
			ready, _ := p.Poll(2 * time.Second)
			got <- len(ready)
		}()
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	if err := push.Send(psCtx(t), zmq4.NewStringMsg("x")); err != nil {
		t.Fatal(err)
	}
	a, b := <-got, <-got
	if a != 1 || b != 1 || time.Since(start) > time.Second {
		t.Fatalf("Pollers saw %d and %d sockets after %v", a, b, time.Since(start))
	}
}

// A connection lost while the socket lingers still gets its final event.
func TestFinalEventForPeerLostWhileLingering(t *testing.T) {
	for _, side := range []string{"bind", "connect"} {
		t.Run(side, func(t *testing.T) {
			ep := freeEndpoint(t)
			events := make(chan zmq4.SocketEvent, 100)
			push := zmq4.NewPUSH(zmq4.WithMonitor(events), zmq4.WithLinger(time.Second), zmq4.WithSndHWM(100))
			pull := zmq4.NewPULL(zmq4.WithRcvHWM(1), zmq4.WithReconnect(0, 0))
			if side == "bind" {
				bindAt(t, push, ep)
				connectTo(t, pull, ep)
			} else {
				bindAt(t, pull, ep)
				connectTo(t, push, ep)
			}
			for range 20 {
				if err := push.Send(psCtx(t), zmq4.Message{make([]byte, 1<<20)}); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan struct{})
			go func() { push.Close(); close(done) }()
			time.Sleep(200 * time.Millisecond)
			pull.Close()
			<-done
			final := 0
			for ev := range events {
				if ev.Type == zmq4.EventDisconnected || ev.Type == zmq4.EventClosed {
					final++
				}
			}
			if final != 1 {
				t.Fatalf("%d final events, want 1", final)
			}
		})
	}
}

func TestFinalEventForSubscriberLostWhileLingering(t *testing.T) {
	for name, newPub := range map[string]func(...zmq4.Option) msgSocket{
		"PUB":  func(o ...zmq4.Option) msgSocket { return zmq4.NewPUB(o...) },
		"XPUB": func(o ...zmq4.Option) msgSocket { return zmq4.NewXPUB(o...) },
	} {
		for _, side := range []string{"bind", "connect"} {
			t.Run(name+"/"+side, func(t *testing.T) {
				ep := freeEndpoint(t)
				events := make(chan zmq4.SocketEvent, 100)
				pub := newPub(zmq4.WithMonitor(events), zmq4.WithLinger(time.Second), zmq4.WithSndHWM(100))
				sub := zmq4.NewSUB(zmq4.WithRcvHWM(1), zmq4.WithReconnect(0, 0))
				if err := sub.Subscribe(""); err != nil {
					t.Fatal(err)
				}
				if side == "bind" {
					bindAt(t, pub, ep)
					connectTo(t, sub, ep)
				} else {
					bindAt(t, sub, ep)
					connectTo(t, pub, ep)
				}
				time.Sleep(100 * time.Millisecond)
				for range 20 {
					if err := pub.Send(psCtx(t), zmq4.Message{make([]byte, 1<<20)}); err != nil {
						t.Fatal(err)
					}
				}
				done := make(chan struct{})
				go func() { pub.Close(); close(done) }()
				time.Sleep(200 * time.Millisecond)
				sub.Close()
				<-done
				final := 0
				for ev := range events {
					if ev.Type == zmq4.EventDisconnected || ev.Type == zmq4.EventClosed {
						final++
					}
				}
				if final != 1 {
					t.Fatalf("%d final events, want 1", final)
				}
			})
		}
	}
}
