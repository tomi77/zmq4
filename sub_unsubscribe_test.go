package zmq4_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
)

// subWithPeer returns a SUB subscribed to topics, a publisher connected to it
// and a Poller that watches it.
func subWithPeer(t *testing.T, topics ...string) (*zmq4.SUB, *conn.Conn, *zmq4.Poller) {
	t.Helper()
	ep := freeEndpoint(t)
	sub := zmq4.NewSUB()
	for _, topic := range topics {
		if err := sub.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
	}
	bindAt(t, sub, ep)
	p := zmq4.NewPoller()
	if err := p.Add(sub, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}
	return sub, dialAsPUB(t, ep), p
}

func wantPoll(t *testing.T, p *zmq4.Poller, timeout time.Duration, want int) {
	t.Helper()
	if ready, err := p.Poll(timeout); err != nil || len(ready) != want {
		t.Fatalf("Poll = %v, %v; want %d ready", ready, err, want)
	}
}

// What was queued for a topic is not delivered once it is unsubscribed.
func TestRecvAfterUnsubscribeSkipsQueued(t *testing.T) {
	for _, gone := range []bool{false, true} {
		t.Run(fmt.Sprint("gone=", gone), func(t *testing.T) {
			sub, c, _ := subWithPeer(t, "a", "b")
			for _, m := range []string{"a1", "a2", "b1", "a3"} {
				write(t, c, m)
			}
			if gone {
				c.Close()
			}
			time.Sleep(100 * time.Millisecond)
			if err := sub.Unsubscribe("a"); err != nil {
				t.Fatal(err)
			}
			if got := recvString(t, sub.Recv); got != "b1" {
				t.Fatalf("Recv = %q, want b1", got)
			}
			if msg, err := sub.Recv(notifyCtx(t, 100*time.Millisecond)); err != context.DeadlineExceeded {
				t.Fatalf("Recv = %q, %v; want nothing", msg, err)
			}
		})
	}
}

func TestPollAfterUnsubscribe(t *testing.T) {
	for _, gone := range []bool{false, true} {
		t.Run(fmt.Sprint("gone=", gone), func(t *testing.T) {
			sub, c, p := subWithPeer(t, "a")
			write(t, c, "a1")
			write(t, c, "a2")
			if gone {
				c.Close()
			}
			time.Sleep(100 * time.Millisecond)
			wantPoll(t, p, 0, 1)
			if err := sub.Unsubscribe("a"); err != nil {
				t.Fatal(err)
			}
			wantPoll(t, p, 0, 0)
			wantPoll(t, p, 50*time.Millisecond, 0)
		})
	}
}

// A Poll that is waiting wakes up for a match behind messages of a dropped topic.
func TestPollWakesForMatchAfterUnsubscribe(t *testing.T) {
	sub, c, p := subWithPeer(t, "a", "b")
	write(t, c, "a1")
	time.Sleep(50 * time.Millisecond)
	if err := sub.Unsubscribe("a"); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(50*time.Millisecond, func() { c.WriteMsg(nil, zmq4.NewStringMsg("b1")) })
	wantPoll(t, p, 2*time.Second, 1)
	wantPoll(t, p, 0, 1) // still there
	if got := recvString(t, sub.Recv); got != "b1" {
		t.Fatalf("Recv = %q, want b1", got)
	}
	wantPoll(t, p, 0, 0)
}

// Polling before each Recv does not favour one publisher.
func TestPollThenRecvIsFair(t *testing.T) {
	ep := freeEndpoint(t)
	sub := zmq4.NewSUB()
	if err := sub.Subscribe(""); err != nil {
		t.Fatal(err)
	}
	bindAt(t, sub, ep)
	for _, name := range []string{"x", "y", "z"} {
		c := dialAsPUB(t, ep)
		for range 100 {
			write(t, c, name)
		}
	}
	time.Sleep(100 * time.Millisecond)
	p := zmq4.NewPoller()
	if err := p.Add(sub, zmq4.POLLIN); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for range 60 {
		wantPoll(t, p, time.Second, 1)
		seen[recvString(t, sub.Recv)]++
	}
	if len(seen) != 3 {
		t.Fatalf("received %v", seen)
	}
}

// Polling in one goroutine neither loses nor reorders what another receives.
func TestPollDuringRecvKeepsOrder(t *testing.T) {
	sub, c, p := subWithPeer(t, "")
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				p.Poll(time.Millisecond)
			}
		}
	}()
	defer func() { close(stop); <-stopped }()
	const n = 5000
	go func() {
		for i := range n {
			c.WriteMsg(nil, zmq4.NewStringMsg(strconv.Itoa(i)))
		}
	}()
	for i := range n {
		if got := recvString(t, sub.Recv); got != strconv.Itoa(i) {
			t.Fatalf("received %q, want %d", got, i)
		}
	}
}
