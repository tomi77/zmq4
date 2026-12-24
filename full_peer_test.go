package zmq4_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

type receiver interface {
	Bind(context.Context, string) error
	Recv(context.Context) (zmq4.Message, error)
	Close() error
}

func pullPeer() receiver   { return zmq4.NewPULL(zmq4.WithRcvHWM(1)) }
func dealerPeer() receiver { return zmq4.NewDEALER(zmq4.WithRcvHWM(1)) }

// connectPeers binds two sockets that hold next to nothing and connects a
// sender to each.
func connectPeers(t *testing.T, transport string, open func() receiver, connect func(context.Context, string) error) []receiver {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	peers := make([]receiver, 2)
	for i := range peers {
		peers[i] = open()
		t.Cleanup(func() { peers[i].Close() })
		ep := freeEndpoint(t)
		if transport == "inproc" {
			ep = fmt.Sprintf("inproc://%s-%d", t.Name(), i)
		}
		if err := peers[i].Bind(ctx, ep); err != nil {
			t.Fatal(err)
		}
		if err := connect(ctx, ep); err != nil {
			t.Fatal(err)
		}
	}
	return peers
}

// drain receives until the sender has finished and nothing more arrives, and
// returns how much that was. A pause of the sender does not end it.
func drain(p receiver, sent <-chan struct{}) int {
	for n := 0; ; {
		finished := false
		select {
		case <-sent:
			finished = true
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := p.Recv(ctx)
		cancel()
		switch {
		case err == nil:
			n++
		case finished:
			return n
		}
	}
}

// sentAll is for drain where nothing tells it that the sender has finished: it
// stops at the first quiet 200 ms.
var sentAll = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// bulky fills the buffers of a transport after a few messages.
var bulky = zmq4.NewMsg(make([]byte, 64<<10))

// A peer that does not read must not hold up the ones that do.
func TestSendSkipsFullPeer(t *testing.T) {
	type sender interface {
		Connect(context.Context, string) error
		Send(context.Context, zmq4.Message) error
		Close() error
	}
	sockets := map[string]struct {
		open func(...zmq4.Option) sender
		peer func() receiver
	}{
		"PUSH":   {func(o ...zmq4.Option) sender { return zmq4.NewPUSH(o...) }, pullPeer},
		"DEALER": {func(o ...zmq4.Option) sender { return zmq4.NewDEALER(o...) }, dealerPeer},
	}
	policies := map[string]zmq4.OverflowPolicy{"Block": zmq4.Block, "Drop": zmq4.Drop}
	for name, kind := range sockets {
		for policyName, policy := range policies {
			for _, transport := range []string{"tcp", "inproc"} {
				t.Run(name+"/"+policyName+"/"+transport, func(t *testing.T) {
					s := kind.open(zmq4.WithSndHWM(2), zmq4.WithSndHWMPolicy(policy))
					defer s.Close()
					peers := connectPeers(t, transport, kind.peer, s.Connect)
					const total = 300
					got := make(chan int)
					sent := make(chan struct{})
					finish := sync.OnceFunc(func() { close(sent) })
					defer finish()
					go func() { got <- drain(peers[1], sent) }()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					for i := range total {
						if err := s.Send(ctx, bulky); err != nil {
							t.Fatalf("Send %d: %v", i, err)
						}
						// Leave the reading peer time, so that only the other fills.
						time.Sleep(200 * time.Microsecond)
					}
					finish()
					// The stalled peer takes what its buffers hold.
					if n := <-got; n < total*2/3 {
						t.Fatalf("the reading peer got %d of %d", n, total)
					}
				})
			}
		}
	}
}

// With every peer full, a blocked Send goes on as soon as any one of them makes
// room, and POLLOUT agrees.
func TestSendResumesWhenAnyPeerHasRoom(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		for reader := range 2 {
			t.Run(fmt.Sprint(transport, "/", reader), func(t *testing.T) {
				push := zmq4.NewPUSH(zmq4.WithSndHWM(2))
				defer push.Close()
				peers := connectPeers(t, transport, pullPeer, push.Connect)
				for {
					ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
					err := push.Send(ctx, bulky)
					cancel()
					if err != nil {
						break
					}
				}

				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				sent := make(chan error, 1)
				go func() { sent <- push.Send(ctx, bulky) }()
				time.Sleep(50 * time.Millisecond)
				go drain(peers[reader], sentAll)
				if err := <-sent; err != nil {
					t.Fatalf("Send stayed blocked while a peer was reading: %v", err)
				}

				p := zmq4.NewPoller()
				if err := p.Add(push, zmq4.POLLOUT); err != nil {
					t.Fatal(err)
				}
				for range 100 {
					if ready, err := p.Poll(time.Second); err != nil || len(ready) == 0 {
						t.Fatalf("Poll = %v, %v", ready, err)
					}
					attempt, stop := context.WithTimeout(ctx, 500*time.Millisecond)
					err := push.Send(attempt, bulky)
					stop()
					if err != nil {
						t.Fatalf("Send after POLLOUT: %v", err)
					}
				}
			})
		}
	}
}

// fill sends until a Send has to wait.
func fill(t *testing.T, push *zmq4.PUSH) {
	t.Helper()
	for range 1000 {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		err := push.Send(ctx, bulky)
		cancel()
		if err != nil {
			return
		}
	}
	t.Fatal("Send never had to wait")
}

// blockedSend starts a Send and makes sure it is waiting.
func blockedSend(t *testing.T, push *zmq4.PUSH) <-chan error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	sent := make(chan error, 1)
	go func() { sent <- push.Send(ctx, bulky) }()
	select {
	case err := <-sent:
		t.Fatalf("Send did not wait: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	return sent
}

// A Send waiting on the only peer goes to one that connects meanwhile.
func TestBlockedSendUsesNewPeer(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		t.Run(transport, func(t *testing.T) {
			push := zmq4.NewPUSH(zmq4.WithSndHWM(2))
			defer push.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var peers [2]receiver
			var eps [2]string
			for i := range peers {
				peers[i] = pullPeer()
				defer peers[i].Close()
				eps[i] = freeEndpoint(t)
				if transport == "inproc" {
					eps[i] = fmt.Sprintf("inproc://%s-%d", t.Name(), i)
				}
				if err := peers[i].Bind(ctx, eps[i]); err != nil {
					t.Fatal(err)
				}
			}
			if err := push.Connect(ctx, eps[0]); err != nil {
				t.Fatal(err)
			}
			fill(t, push)
			sent := blockedSend(t, push)
			if err := push.Connect(ctx, eps[1]); err != nil {
				t.Fatal(err)
			}
			if err := <-sent; err != nil {
				t.Fatalf("Send stayed blocked after a peer connected: %v", err)
			}
		})
	}
}

// Losing one of two full peers leaves a blocked Send waiting on the other.
func TestBlockedSendSurvivesPeerLoss(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		for gone := range 2 {
			t.Run(fmt.Sprint(transport, "/", gone), func(t *testing.T) {
				push := zmq4.NewPUSH(zmq4.WithSndHWM(2), zmq4.WithReconnect(0, 0))
				defer push.Close()
				peers := connectPeers(t, transport, pullPeer, push.Connect)
				fill(t, push)
				sent := blockedSend(t, push)
				peers[gone].Close()
				time.Sleep(100 * time.Millisecond)
				go drain(peers[1-gone], sentAll)
				if err := <-sent; err != nil {
					t.Fatalf("Send stayed blocked: %v", err)
				}
			})
		}
	}
}
