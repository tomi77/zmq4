package zmq4_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
	"github.com/tomi77/zmq4/zap"
)

// halfOpenProxy forwards to a server. cut drops the client's side of every
// connection and leaves the server's side open, as a NAT timeout does, until
// release closes it.
type halfOpenProxy struct {
	endpoint string

	mu      sync.Mutex
	refuse  bool
	clients []net.Conn
	servers []net.Conn
}

func newHalfOpenProxy(t *testing.T, serverEndpoint string) *halfOpenProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &halfOpenProxy{endpoint: "tcp://" + ln.Addr().String()}
	t.Cleanup(func() {
		ln.Close()
		p.cut()
		p.release()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.forward(c, serverEndpoint[len("tcp://"):])
		}
	}()
	return p
}

func (p *halfOpenProxy) forward(c net.Conn, addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refuse {
		c.Close()
		return
	}
	s, err := net.Dial("tcp", addr)
	if err != nil {
		c.Close()
		return
	}
	p.clients = append(p.clients, c)
	p.servers = append(p.servers, s)
	go func() { // what the client closes, the server does not hear about
		buf := make([]byte, 4096)
		for {
			n, err := c.Read(buf)
			if n > 0 {
				s.Write(buf[:n]) //nolint:errcheck
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := s.Read(buf)
			if n > 0 {
				c.Write(buf[:n]) //nolint:errcheck
			}
			if err != nil {
				c.Close()
				return
			}
		}
	}()
}

func (p *halfOpenProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refuse = true
	for _, c := range p.clients {
		c.Close()
	}
	p.clients = nil
}

// restore lets new connections through; the old ones stay as they are.
func (p *halfOpenProxy) restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refuse = false
}

// release closes the server's side of the connections made before now.
func (p *halfOpenProxy) release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.servers {
		s.Close()
	}
	p.servers = nil
}

func (p *halfOpenProxy) releaseFirst() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.servers[0].Close()
}

var quickReconnect = zmq4.WithReconnect(10*time.Millisecond, 50*time.Millisecond)

func sendNumbered(t *testing.T, s msgSocket, n int) {
	t.Helper()
	for i := range n {
		if err := s.Send(psCtx(t), zmq4.NewStringMsg(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
}

// recvNumbered wants 0 to n-1, once each and in order.
func recvNumbered(t *testing.T, s duplex, n int) {
	t.Helper()
	for i := range n {
		m, err := s.Recv(psCtx(t))
		if err != nil {
			t.Fatalf("message %d of %d: %v", i, n, err)
		}
		if got := string(m[len(m)-1]); got != fmt.Sprint(i) {
			t.Fatalf("message %d is %q", i, got)
		}
	}
}

func greet(t *testing.T, client, server duplex) {
	t.Helper()
	if err := client.Send(psCtx(t), zmq4.NewStringMsg("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Recv(psCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// The server still holds the old connection, so it turns the new one away.
// What waits to be sent must survive that, however often it happens.
func TestRejectedReconnectKeepsQueue(t *testing.T) {
	allow := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		return zap.Reply{StatusCode: "200"}, nil
	}))
	t.Cleanup(func() { allow.Close() })
	for name, m := range mechanisms(t) {
		for typ, pair := range map[string]struct {
			server func(...zmq4.Option) duplex
			client func(...zmq4.Option) duplex
		}{
			"ROUTER": {
				func(o ...zmq4.Option) duplex { return zmq4.NewROUTER(o...) },
				func(o ...zmq4.Option) duplex {
					return zmq4.NewDEALER(append(o, zmq4.WithIdentity([]byte("x")))...)
				},
			},
			"PAIR": {
				func(o ...zmq4.Option) duplex { return zmq4.NewPAIR(o...) },
				func(o ...zmq4.Option) duplex { return zmq4.NewPAIR(o...) },
			},
		} {
			t.Run(name+"/"+typ, func(t *testing.T) {
				ep := freeEndpoint(t)
				server := pair.server(m.server, zmq4.WithZAPDomain(allow, ""))
				bindAt(t, server, ep)
				t.Cleanup(func() { server.Close() })
				proxy := newHalfOpenProxy(t, ep)
				client := pair.client(m.client, quickReconnect)
				connectTo(t, client, proxy.endpoint)
				greet(t, client, server)

				proxy.cut()
				time.Sleep(50 * time.Millisecond)
				sendNumbered(t, client, 20)
				proxy.restore()
				time.Sleep(400 * time.Millisecond) // several turns-away
				proxy.releaseFirst()
				recvNumbered(t, server, 20)
			})
		}
	}
}

// Closing with linger must not hand the queue to a connection that is about to
// be turned away either.
func TestLingerOutlastsRejectedReconnect(t *testing.T) {
	ep := freeEndpoint(t)
	server := zmq4.NewROUTER()
	bindAt(t, server, ep)
	t.Cleanup(func() { server.Close() })
	proxy := newHalfOpenProxy(t, ep)
	client := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")), zmq4.WithLinger(3*time.Second), quickReconnect)
	connectTo(t, client, proxy.endpoint)
	greet(t, client, server)

	proxy.cut()
	time.Sleep(50 * time.Millisecond)
	sendNumbered(t, client, 20)
	proxy.restore()
	closed := make(chan struct{})
	go func() {
		client.Close()
		close(closed)
	}()
	time.Sleep(300 * time.Millisecond)
	proxy.releaseFirst()
	recvNumbered(t, server, 20)
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return once the queue was delivered")
	}
}

// Never admitted: Close gives up when the linger period is over.
func TestLingerEndsIfReconnectIsNeverAccepted(t *testing.T) {
	ep := freeEndpoint(t)
	server := zmq4.NewROUTER()
	bindAt(t, server, ep)
	t.Cleanup(func() { server.Close() })
	proxy := newHalfOpenProxy(t, ep)
	client := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")), zmq4.WithLinger(300*time.Millisecond), quickReconnect)
	connectTo(t, client, proxy.endpoint)
	greet(t, client, server)
	proxy.cut()
	time.Sleep(50 * time.Millisecond)
	sendNumbered(t, client, 5)
	proxy.restore()
	closesQuickly(t, client)
}

// A peer that never answers PING still gets the queue, after a while.
func TestReconnectToPeerThatIgnoresPing(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	received := make(chan []byte, 1)
	go func() {
		for i := 0; ; i++ {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, err = conn.ServerHandshake(ctx, raw,
				null.New(wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("ROUTER")}}))
			cancel()
			if err != nil || i == 0 {
				raw.Close() // lose the first connection
				continue
			}
			// Read the bytes, not the frames: ReadFrame would answer the PING.
			go func() {
				var all []byte
				buf := make([]byte, 4096)
				for {
					n, err := raw.Read(buf)
					all = append(all, buf[:n]...)
					if bytes.Contains(all, []byte("queued")) {
						received <- all
						return
					}
					if err != nil {
						return
					}
				}
			}()
		}
	}()

	client := zmq4.NewDEALER(quickReconnect, zmq4.WithHandshakeTimeout(300*time.Millisecond))
	connectTo(t, client, "tcp://"+ln.Addr().String())
	time.Sleep(200 * time.Millisecond)
	if err := client.Send(psCtx(t), zmq4.NewStringMsg("queued")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-received:
		if !bytes.Contains(got, []byte("PING")) {
			t.Fatalf("no PING before the queue: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the queue was never sent")
	}
}
