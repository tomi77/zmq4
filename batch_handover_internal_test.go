package zmq4

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomi77/zmq4/curve"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security"
	seccurve "github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

// cutConn closes the connection once it has written budget bytes.
type cutConn struct {
	net.Conn
	armed  atomic.Bool
	budget int // used by the one writer, after armed is set
}

func (c *cutConn) Write(p []byte) (int, error) {
	if !c.armed.Load() || len(p) <= c.budget {
		if c.armed.Load() {
			c.budget -= len(p)
		}
		return c.Conn.Write(p)
	}
	n, _ := c.Conn.Write(p[:c.budget])
	c.budget = 0
	c.Conn.Close()
	return n, errors.New("cut")
}

type mechanisms func(t *testing.T) (security.ClientMechanism, security.Mechanism)

func nullMechanisms(*testing.T) (security.ClientMechanism, security.Mechanism) {
	meta := func(kind string) wire.Metadata {
		return wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte(kind)}}
	}
	return null.New(meta("PUSH")), null.New(meta("PULL"))
}

func curveMechanisms(t *testing.T) (security.ClientMechanism, security.Mechanism) {
	serverPub, serverSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	clientPub, clientSec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	client, err := seccurve.NewClient(seccurve.ClientOptions{ServerKey: serverPub, OurPublicKey: clientPub, OurSecretKey: &clientSec})
	if err != nil {
		t.Fatal(err)
	}
	server, err := seccurve.NewServer(seccurve.ServerOptions{
		OurPublicKey: serverPub, OurSecretKey: &serverSec,
		Authorizer: func(seccurve.PublicKey, wire.Metadata) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

// cutLink handshakes a connection and returns the sending side, whose raw
// connection can be cut, and the numbers of the messages the other side reads.
func cutLink(t *testing.T, mk mechanisms) (*conn.Conn, *cutConn, <-chan []int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	a, b := net.Pipe()
	raw := &cutConn{Conn: a}
	clientMech, serverMech := mk(t)
	server := make(chan *conn.Conn, 1)
	go func() {
		s, err := conn.ServerHandshake(ctx, b, serverMech)
		if err != nil {
			t.Error(err)
		}
		server <- s
	}()
	c, err := conn.ClientHandshake(ctx, raw, clientMech)
	if err != nil {
		t.Fatal(err)
	}
	s := <-server
	got := make(chan []int, 1)
	go func() {
		var seen []int
		for {
			f, err := s.ReadFrame()
			if err != nil {
				got <- seen
				return
			}
			n, _ := strconv.Atoi(string(f.Body))
			seen = append(seen, n)
		}
	}()
	t.Cleanup(func() { c.Close(); s.Close() })
	return c, raw, got
}

const handedOverMessages = 300

func numbered(i int) Message { return NewMsg([]byte(fmt.Sprintf("%08d", i))) }

// checkHandover: the second connection gets everything from the first message
// of which the cut one wrote nothing, once and in order.
func checkHandover(t *testing.T, budget int, first, second []int) {
	t.Helper()
	for i, n := range first {
		if n != i {
			t.Fatalf("budget %d: first connection got %d at %d", budget, n, i)
		}
	}
	if len(second) == 0 {
		t.Fatalf("budget %d: nothing was handed over", budget)
	}
	// One message can have been cut in the middle; it is lost.
	if from := second[0]; from != len(first) && from != len(first)+1 {
		t.Fatalf("budget %d: second connection starts at %d after %d messages", budget, from, len(first))
	}
	for i, n := range second {
		if n != second[0]+i {
			t.Fatalf("budget %d: second connection got %d after %d", budget, n, second[i-1])
		}
	}
	if last := second[len(second)-1]; last != handedOverMessages-1 {
		t.Fatalf("budget %d: second connection ends at %d", budget, last)
	}
}

var cutBudgets = []int{0, 1, 9, 10, 11, 100, 700, 1500, 2000}

// A batch cut anywhere goes on over the next connection of the endpoint.
func TestCutBatchMovesToTheNextConnection(t *testing.T) {
	for name, mk := range map[string]mechanisms{"NULL": nullMechanisms, "CURVE": curveMechanisms} {
		t.Run(name, func(t *testing.T) {
			for _, budget := range cutBudgets {
				ps := newPipeSet()
				ep := &endpoint{socketType: "PUSH"}
				start := func(c *conn.Conn) *pipe {
					p := newPipe(c, []byte("id"), 1000, 1, Block)
					p.ep, p.retain = ep, true
					ps.add(p)
					p.markNonInproc()
					return p
				}

				c1, raw, got1 := cutLink(t, mk)
				p1 := start(c1)
				for i := range handedOverMessages {
					p1.outCh <- pipeMsg{body: numbered(i)}
				}
				raw.budget = budget
				raw.armed.Store(true)
				p1.wg.Add(1)
				p1.writeLoop(ps, nil) // returns when the write fails
				ps.remove(p1)

				c2, _, got2 := cutLink(t, mk)
				p2 := start(c2)
				closeCh := make(chan struct{})
				close(closeCh)
				for p2.held.len() > 0 || len(p2.outCh) > 0 {
					p2.writerDone = make(chan struct{})
					p2.wg.Add(1)
					p2.writeLoop(ps, closeCh)
				}
				c2.Close()
				checkHandover(t, budget, <-got1, <-got2)
			}
		})
	}
}

// The same for the queue of a publisher that reconnects.
func TestCutPublisherBatchMovesToTheNextConnection(t *testing.T) {
	for _, budget := range cutBudgets {
		c1, raw, got1 := cutLink(t, nullMechanisms)
		p1 := newPubPipe(c1, nil, 1000)
		p1.retain = true
		for i := range handedOverMessages {
			p1.outCh <- numbered(i)
		}
		raw.budget = budget
		raw.armed.Store(true)
		p1.wg.Add(1)
		p1.writer(nil, nil)

		c2, _, got2 := cutLink(t, nullMechanisms)
		p2 := newPubPipe(c2, nil, 1000)
		p2.retain = true
		p2.outCh, p2.held = p1.outCh, p1.held
		closeCh := make(chan struct{})
		close(closeCh)
		for p2.held.len() > 0 || len(p2.outCh) > 0 {
			p2.writerDone = make(chan struct{})
			p2.wg.Add(1)
			p2.writer(closeCh, nil)
		}
		c2.Close()
		checkHandover(t, budget, <-got1, <-got2)
	}
}
