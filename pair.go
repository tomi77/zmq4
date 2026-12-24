package zmq4

import (
	"context"
	"sync"

	"github.com/tomi77/zmq4/internal/conn"
)

// PAIR is an exclusive-pair socket. It pairs only with another PAIR peer.
// Exactly one peer is allowed at a time. A second one that connects to a bound
// PAIR is closed without being told why, so its Connect may still return nil.
// After the peer disconnects, PAIR accepts a new connection.
type PAIR struct {
	base socketBase
	mu   sync.Mutex // serialises the check-and-add sequence in exclusivePeer
}

func NewPAIR(opts ...Option) *PAIR {
	s := &PAIR{base: newSocketBase(newSocketConfig(opts))}
	s.base.retain = true
	s.base.postHandshake = s.exclusivePeer
	return s
}

// occupied reports whether the one place for a peer is taken by a live one.
func (s *PAIR) occupied() bool {
	if s.base.pipes.len() == 0 {
		return false
	}
	p := s.base.pipes.singlePipe()
	return p == nil || !p.inChClosed.Load()
}

// exclusivePeer is the postHandshake hook. mu serialises the len-check and
// add so that two simultaneous inbound connections cannot both pass the guard.
func (s *PAIR) exclusivePeer(c *conn.Conn, ep *endpoint) (link, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.base.pipes.len() > 0 {
		dead := s.base.pipes.singlePipe()
		// If the sole existing pipe is already dead (inCh closed by the peer's
		// writeLoop), proactively evict it so a reconnecting peer can take over
		// without waiting for the readLoop's deferred ps.remove to be scheduled.
		if dead != nil && dead.inChClosed.Load() {
			s.base.pipes.evict(dead)
		} else {
			return link{}, ErrPairAlreadyConnected
		}
	}
	identity := peerIdentity(c.PeerMetadata())
	p := newPipe(c, identity, s.base.cfg.sndHWM, s.base.cfg.rcvHWM, s.base.cfg.sndOverflow)
	s.base.adopt(p)
	s.base.attach(p, c, ep)
	linkOrStorePipe(c, p)
	s.base.pipes.add(p)
	p.start(s.base.pipes, s.base.closeCh)
	return p.link(), nil
}

func (s *PAIR) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "PAIR")
}

// Connect fails with ErrPairAlreadyConnected, without dialling, if there is a
// peer already. The check cannot see a connection still being made.
func (s *PAIR) Connect(ctx context.Context, endpoint string) error {
	if !s.base.closed() && (s.occupied() || s.base.dialling.Load()) {
		return ErrPairAlreadyConnected
	}
	return s.base.connect(ctx, endpoint, "PAIR")
}

// Send queues msg for the peer, waiting until there is one and it has room, or
// ctx is done. A connection that is being re-established still takes messages,
// see [WithReconnect], unless the socket has [WithImmediate]. A nil error does
// not mean that the peer got msg.
// Returns ErrClosed after Close.
func (s *PAIR) Send(ctx context.Context, msg Message) error {
	_, err := s.base.sendToAny(ctx, pipeMsg{body: msg}, nil)
	return err
}

// Recv waits for a message from the peer.
// Returns ErrClosed after Close.
func (s *PAIR) Recv(ctx context.Context) (Message, error) {
	msg, _, err := s.base.recvAny(ctx)
	return msg, err
}

func (s *PAIR) Close() error {
	s.base.close()
	return nil
}
