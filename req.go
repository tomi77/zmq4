package zmq4

import (
	"context"
	"fmt"
	"io"
	"sync"
)

// REQ is a request socket. Pairs with REP and ROUTER.
// Send and Recv alternate strictly (idle→sent→idle). Only the reply or the loss
// of the peer ends a request: after Recv fails because its context is done,
// call Recv again, or Close the socket and open a new one to give up. Unlike
// libzmq, the loss of the peer ends it, with io.EOF.
// One Recv runs at a time; another waits for it.
// REQ prepends an empty delimiter frame on Send and strips it on Recv. A
// message without the delimiter is not a reply and is ignored.
type REQ struct {
	base       socketBase
	mu         sync.Mutex
	sent       bool  // true = "sent" state; must Recv before Send
	activePipe *pipe // pipe used by the last Send

	receiving chan struct{} // holds one token: only one Recv at a time
}

// NewREQ creates a new REQ socket with the given options. Messages that find
// the receive queue of a peer full are dropped: only one of them could be the
// reply.
func NewREQ(opts ...Option) *REQ {
	s := &REQ{base: newSocketBase(newSocketConfig(opts)), receiving: make(chan struct{}, 1)}
	s.base.pipes.dropInbound = true // Recv reads the active pipe directly
	s.base.cfg.sndOverflow = Block  // a dropped request would never be answered
	s.base.replyPipe = s.awaited
	// Only the first message can be a reply; more than the queue holds is junk.
	// A reply starts with the empty delimiter frame; anything else is ignored.
	s.base.inbound = func(p *pipe) {
		p.dropWhenFull = true
		p.accept = func(first []byte) bool { return len(first) == 0 }
	}
	s.base.inboxReady = make(chan struct{}, 1)
	return s
}

// awaited returns the pipe the pending reply will come from.
func (s *REQ) awaited() *pipe {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activePipe
}

func (s *REQ) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "REQ")
}

func (s *REQ) Connect(ctx context.Context, endpoint string) error {
	return s.base.connect(ctx, endpoint, "REQ")
}

// Send selects a pipe, prepends empty delimiter, sends msg.
// Returns ErrState if already in "sent" state.
func (s *REQ) Send(ctx context.Context, msg Message) error {
	if s.base.closed() {
		return ErrClosed
	}
	s.mu.Lock()
	if s.sent {
		s.mu.Unlock()
		return fmt.Errorf("%w: REQ must Recv before sending again", ErrState)
	}
	s.sent = true // claim the slot atomically before releasing the lock
	s.mu.Unlock()

	// Send the empty delimiter frame followed by the payload. reqDelimiter is
	// a package-level read-only slice so no allocation is needed here.
	// Anything already queued on the chosen pipe cannot answer this request
	// (e.g. a second reply to the previous one), so it is discarded.
	p, err := s.base.sendToAny(ctx, pipeMsg{prefix: reqDelimiter, body: atLeastOnePart(msg)}, discardQueued)
	if err != nil {
		s.mu.Lock()
		s.sent = false
		s.mu.Unlock()
		return err
	}
	s.mu.Lock()
	s.activePipe = p
	s.mu.Unlock()
	// The reply may be in already, before a Poller knew where to look.
	select {
	case s.base.inboxReady <- struct{}{}:
	default:
	}
	return nil
}

// Recv waits for a reply on the active pipe, strips the delimiter.
// Returns ErrState if not in "sent" state, or while Send is still waiting for a
// peer to take the request. If ctx is done first, the request
// stays pending and Recv may be called again.
func (s *REQ) Recv(ctx context.Context) (Message, error) {
	if s.base.closed() {
		return nil, ErrClosed
	}
	// A second Recv waits for the first one, and then looks at what is left.
	select {
	case s.receiving <- struct{}{}:
	default:
		select {
		case s.receiving <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.base.closeCh:
			return nil, ErrClosed
		}
	}
	defer func() { <-s.receiving }()
	s.mu.Lock()
	if !s.sent {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: REQ must Send before receiving", ErrState)
	}
	p := s.activePipe
	s.mu.Unlock()
	if p == nil {
		return nil, fmt.Errorf("%w: REQ is still sending", ErrState)
	}

	var raw Message
	select {
	case msg, ok := <-p.inCh:
		if !ok {
			if s.base.closed() {
				return nil, ErrClosed
			}
			s.base.pipes.discard(p) // the next request must not pick it
			s.mu.Lock()
			s.sent = false
			s.activePipe = nil
			s.mu.Unlock()
			return nil, io.EOF
		}
		raw = msg
	case <-ctx.Done():
		// Stay in "sent": going idle would let the late reply pass for the
		// answer to the next request.
		return nil, ctx.Err()
	case <-s.base.closeCh:
		// Socket is closed — don't bother resetting state.
		return nil, ErrClosed
	}

	s.mu.Lock()
	s.sent = false
	s.activePipe = nil
	s.mu.Unlock()

	return stripDelimiter(raw), nil
}

func (s *REQ) Close() error {
	s.base.close()
	return nil
}

// discardQueued empties p's receive queue without blocking.
func discardQueued(p *pipe) {
	for {
		select {
		case _, ok := <-p.inCh:
			if !ok {
				return
			}
		default:
			return
		}
	}
}

// stripDelimiter removes the delimiter frame from a reply. Empty frames after
// it belong to the reply.
// A message without it is returned unchanged; REQ pipes accept none.
func stripDelimiter(msg Message) Message {
	if len(msg) > 0 && len(msg[0]) == 0 {
		return msg[1:]
	}
	return msg
}
