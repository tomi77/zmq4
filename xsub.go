package zmq4

import (
	"context"

	"github.com/tomi77/zmq4/internal/conn"
)

// XSUB is an extended subscribe socket. It behaves like SUB for receiving
// and allows the application to send raw subscription frames via Send
// (for proxy use cases). Subscribe and Unsubscribe are convenience wrappers.
type XSUB struct {
	base  socketBase
	state *subState
}

// NewXSUB creates a new XSUB socket.
func NewXSUB(opts ...Option) *XSUB {
	s := &XSUB{
		base:  newSocketBase(newSocketConfig(opts)),
		state: newSubState(),
	}
	s.base.postHandshake = s.onNewConn
	return s
}

func (s *XSUB) onNewConn(c *conn.Conn, ep *endpoint) (link, error) {
	return s.base.addSubscriber(c, s.state, ep, nil)
}

func (s *XSUB) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "XSUB")
}

func (s *XSUB) Connect(ctx context.Context, endpoint string) error {
	return s.base.connect(ctx, endpoint, "XSUB")
}

// Subscribe adds topic and queues a subscribe frame for upstream (ref-counted).
func (s *XSUB) Subscribe(topic string) error {
	return s.base.changeSubscription(s.state, opSubscribe, topic, s.state.add)
}

// Unsubscribe decrements ref count and queues an unsubscribe frame when zero.
// Does nothing if topic is not subscribed.
func (s *XSUB) Unsubscribe(topic string) error {
	return s.base.changeSubscription(s.state, opCancel, topic, s.state.remove)
}

// Send forwards msg upstream to all connected peers. A message whose first
// frame starts with 0x01 is a subscription and one with 0x00 a cancel, as
// XPUB.Recv returns them to a proxy; either has to be that single frame, or
// Send returns [ErrSubscriptionFrames] and sends nothing. Any other message is
// passed on with all its frames and counts as neither.
//
// Subscriptions sent this way are counted like those of Subscribe, and are
// sent again after a reconnect. A cancel is forwarded only once it has matched
// every subscribe to its topic, and never without a subscribe.
//
// The message is queued for every peer or for none. While one peer's queue is
// full, Send waits, whatever [WithSndHWMPolicy] says, and so it does while
// another change to the subscriptions is waiting. If ctx ends first, Send
// returns ctx.Err() and nothing has changed.
func (s *XSUB) Send(ctx context.Context, msg Message) error {
	select {
	case <-s.base.closeCh:
		return ErrClosed
	default:
	}
	if len(msg) == 0 {
		return nil
	}
	if len(msg) > 1 && len(msg[0]) > 0 && (msg[0][0] == opSubscribe || msg[0][0] == opCancel) {
		return ErrSubscriptionFrames
	}
	switch s.state.acquire(s.base.closeCh, ctx.Done()) {
	case sendRefused:
		return ErrClosed
	case sendCancelled:
		return ctx.Err()
	}
	defer s.state.release()

	frames := msg.Clone() // the caller may reuse its buffers
	body := frames[0]
	var op byte = 0xFF // neither: forwarded and not recorded
	if len(body) > 0 {
		op = body[0]
	}

	// A cancel that leaves the topic subscribed, or that matches nothing, is not
	// forwarded.
	if op == opCancel {
		s.state.mu.Lock()
		if s.state.subs[string(body[1:])] != 1 {
			s.state.remove(body[1:])
			s.state.mu.Unlock()
			return nil
		}
		s.state.mu.Unlock()
	}

	// Record the change and pick the pipes in one step, so that each pipe gets
	// it either here or in its replay, and only when all of them have room. Only
	// holders of sending queue on them, so the room stays.
	signal := &s.base.pipes.room
	signal.waiting.Add(1)
	defer signal.waiting.Add(-1)
	var pipes []*pipe
	for {
		room := signal.wait()
		s.state.mu.Lock()
		pipes = s.base.pipes.all()
		full := fullPipe(pipes)
		if full == nil {
			switch op {
			case opSubscribe:
				s.state.add(body[1:])
			case opCancel:
				s.state.remove(body[1:])
			}
			s.state.mu.Unlock()
			break
		}
		s.state.mu.Unlock()
		select {
		case <-room:
		case <-full.done:
		case <-full.broken:
		case <-s.base.closeCh:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	pm := pipeMsg{body: frames}
	for _, p := range pipes {
		if p.trySend(pm, s.base.closeCh) == sendRefused {
			return ErrClosed
		}
	}
	return nil
}

// fullPipe returns a pipe with a live connection and no room in its queue, or
// nil. A lost connection is passed over: the next one gets a replay.
func fullPipe(pipes []*pipe) *pipe {
	for _, p := range pipes {
		select {
		case <-p.done:
			continue
		case <-p.broken:
			continue
		default:
		}
		if len(p.outCh) == cap(p.outCh) {
			return p
		}
	}
	return nil
}

// Recv fair-queues data messages from all connected peers.
func (s *XSUB) Recv(ctx context.Context) (Message, error) {
	msg, _, err := s.base.recvAny(ctx)
	return msg, err
}

func (s *XSUB) Close() error {
	s.base.close()
	return nil
}
