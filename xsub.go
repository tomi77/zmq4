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

// Send forwards a raw subscription frame upstream to all connected peers.
// msg[0][0] must be 0x01 (subscribe) or 0x00 (unsubscribe). Used for proxy
// forwarding of frames received from XPUB.Recv.
//
// Subscriptions sent this way are counted like those of Subscribe, and are
// sent again after a reconnect. A cancel is forwarded only once it has matched
// every subscribe to its topic, and never without a subscribe.
//
// Send waits while a peer's queue is full, whatever [WithSndHWMPolicy] says, and
// while another change to the subscriptions does. If ctx ends first it returns
// ctx.Err(); peers that had room have the frame queued nonetheless. The change
// is not counted then, so send it again: a cancel of a subscribe that failed this
// way is not forwarded.
func (s *XSUB) Send(ctx context.Context, msg Message) error {
	select {
	case <-s.base.closeCh:
		return ErrClosed
	default:
	}
	if len(msg) == 0 {
		return nil
	}
	switch s.state.acquire(s.base.closeCh, ctx.Done()) {
	case sendRefused:
		return ErrClosed
	case sendCancelled:
		return ctx.Err()
	}
	defer s.state.release()

	body := append([]byte(nil), msg[0]...) // copy caller's frame
	// Record a subscription and pick the pipes in one step, so that each pipe
	// gets it either here or in its replay.
	var undo func([]byte) bool
	forward := true
	s.state.mu.Lock()
	if len(body) > 0 {
		switch body[0] {
		case opSubscribe:
			s.state.add(body[1:])
			undo = s.state.remove
		case opCancel:
			forward = s.state.remove(body[1:])
			undo = s.state.add // only used if forwarded
		}
	}
	var pipes []*pipe
	if forward {
		pipes = s.base.pipes.all()
	}
	s.state.mu.Unlock()

	pm := pipeMsg{body: Message{body}}
	var err error
	for _, p := range pipes {
		switch p.send(pm, s.base.closeCh, ctx.Done()) {
		case sendRefused:
			return ErrClosed
		case sendCancelled:
			err = ctx.Err()
		}
	}
	// Take the record back, so that a retry is forwarded again.
	if err != nil && undo != nil {
		s.state.mu.Lock()
		undo(body[1:])
		s.state.mu.Unlock()
	}
	return err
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
