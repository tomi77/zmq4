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

func (s *XSUB) onNewConn(c *conn.Conn) error {
	return s.base.addSubscriber(c, s.state)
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
func (s *XSUB) Unsubscribe(topic string) error {
	return s.base.changeSubscription(s.state, opCancel, topic, s.state.remove)
}

// Send forwards a raw subscription frame upstream to all connected peers.
// msg[0][0] must be 0x01 (subscribe) or 0x00 (unsubscribe). Used for proxy
// forwarding of frames received from XPUB.Recv.
//
// Send waits while a peer's queue is full. If ctx ends first it returns
// ctx.Err(); peers that had room have the frame queued nonetheless.
func (s *XSUB) Send(ctx context.Context, msg Message) error {
	select {
	case <-s.base.closeCh:
		return ErrClosed
	default:
	}
	if len(msg) == 0 {
		return nil
	}
	body := append([]byte(nil), msg[0]...) // copy caller's frame
	pm := pipeMsg{body: Message{body}}
	var err error
	for _, p := range s.base.pipes.all() {
		switch p.send(pm, s.base.closeCh, ctx.Done()) {
		case sendRefused:
			return ErrClosed
		case sendCancelled:
			err = ctx.Err()
		}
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
