package zmq4

import (
	"context"

	"github.com/tomi77/zmq4/internal/conn"
)

// XPUB is an extended publish socket. It behaves like PUB for sending and
// exposes subscription/unsubscription frames to the application via Recv.
type XPUB struct {
	base     socketBase
	pubPipes *pubPipeSet
	subCh    chan Message // subscription events from all peers
}

// NewXPUB creates a new XPUB socket.
func NewXPUB(opts ...Option) *XPUB {
	cfg := newSocketConfig(append([]Option{withSndOverflow(Drop)}, opts...))
	s := &XPUB{
		base:     newSocketBase(cfg),
		pubPipes: newPubPipeSet(),
		subCh:    make(chan Message, cfg.rcvHWM),
	}
	s.base.retain = true
	s.base.neverBlocks = true
	s.base.inbox = s.subCh
	s.base.inboxReady = make(chan struct{}, 1)
	s.base.postHandshake = func(c *conn.Conn, ep *endpoint) (link, error) {
		return s.base.addPublisherPeer(c, ep, s.pubPipes, s.subCh)
	}
	s.base.closeFn = func() { s.base.closePublisherPipes(s.pubPipes) }
	s.base.forget = s.pubPipes.forget
	return s
}

func (s *XPUB) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "XPUB")
}

func (s *XPUB) Connect(ctx context.Context, endpoint string) error {
	return s.base.connect(ctx, endpoint, "XPUB")
}

// Send broadcasts msg to all peers whose subscription matches msg[0].
// Drop semantics identical to PUB.Send.
func (s *XPUB) Send(ctx context.Context, msg Message) error {
	select {
	case <-s.base.closeCh:
		return ErrClosed
	default:
	}
	if len(msg) == 0 {
		return ErrNoTopic
	}
	topic := msg[0]
	var shared Message
	for _, pp := range s.pubPipes.all() {
		if pp.matches(topic) {
			if shared == nil {
				shared = msg.Clone()
			}
			select {
			case pp.outCh <- shared:
			default:
			}
		}
	}
	return nil
}

// Recv blocks until a subscription or unsubscription frame arrives from a peer.
// msg[0][0] == 0x01 → subscribe; msg[0][0] == 0x00 → unsubscribe.
// msg[0][1:] is the topic prefix.
//
// Each peer is reported once per topic, and its topics are cancelled when it
// disconnects, so a proxy that passes every frame to an XSUB stays subscribed
// for as long as any peer wants the topic.
//
// Up to RcvHWM frames (see [WithRcvHWM]) are kept for Recv; further ones are
// lost, and then the above no longer holds: a proxy may miss a topic, or stay
// subscribed to one. Raise the limit if many subscriptions can arrive faster
// than they are read.
func (s *XPUB) Recv(ctx context.Context) (Message, error) {
	if s.base.closed() {
		return nil, ErrClosed
	}
	select {
	case msg := <-s.subCh:
		return msg, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.base.closeCh:
		return nil, ErrClosed
	}
}

// Close stops all goroutines and frees resources. Idempotent.
func (s *XPUB) Close() error {
	s.base.close()
	return nil
}
