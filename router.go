package zmq4

import (
	"context"
	"fmt"
)

// ROUTER is an identity-routing socket.
// Recv prepends peer identity as msg[0] (fresh copy, caller-owned).
// Send routes via msg[0] identity, sends msg[1:] on the wire.
//
// An identity belongs to one peer at a time; see [WithRouterHandover].
type ROUTER struct {
	base socketBase
}

func NewROUTER(opts ...Option) *ROUTER {
	s := &ROUTER{base: newSocketBase(newSocketConfig(opts))}
	s.base.retain = true
	s.base.uniqueIdentity = true
	return s
}

func (s *ROUTER) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "ROUTER")
}

func (s *ROUTER) Connect(ctx context.Context, endpoint string) error {
	return s.base.connect(ctx, endpoint, "ROUTER")
}

// Recv fair-queues and prepends sender identity as msg[0].
// msg[0] is a freshly allocated slice (caller-owned).
func (s *ROUTER) Recv(ctx context.Context) (Message, error) {
	msg, p, err := s.base.recvAny(ctx)
	if err != nil {
		return nil, err
	}
	// Prepend fresh copy of identity — caller-owned per memory contract.
	identity := append([]byte(nil), p.identity...)
	result := make(Message, 1+len(msg))
	result[0] = identity
	copy(result[1:], msg)
	return result, nil
}

// Send routes to the pipe identified by msg[0], sends msg[1:].
// Returns ErrNoIdentity if msg is empty or msg[0] is empty.
// Returns ErrNoRoute if no pipe has that identity. With [WithImmediate] that
// includes a peer of Connect while its connection is down or being confirmed.
func (s *ROUTER) Send(ctx context.Context, msg Message) error {
	if s.base.closed() {
		return ErrClosed
	}
	if len(msg) == 0 || len(msg[0]) == 0 {
		return ErrNoIdentity
	}
	var lost *pipe // found gone; only another one will do
	for {
		// Read before the lookup, so that no change is missed.
		changed := s.base.pipes.currentAdded()
		p, moving := s.base.pipes.route(msg[0])
		if moving {
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return ctx.Err()
			case <-s.base.closeCh:
				return ErrClosed
			}
		}
		if p == nil || p == lost {
			return fmt.Errorf("%w: identity %x", ErrNoRoute, msg[0])
		}
		switch p.send(pipeMsg{body: msg[1:]}, s.base.closeCh, ctx.Done()) {
		case sendRefused:
			return ErrClosed
		case sendCancelled:
			return ctx.Err()
		case sendPeerGone:
			// The identity may have moved to a new connection, or to the
			// queue kept while there is none.
			lost = p
			continue
		}
		return nil
	}
}

func (s *ROUTER) Close() error {
	s.base.close()
	return nil
}
