package zmq4

import "context"

// PUSH is a pipeline push socket. It pairs only with PULL peers.
// Send distributes messages round-robin and blocks while no peer has room. A
// connection that is being re-established still takes messages, see
// [WithReconnect], unless the socket has [WithImmediate].
// Whatever a peer sends is discarded.
type PUSH struct {
	base socketBase
}

func NewPUSH(opts ...Option) *PUSH {
	s := &PUSH{base: newSocketBase(newSocketConfig(opts))}
	s.base.pipes.dropInbound = true
	// PUSH receives nothing: whatever a peer sends is discarded.
	s.base.inbound = func(p *pipe) { p.accept = func([]byte) bool { return false } }
	s.base.retain = true
	return s
}

func (s *PUSH) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "PUSH")
}

func (s *PUSH) Connect(ctx context.Context, endpoint string) error {
	return s.base.connect(ctx, endpoint, "PUSH")
}

// Send round-robins across PULL peers. It queues msg for one of them, connected
// or being reconnected, and blocks until one has room or ctx is done. A nil
// error does not mean that a peer got msg. Returns ErrClosed after Close.
func (s *PUSH) Send(ctx context.Context, msg Message) error {
	_, err := s.base.sendToAny(ctx, pipeMsg{body: msg}, nil)
	return err
}

func (s *PUSH) Close() error {
	s.base.close()
	return nil
}
