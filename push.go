package zmq4

import "context"

// PUSH is a pipeline push socket. It pairs only with PULL peers.
// Send distributes messages round-robin; blocks until a peer is ready.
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

// Send round-robins across connected PULL peers. Blocks until a pipe is ready
// or ctx is done. Returns ErrClosed after Close.
func (s *PUSH) Send(ctx context.Context, msg Message) error {
	_, err := s.base.sendToAny(ctx, pipeMsg{body: msg}, nil)
	return err
}

func (s *PUSH) Close() error {
	s.base.close()
	return nil
}
