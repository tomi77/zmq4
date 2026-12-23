package zmq4

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"

	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/wire"
)

// pubPipe is one connected SUB/XSUB peer on a PUB or XPUB socket.
// It has two goroutines: subReader (reads subscription frames from the peer
// and updates the filter) and writer (drains outCh and sends to the wire).
type pubPipe struct {
	conn  *conn.Conn
	outCh chan Message

	mu      sync.Mutex               // serialises addSub / removeSub writes only
	subsPtr atomic.Pointer[[][]byte] // copy-on-write; matches() reads are lock-free

	wg         sync.WaitGroup
	done       chan struct{} // closed by subReader; stops writer
	writerDone chan struct{}
	subNotify  chan<- Message  // non-nil for XPUB: subscription frames go here
	subReady   chan<- struct{} // signalled after a send to subNotify
	// reported holds the topics XPUB.Recv has been told of and not yet told
	// are cancelled. Only subReader uses it.
	reported map[string]bool

	// onDisconnect is called when the connection ends.
	onDisconnect func(addr string)

	// On an outgoing connection that is kept alive: the endpoint, and whether
	// outCh and the filter outlive the connection. down marks a pipe that stays
	// in the set only to go on queueing for the next one.
	ep      *endpoint
	retain  bool
	down    atomic.Bool
	closeCh <-chan struct{}
}

func newPubPipe(c *conn.Conn, subNotify chan<- Message, sndHWM int) *pubPipe {
	pp := &pubPipe{
		conn:      c,
		outCh:     make(chan Message, sndHWM),
		subNotify: subNotify,
		done:      make(chan struct{}),

		writerDone: make(chan struct{}),
	}
	pp.subsPtr.Store(&[][]byte{})
	return pp
}

func (pp *pubPipe) subReader(ps *pubPipeSet) {
	defer pp.wg.Done()
	defer func() {
		if pp.onDisconnect != nil {
			pp.onDisconnect(pp.conn.RemoteAddr().String())
		}
		pp.cancelAll()
		if pp.retain {
			select {
			case <-pp.closeCh:
			default:
				// Stay in the set, so that Send goes on queueing for the
				// next connection.
				pp.down.Store(true)
				close(pp.done)
				pp.conn.Close()
				return
			}
		}
		ps.remove(pp)
		pp.conn.Close()
		close(pp.done)
	}()
	for {
		f, err := pp.conn.ReadFrame()
		if err != nil {
			return
		}
		op, topic, ok := parseSubscription(f)
		if !ok {
			continue
		}
		prefix := append([]byte(nil), topic...)
		if op == opSubscribe {
			pp.addSub(prefix)
		} else {
			pp.removeSub(prefix)
		}
		pp.report(op, string(prefix))
	}
}

// report queues a subscription change for XPUB.Recv, in the message form
// whatever the wire form was, and drops it if the queue is full. Only a change
// to what Recv was told is queued, so there is no cancel without a subscribe.
// Only subReader may call it.
func (pp *pubPipe) report(op byte, topic string) {
	if pp.subNotify == nil || pp.reported[topic] == (op == opSubscribe) {
		return
	}
	select {
	case pp.subNotify <- Message{subFrame(op, []byte(topic)).Body}:
	default:
		return
	}
	if op != opSubscribe {
		delete(pp.reported, topic)
	} else {
		if pp.reported == nil {
			pp.reported = make(map[string]bool)
		}
		pp.reported[topic] = true
	}
	select {
	case pp.subReady <- struct{}{}:
	default:
	}
}

// cancelAll reports the subscriptions of a lost peer as cancelled, unless it is
// the socket that is closing. Only subReader may call it.
func (pp *pubPipe) cancelAll() {
	select {
	case <-pp.closeCh:
		return
	default:
	}
	for topic := range pp.reported {
		pp.report(opCancel, topic)
	}
}

const (
	opCancel    byte = 0x00
	opSubscribe byte = 0x01
)

// parseSubscription extracts a subscription change from a peer frame. ZMTP 3.1
// peers (libzmq among them) send SUBSCRIBE / CANCEL commands; the message form
// (0x01 / 0x00 followed by the topic) is accepted too. topic aliases f.Body.
// ok is false for any other frame.
func parseSubscription(f wire.Frame) (op byte, topic []byte, ok bool) {
	if f.Kind == wire.FrameCommand {
		cmd, err := wire.ParseCommand(f.Body)
		if err != nil {
			return 0, nil, false
		}
		switch cmd.Name {
		case wire.SubscribeCommandName:
			return opSubscribe, cmd.Data, true
		case wire.CancelCommandName:
			return opCancel, cmd.Data, true
		}
		return 0, nil, false
	}
	if len(f.Body) == 0 || f.Body[0] > opSubscribe {
		return 0, nil, false
	}
	return f.Body[0], f.Body[1:], true
}

func (pp *pubPipe) writer(closeCh, abort <-chan struct{}) {
	defer pp.wg.Done()
	defer close(pp.writerDone)
	for {
		select {
		case msg := <-pp.outCh:
			if err := sendFrames(pp.conn, nil, msg); err != nil && pp.retain {
				// Leave the rest queued for the next connection.
				pp.conn.Close()
				return
			}
		case <-pp.done:
			return
		case <-closeCh:
			pp.flush(abort)
			return
		}
	}
}

// flush writes out what is left in outCh when the socket closes.
func (pp *pubPipe) flush(abort <-chan struct{}) {
	for {
		select {
		case <-abort:
			return
		case <-pp.done:
			return
		default:
		}
		select {
		case msg := <-pp.outCh:
			if sendFrames(pp.conn, nil, msg) != nil {
				return
			}
		default:
			return
		}
	}
}

func (pp *pubPipe) matches(topic []byte) bool {
	for _, sub := range *pp.subsPtr.Load() {
		if len(sub) == 0 || bytes.HasPrefix(topic, sub) {
			return true
		}
	}
	return false
}

func (pp *pubPipe) addSub(prefix []byte) {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	old := *pp.subsPtr.Load()
	key := string(prefix)
	for _, s := range old {
		if string(s) == key {
			return
		}
	}
	next := make([][]byte, len(old)+1)
	copy(next, old)
	next[len(old)] = prefix
	pp.subsPtr.Store(&next)
}

func (pp *pubPipe) removeSub(prefix []byte) {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	old := *pp.subsPtr.Load()
	key := string(prefix)
	for i, s := range old {
		if string(s) == key {
			next := make([][]byte, len(old)-1)
			copy(next, old[:i])
			copy(next[i:], old[i+1:])
			pp.subsPtr.Store(&next)
			return
		}
	}
}

// pubPipeSet is a goroutine-safe set of pubPipe pointers.
type pubPipeSet struct {
	mu       sync.Mutex                 // serialises add / remove writes only
	pipesPtr atomic.Pointer[[]*pubPipe] // copy-on-write; all() reads are lock-free
}

func newPubPipeSet() *pubPipeSet {
	ps := &pubPipeSet{}
	ps.pipesPtr.Store(&[]*pubPipe{})
	return ps
}

func (ps *pubPipeSet) add(pp *pubPipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	old := *ps.pipesPtr.Load()
	next := make([]*pubPipe, 0, len(old)+1)
	for _, q := range old {
		// pp takes the place of its predecessor at the same endpoint.
		if pp.ep == nil || q.ep != pp.ep {
			next = append(next, q)
		}
	}
	next = append(next, pp)
	ps.pipesPtr.Store(&next)
}

// addPublisherPeer registers and starts the pipe of a new subscriber peer.
func (sb *socketBase) addPublisherPeer(c *conn.Conn, ep *endpoint, ps *pubPipeSet, subNotify chan<- Message) (link, error) {
	signalInprocNoPipe(c)
	pp := newPubPipe(c, subNotify, sb.cfg.sndHWM)
	pp.onDisconnect = sb.publisherPeerLeft
	pp.closeCh = sb.closeCh
	pp.subReady = sb.inboxReady
	if ep != nil {
		pp.ep = ep
		pp.retain = sb.retains(c)
		sb.pipes.mu.Lock()
		switch {
		case !pp.retain:
			ep.pubOut = nil
		case ep.pubOut != nil:
			pp.outCh = ep.pubOut
		default:
			ep.pubOut = pp.outCh
		}
		sb.pipes.mu.Unlock()
	}
	pp.wg.Add(2)
	ps.add(pp)
	go pp.subReader(ps)
	go pp.writer(sb.closeCh, sb.abortCh)
	return link{ended: pp.done, writerDone: pp.writerDone}, nil
}

func (ps *pubPipeSet) remove(pp *pubPipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	old := *ps.pipesPtr.Load()
	for i, q := range old {
		if q == pp {
			next := make([]*pubPipe, len(old)-1)
			copy(next, old[:i])
			copy(next[i:], old[i+1:])
			ps.pipesPtr.Store(&next)
			return
		}
	}
}

func (ps *pubPipeSet) all() []*pubPipe {
	return *ps.pipesPtr.Load()
}

// PUB is a publish socket. It fans out messages to all subscribers whose
// active subscription prefix matches msg[0] (the topic frame). Send never
// blocks on slow subscribers — messages are dropped per pipe if full.
type PUB struct {
	base     socketBase
	pubPipes *pubPipeSet
}

// NewPUB creates a new PUB socket with the given options.
func NewPUB(opts ...Option) *PUB {
	s := &PUB{
		base:     newSocketBase(newSocketConfig(append([]Option{withSndOverflow(Drop)}, opts...))),
		pubPipes: newPubPipeSet(),
	}
	s.base.retain = true
	s.base.neverBlocks = true
	s.base.postHandshake = func(c *conn.Conn, ep *endpoint) (link, error) {
		return s.base.addPublisherPeer(c, ep, s.pubPipes, nil)
	}
	s.base.closeFn = func() { s.base.closePublisherPipes(s.pubPipes) }
	return s
}

// publisherPeerLeft reports a subscriber that left while the socket is open.
func (sb *socketBase) publisherPeerLeft(addr string) {
	select {
	case <-sb.closeCh:
	default:
		sb.emitDisconnected(addr)
	}
}

func (sb *socketBase) closePublisherPipes(ps *pubPipeSet) {
	pipes := ps.all()
	for _, pp := range pipes {
		sb.awaitWriter(pp.writerDone)
	}
	for _, pp := range pipes {
		if !pp.down.Load() {
			sb.emit(SocketEvent{Type: EventClosed, Endpoint: pp.conn.RemoteAddr().String()})
		}
		pp.conn.Close()
	}
	for _, pp := range pipes {
		pp.wg.Wait()
	}
}

// Bind opens a listener on endpoint. Non-blocking after listener is open.
func (s *PUB) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "PUB")
}

// Connect dials endpoint and runs the ZMTP handshake. Blocking.
func (s *PUB) Connect(ctx context.Context, endpoint string) error {
	return s.base.connect(ctx, endpoint, "PUB")
}

// Send broadcasts msg to all peers whose subscription prefix matches msg[0].
// Non-matching peers and peers with full outbound buffers are silently skipped.
// Returns ErrNoTopic if len(msg) == 0. Returns ErrClosed after Close.
func (s *PUB) Send(ctx context.Context, msg Message) error {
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

// Close stops all goroutines and frees resources. Idempotent.
func (s *PUB) Close() error {
	s.base.close()
	return nil
}

// subFrame builds a subscription frame: op (0x01=subscribe, 0x00=unsubscribe)
// followed by topic bytes. Used by SUB/XSUB to notify PUB/XPUB peers.
func subFrame(op byte, topic []byte) wire.Frame {
	body := make([]byte, 1+len(topic))
	body[0] = op
	copy(body[1:], topic)
	return wire.Frame{Kind: wire.FrameMessage, Body: body}
}
