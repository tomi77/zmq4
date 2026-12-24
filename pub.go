package zmq4

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/wire"
)

// pubPipe is one connected SUB/XSUB peer on a PUB or XPUB socket.
// It has two goroutines: subReader (reads subscription frames from the peer
// and updates the filter) and writer (drains outCh and sends to the wire).
type pubPipe struct {
	held  *heldQueue // taken off outCh and not yet written
	batch batch      // the writer's

	conn  *conn.Conn
	outCh chan Message

	*topicFilter // what the peer subscribed to on this connection

	// inherited is what it had subscribed to on the connection before, which
	// counts until expiry empties it; nil if there was none. heard says that this
	// connection has subscribed to anything, and only subReader uses it.
	inherited *topicFilter
	expiry    *time.Timer // empties inherited; nil if there is none
	heard     bool
	// handOver leaves a filter for the next connection.
	handOver func(*topicFilter)

	wg         sync.WaitGroup
	lost       chan struct{} // closed by subReader first; stops writer
	done       chan struct{} // closed by subReader last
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
	ep     *endpoint
	retain bool
	// lossReported says that the loss was reported, claimed that close() reports
	// the end instead; both guarded by socketBase.pipes.mu.
	lossReported, claimed bool

	down    atomic.Bool
	closeCh <-chan struct{}
}

// matches, addSub and removeSub take both filters into account.
func (pp *pubPipe) matches(topic []byte) bool {
	return pp.topicFilter.matches(topic) || pp.inherited != nil && pp.inherited.matches(topic)
}

func (pp *pubPipe) addSub(prefix []byte) {
	pp.heard = true
	pp.topicFilter.addSub(prefix)
}

func (pp *pubPipe) removeSub(prefix []byte) {
	pp.topicFilter.removeSub(prefix)
	if pp.inherited != nil {
		pp.inherited.removeSub(prefix)
	}
}

func newPubPipe(c *conn.Conn, subNotify chan<- Message, sndHWM int) *pubPipe {
	return &pubPipe{
		conn:        c,
		outCh:       make(chan Message, sndHWM),
		held:        &heldQueue{},
		topicFilter: newTopicFilter(),
		subNotify:   subNotify,
		lost:        make(chan struct{}),
		done:        make(chan struct{}),

		writerDone: make(chan struct{}),
	}
}

func (pp *pubPipe) subReader(ps *pubPipeSet) {
	defer pp.wg.Done()
	defer func() {
		addr := pp.conn.RemoteAddr().String()
		// The writer goes first: what is sent once the loss is known, which the
		// calls below make it, is for the next connection.
		close(pp.lost)
		pp.conn.Close()
		<-pp.writerDone
		if pp.onDisconnect != nil {
			pp.onDisconnect(addr)
		}
		pp.cancelAll()
		if pp.expiry != nil {
			pp.expiry.Stop()
		}
		if pp.retain {
			// A peer that has subscribed has said what it wants. One that has
			// not leaves what there was before.
			if pp.heard {
				if pp.inherited != nil {
					pp.inherited.clear()
				}
				pp.handOver(pp.topicFilter)
			}
			select {
			case <-pp.closeCh:
			default:
				// Stay in the set, so that Send goes on queueing for the
				// next connection.
				pp.down.Store(true)
				close(pp.done)
				return
			}
		}
		ps.remove(pp)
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
		if op == opSubscribe {
			pp.addSub(topic)
		} else {
			pp.removeSub(topic)
		}
		pp.report(op, string(topic))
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
		// A select alone could still take a message.
		select {
		case <-pp.lost:
			return
		default:
		}
		// What a connection before this one did not get to goes first.
		if pp.held.len() > 0 {
			if !pp.writeQueued(nil) {
				return
			}
			continue
		}
		select {
		case msg := <-pp.outCh:
			if !pp.writeQueued(msg) {
				return
			}
		case <-pp.lost:
			return
		case <-closeCh:
			pp.flush(abort)
			return
		}
	}
}

// gather fills the batch with what is held, first, if not nil, and what is
// queued. It reports whether there is anything to write.
func (pp *pubPipe) gather(first Message) bool {
	limit := batchLimit(cap(pp.outCh))
	pp.batch.takeHeld(pp.held, limit)
	if first != nil {
		pp.batch.add(nil, first)
	}
	for pp.held.len() == 0 && !pp.batch.full(limit) {
		select {
		case msg := <-pp.outCh:
			pp.batch.add(nil, msg)
			continue
		default:
		}
		break
	}
	return len(pp.batch.msgs) > 0
}

// writeQueued writes one batch. It reports false if the writer has to stop.
func (pp *pubPipe) writeQueued(first Message) bool {
	if !pp.gather(first) {
		return true
	}
	if err := pp.batch.write(pp.conn, pp.held, pp.retain, len(pp.outCh) == 0); err != nil && pp.retain {
		// Leave the rest queued for the next connection.
		pp.conn.Close()
		return false
	}
	return true
}

// flush writes out what is left in outCh when the socket closes.
func (pp *pubPipe) flush(abort <-chan struct{}) {
	for {
		select {
		case <-abort:
			return
		case <-pp.lost:
			return
		default:
		}
		if !pp.gather(nil) || pp.batch.write(pp.conn, pp.held, pp.retain, len(pp.outCh) == 0) != nil {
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
	declineInproc(c)
	pp := newPubPipe(c, subNotify, sb.cfg.sndHWM)
	pp.onDisconnect = func(addr string) { sb.publisherPeerLeft(pp, addr) }
	pp.closeCh = sb.closeCh
	pp.subReady = sb.inboxReady
	if ep != nil {
		pp.ep = ep
		pp.retain = sb.retains(c)
		sb.pipes.mu.Lock()
		switch {
		case !pp.retain:
			ep.pubOut, ep.pubHeld, ep.pubFilter = nil, nil, nil
		case ep.pubOut != nil:
			// Until the peer has repeated its subscriptions, its messages would
			// be lost without the ones it had.
			pp.outCh, pp.held, pp.inherited = ep.pubOut, ep.pubHeld, ep.pubFilter
			// A peer that has not asked again by now does not want it.
			pp.expiry = time.AfterFunc(sb.cfg.handshakeTimeout, pp.inherited.clear)
		default:
			ep.pubOut, ep.pubHeld, ep.pubFilter = pp.outCh, pp.held, pp.topicFilter
		}
		pp.handOver = func(f *topicFilter) {
			sb.pipes.mu.Lock()
			defer sb.pipes.mu.Unlock()
			ep.pubFilter = f
		}
		sb.pipes.mu.Unlock()
	}
	pp.wg.Add(2)
	ps.add(pp)
	sb.pipes.readers.Add(1)
	go func() {
		defer sb.pipes.readers.Done()
		pp.subReader(ps)
	}()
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

// forget removes what is left of the connection to ep.
func (ps *pubPipeSet) forget(ep *endpoint) {
	for _, pp := range ps.all() {
		if pp.ep == ep {
			ps.remove(pp)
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
	s.base.forget = s.pubPipes.forget
	return s
}

// publisherPeerLeft reports a subscriber that left, unless a closing socket
// reports it as EventClosed.
func (sb *socketBase) publisherPeerLeft(pp *pubPipe, addr string) {
	sb.pipes.mu.Lock()
	claimed := pp.claimed
	pp.lossReported = !claimed
	sb.pipes.mu.Unlock()
	if !claimed {
		sb.emitDisconnected(addr)
	}
}

func (sb *socketBase) closePublisherPipes(ps *pubPipeSet) {
	pipes := ps.all()
	for _, pp := range pipes {
		sb.awaitWriter(pp.writerDone)
	}
	for _, pp := range pipes {
		sb.pipes.mu.Lock()
		pp.claimed = !pp.lossReported
		claimed := pp.claimed
		sb.pipes.mu.Unlock()
		if claimed {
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
