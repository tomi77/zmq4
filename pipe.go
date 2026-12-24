package zmq4

import (
	"crypto/rand"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/wire"

	"github.com/tomi77/zmq4/internal/transport/inproc"
)

// pipeMsg is a message queued for delivery in pipe.outCh. prefix, when
// non-nil, is sent before body as a single uninterrupted ZMTP message.
// Carrying prefix separately avoids allocating a combined Message slice
// in REQ (prepends one empty delimiter) and REP (prepends a routing envelope).
type pipeMsg struct {
	prefix [][]byte
	body   Message
}

// reqDelimiter is the read-only single-element prefix used by REQ.Send.
// Shared across all REQ sockets; never mutated.
var reqDelimiter = [][]byte{nil}

// inprocLink is a shared lifecycle signal between two inproc-paired pipes.
// closed is closed by the first writeLoop that exits, waking both readLoops.
type inprocLink struct {
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *inprocLink) close() {
	l.closeOnce.Do(func() { close(l.closed) })
}

// pipe represents one live ZMTP connection inside a socket.
type pipe struct {
	conn         *conn.Conn
	identity     []byte // peer identity; stable after construction
	inCh         chan Message
	outCh        chan pipeMsg // send queue; capacity = sndHWM
	overflow     OverflowPolicy
	onDisconnect func(addr string) // called when peer drops the connection unexpectedly
	inReady      chan struct{}     // capacity 1; poked by readLoop after each inCh enqueue
	outReady     chan struct{}     // capacity 1; poked by writeLoop after each outCh dequeue
	wg           sync.WaitGroup

	// Inproc fast path (optimization C). Set by linkInproc before start().
	// Both fields are nil for TCP/IPC pipes.
	peer       *pipe       // direct delivery target; writeLoop skips ZMTP
	inprocLink *inprocLink // shared lifecycle signal; both readLoops watch it

	// linkReady is closed when the link decision is made (either linkInproc or
	// markNonInproc). readLoop and writeLoop block on linkReady at startup so
	// they observe peer/inprocLink before choosing the data path.
	linkReady chan struct{}

	// meeting is this end of an inproc connection, and gone says that the pipe
	// stopped waiting for the other one. gone is guarded by meeting.Locked.
	meeting inproc.End
	gone    bool

	// socketCloseCh is the owning socket's closeCh, set after newPipe.
	socketCloseCh <-chan struct{}

	// inChCloseOnce ensures inCh is closed exactly once. For non-inproc pipes
	// readLoop closes it; for inproc pipes the peer's writeLoop closes it via
	// closeInCh(). Using sync.Once prevents the double-close panic in all paths.
	inChCloseOnce sync.Once
	// inChClosed is set true immediately before close(inCh). Allows PAIR's
	// exclusivePeer hook to detect a dead pipe without draining the channel.
	inChClosed atomic.Bool

	// done is closed by readLoop when the connection ends while the socket stays
	// open. It stops writeLoop and releases senders waiting for queue space.
	done chan struct{}

	// abort is the owning socket's abortCh: once closed, a closing socket stops
	// writing out its queue. writerDone is closed when writeLoop returns.
	abort      <-chan struct{}
	writerDone chan struct{}

	// preamble is written before anything queued in outCh. SUB and XSUB replay
	// their subscriptions this way. Set before start; not used on the inproc
	// path, which those sockets never take.
	preamble []Message

	// broken is closed by writeLoop when the peer stops taking data. The pipe is
	// no longer sent to, while readLoop goes on reading what the peer had sent.
	broken     chan struct{}
	brokenOnce sync.Once

	// held keeps what the writer took off outCh and has not written; it goes
	// wherever outCh goes.
	held  *heldQueue
	batch batch // the writer's

	// ep is set on pipes of an outgoing connection that is kept alive; retain
	// says that its send queue survives the connection. parked marks the entry
	// that holds such a queue while there is no connection: it has no conn and no
	// goroutines.
	ep     *endpoint
	retain bool
	parked bool
	// handedOver is set once the queue has been parked; guarded by pipeSet.mu.
	handedOver bool

	// confirm says that the writer must not start on the queue until the peer
	// has shown that it took this connection, or confirmWithin has passed.
	confirm       bool
	confirmWithin time.Duration

	// immediate is WithImmediate on an outgoing connection that is kept alive.
	// unconfirmed then keeps a reconnect from being given messages until the
	// writer has seen that the peer took it.
	immediate   bool
	unconfirmed atomic.Bool

	// dropWhenFull says that a message that finds the receive queue full is
	// dropped instead of holding up the reader.
	dropWhenFull bool

	// accept, if set, is asked about the first frame of each received message.
	accept func([]byte) bool

	// room is told when the writer takes a message off outCh. Set by pipeSet.
	room *roomSignal

	// joined and left order the pipe's arrival and departure within its set,
	// and claimed says that close() reports its end; all guarded by pipeSet.mu.
	joined, left uint64
	claimed      bool
}

func newPipe(c *conn.Conn, identity []byte, sndHWM, rcvHWM int, overflow OverflowPolicy) *pipe {
	return &pipe{
		conn:      c,
		identity:  identity,
		inCh:      make(chan Message, rcvHWM),
		outCh:     make(chan pipeMsg, sndHWM),
		held:      &heldQueue{},
		overflow:  overflow,
		inReady:   make(chan struct{}, 1),
		outReady:  make(chan struct{}, 1),
		linkReady: make(chan struct{}),
		done:      make(chan struct{}),
		broken:    make(chan struct{}),

		writerDone: make(chan struct{}),
	}
}

// freed tells whoever waits for room that the writer has taken a message.
func (p *pipe) freed() {
	p.room.freed()
	select {
	case p.outReady <- struct{}{}:
	default:
	}
}

// closeInCh closes inCh exactly once; safe to call from multiple goroutines.
func (p *pipe) closeInCh() {
	p.inChCloseOnce.Do(func() {
		p.inChClosed.Store(true)
		close(p.inCh)
		// Recv returns at once now, which a Poller has to hear of.
		select {
		case p.inReady <- struct{}{}:
		default:
		}
	})
}

// markNonInproc closes linkReady for non-inproc pipes so goroutines start
// without waiting. Must be called before start() for TCP/IPC pipes.
func (p *pipe) markNonInproc() {
	close(p.linkReady)
}

// Join, Alone and Gone make a pipe an inproc.Party.
func (p *pipe) Join(other inproc.Party) { linkInproc(p, other.(*pipe)) }
func (p *pipe) Alone()                  { p.markNonInproc() }
func (p *pipe) Gone() bool              { return p.gone }

// linkInproc connects two pipe halves for direct inproc message passing.
// It sets the peer and inprocLink fields on both pipes and closes their
// linkReady channels so goroutines can proceed with the fast path.
// Must be called before either pipe's start().
func linkInproc(a, b *pipe) {
	link := &inprocLink{closed: make(chan struct{})}
	a.peer = b
	b.peer = a
	a.inprocLink = link
	b.inprocLink = link
	close(a.linkReady)
	close(b.linkReady)
}

// start launches the reader and writer goroutines. closeCh is closed by the
// socket to stop all goroutines on Close.
func (p *pipe) start(ps *pipeSet, closeCh <-chan struct{}) {
	p.wg.Add(2)
	ps.readers.Add(1)
	go p.readLoop(ps, closeCh)
	go p.writeLoop(ps, closeCh)
}

// readLoop reads multipart messages from the conn and delivers them to
// inCh, OR for inproc pipes waits for the peer's writeLoop to exit.
// Exits when conn.ReadFrame returns an error (including net.ErrClosed
// after socket.Close) or closeCh is closed.
func (p *pipe) readLoop(ps *pipeSet, closeCh <-chan struct{}) {
	defer p.wg.Done()
	defer ps.readers.Done()

	// Wait for the link decision (inproc vs. conn-based). For non-inproc
	// pipes markNonInproc() has pre-closed linkReady so this is immediate.
	// For the first inproc pipe this blocks until the second addConn calls
	// linkInproc, which guarantees peer/inprocLink are visible via the
	// channel-close happens-before.
	// Wait for the link decision with closeCh priority guard: if both closeCh
	// and linkReady are ready simultaneously (inproc paired just as socket
	// closes), prefer linkReady so that the pipe stays in pipeSet for close()
	// to snapshot — ps.remove here would strip EventClosed from the monitor.
	if !p.awaitLink(closeCh) {
		// Socket closed before the link was established. The pipe stays in the
		// set, for close() to report its end.
		p.closeInCh()
		if p.conn != nil {
			p.conn.Close()
		}
		return
	}
	inproc := p.inprocLink != nil

	// selfClose is set when we exit via closeCh (intentional socket close).
	// For inproc pipes on the closeCh path we skip ps.remove so that close()
	// can snapshot and emit EventClosed; it owns cleanup for that path.
	var selfClose bool

	defer func() {
		if selfClose {
			return // socket.close() owns the cleanup
		}
		if p.immediate {
			p.markBroken() // whoever still holds the pipe must not queue on it
		}
		ps.retire(p)
		if p.onDisconnect != nil {
			// Peer disconnected (inproc or conn-based): emit EventDisconnected
			// unless a closing socket reports this pipe as EventClosed.
			if p.conn != nil && !ps.isClaimed(p) {
				p.onDisconnect(p.conn.RemoteAddr().String())
			}
		}
		// Release the connection and the writer. ps.retire comes first so that a
		// sender woken by done does not pick this pipe again.
		if p.conn != nil {
			p.conn.Close()
		}
		close(p.done)
	}()

	if inproc {
		// Inproc: peer's inprocWriteLoop owns inCh exclusively via
		// defer peer.closeInCh(). readLoop must not close it.
		select {
		case <-p.inprocLink.closed:
			// The link was closed. If our own socket is also closing (closeCh
			// ready), treat this as selfClose so close() owns the pipeSet
			// snapshot and EventClosed emission — don't call ps.remove here.
			select {
			case <-closeCh:
				selfClose = true
			default:
				selfClose = false
			}
		case <-closeCh:
			selfClose = true
			// While lingering, the link must stay up for writeLoop, which
			// closes it when it returns.
			select {
			case <-p.abort:
				p.inprocLink.close()
			default:
			}
		}
		return
	}

	// Non-inproc: readLoop is the sole closer of inCh.
	defer p.closeInCh()
	// Runs before inCh is closed: a Recv that sees it closed removes the pipe,
	// and by then the queue has to be parked.
	defer func() {
		if !selfClose && p.retain {
			p.handOver(ps, closeCh)
		}
	}()

	// Non-inproc: read ZMTP frames from the conn.
	// Pre-size for the common 2-frame case (REQ/REP delimiter+payload).
	msg := make(Message, 0, 2)
	for {
		f, err := p.conn.ReadFrame()
		if err != nil {
			return
		}
		if f.Kind == wire.FrameCommand {
			continue // not application data
		}
		msg = append(msg, f.Body)
		if !f.More && p.accept != nil && !p.accept(msg[0]) {
			msg = msg[:0]
			continue
		}
		if !f.More {
			if p.dropWhenFull && len(p.inCh) == cap(p.inCh) {
				msg = msg[:0] // the reader is the only sender on inCh
				continue
			}
			select {
			case p.inCh <- msg:
				select {
				case p.inReady <- struct{}{}:
				default:
				}
			case <-closeCh:
				selfClose = true
				return
			}
			msg = make(Message, 0, 2)
		}
	}
}

// handOver gives up the queue of a lost connection. The queue outlives it, so
// the writer has to be gone before the next connection can take over.
func (p *pipe) handOver(ps *pipeSet, closeCh <-chan struct{}) {
	select {
	case <-closeCh:
		return
	default:
	}
	p.markBroken()
	p.conn.Close()
	<-p.writerDone
	ps.park(p)
}

// writeLoop drains outCh and writes messages to the peer. For inproc pipes
// it delivers directly to the peer's inCh (bypassing ZMTP serialization).
// For conn-based pipes it encodes frames and writes via conn.WriteMsg.
// After each batch it signals outReady. Exits on error, peer shutdown, or
// when closeCh is closed.
func (p *pipe) writeLoop(ps *pipeSet, closeCh <-chan struct{}) {
	defer p.wg.Done()
	defer close(p.writerDone)

	// Wait for the link decision before choosing the data path. When both
	// closeCh and linkReady fire in the same scheduling window (inproc link
	// established while the socket is simultaneously closing), Go's select
	// may pick closeCh. If linkReady was also ready, we must still enter
	// inprocWriteLoop so its deferred peer.closeInCh() and link.close() run;
	// skipping them leaves the peer with inChClosed==false (zombie pipe).
	if !p.awaitLink(closeCh) {
		return
	}

	if p.inprocLink != nil {
		if p.isBroken() { // dropped before it was linked
			p.inprocLink.close()
		}
		p.inprocWriteLoop(closeCh)
		return
	}

	// Non-inproc: conn-based write path with opportunistic drain.
	for _, m := range p.preamble {
		if err := sendFrames(p.conn, nil, m); err != nil {
			p.writeFailed(ps, err)
			return
		}
	}
	p.preamble = nil
	if p.confirm && !p.awaitPeer(ps, closeCh) {
		return
	}
	if p.unconfirmed.Load() {
		p.unconfirmed.Store(false)
		ps.wake()
	}
	for {
		// select picks at random: take nothing for a connection known lost.
		if p.isBroken() {
			return
		}
		// What a connection before this one did not get to goes first.
		if p.held.len() > 0 {
			if !p.writeQueued(ps, nil) {
				return
			}
			continue
		}
		select {
		case pm := <-p.outCh:
			if !p.writeQueued(ps, &pm) {
				return
			}
		case <-p.done:
			return
		case <-p.broken:
			return
		case <-closeCh:
			p.flush()
			return
		}
	}
}

// gather fills the batch with what is held, first, if given, and what is queued.
// It reports whether there is anything to write.
func (p *pipe) gather(first *pipeMsg) bool {
	limit := batchLimit(cap(p.outCh))
	p.batch.takeHeld(p.held, limit)
	taken := false
	if first != nil {
		p.batch.add(first.prefix, first.body)
		taken = true
	}
	for p.held.len() == 0 && !p.batch.full(limit) {
		select {
		case pm := <-p.outCh:
			p.batch.add(pm.prefix, pm.body)
			taken = true
			continue
		default:
		}
		break
	}
	if taken {
		p.freed()
	}
	return len(p.batch.msgs) > 0
}

// writeQueued writes one batch. It reports false if the writer has to stop.
func (p *pipe) writeQueued(ps *pipeSet, first *pipeMsg) bool {
	if !p.gather(first) {
		return true
	}
	if err := p.batch.write(p.conn, p.held, p.retain, len(p.outCh) == 0); err != nil {
		p.writeFailed(ps, err)
		return false
	}
	return true
}

// awaitPeer holds the queue back until the peer is known to have taken the
// connection. A ROUTER or PAIR peer can turn us away after the handshake, and
// what is written to it by then is lost. It reports false if the writer has to
// stop, leaving the queue as it is.
func (p *pipe) awaitPeer(ps *pipeSet, closeCh <-chan struct{}) bool {
	heard, err := p.conn.Probe()
	if err != nil {
		p.writeFailed(ps, err)
		return false
	}
	// A peer that does not answer PING is not one that turns us away: that
	// closes the connection at once.
	t := time.NewTimer(p.confirmWithin)
	defer t.Stop()
	select {
	case <-heard:
	case <-t.C:
	case <-p.done:
		return false
	case <-p.broken:
		return false
	case <-closeCh:
		if p.unconfirmed.Load() {
			return false // nothing was queued for it
		}
		// Lingering: the queue still must not go to a peer that is about to
		// turn us away.
		select {
		case <-heard:
		case <-t.C:
		case <-p.done:
			return false
		case <-p.broken:
			return false
		case <-p.abort:
			return false
		}
	}
	// The connection may have ended at the same time.
	select {
	case <-p.done:
		return false
	default:
		return !p.isBroken()
	}
}

// writeFailed stops the use of the pipe for sending. If the peer is gone, what
// it had sent is still waiting to be read, so the connection is left for
// readLoop to drain and close. Any other error closes it here.
func (p *pipe) writeFailed(ps *pipeSet, err error) {
	// The pipe has no writer from here on, whatever the reader learns.
	p.markBroken()
	if !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
		// Closing discards unread input, so not when the peer has merely left.
		p.conn.Close()
	}
	if p.retain {
		ps.park(p) // the writer is leaving: the queue is free for a successor
	}
}

func (p *pipe) markBroken() {
	p.brokenOnce.Do(func() { close(p.broken) })
}

// drop ends the connection of a pipe in use; its goroutines then take it out of
// the set. Linked inproc pipes pass messages without the conn, so the link has
// to be closed too.
func (p *pipe) drop() {
	p.markBroken() // before looking at the link, see writeLoop
	p.conn.Close()
	select {
	case <-p.linkReady:
		if p.inprocLink != nil {
			p.inprocLink.close()
		}
	default:
		// Not linked yet: writeLoop closes the link once it is.
	}
}

func (p *pipe) isBroken() bool {
	select {
	case <-p.broken:
		return true
	default:
		return false
	}
}

// awaitLink waits for the inproc / non-inproc decision and reports whether it
// was made. A closing socket goes on waiting for as long as it lingers.
func (p *pipe) awaitLink(closeCh <-chan struct{}) bool {
	select {
	case <-p.linkReady:
		return true
	case <-closeCh:
	}
	select {
	case <-p.linkReady:
		return true
	case <-p.abort:
	}
	// Give up, unless the other end has just arrived. Both goroutines of the
	// pipe get the same answer, and no link is made after a "no".
	// Both channels may be ready, so look at linkReady again.
	if p.meeting == nil {
		select {
		case <-p.linkReady:
			return true
		default:
			return false
		}
	}
	linked := false
	p.meeting.Locked(func() {
		select {
		case <-p.linkReady:
			linked = true
		default:
			p.gone = true
		}
	})
	return linked
}

// flush writes out what is left in outCh when the socket closes. A write stuck
// past the linger period is released by socketBase.close closing the conn.
func (p *pipe) flush() {
	for {
		select {
		case <-p.abort:
			return
		case <-p.done:
			return
		default:
		}
		if !p.gather(nil) || p.batch.write(p.conn, p.held, p.retain, len(p.outCh) == 0) != nil {
			return
		}
	}
}

// inprocWriteLoop is the fast-path writer for inproc-paired pipes. It
// delivers pipeMsg directly to peer.inCh as a combined Message slice,
// bypassing ZMTP encoding/decoding entirely. When it exits it closes
// peer.inCh (the only writer, so no concurrent-close race) and fires
// the shared inprocLink to wake both readLoops.
func (p *pipe) inprocWriteLoop(closeCh <-chan struct{}) {
	peer := p.peer
	link := p.inprocLink
	defer link.close()
	defer peer.closeInCh()

	for {
		select {
		case pm := <-p.outCh:
			p.freed()
			if !p.deliver(pm, closeCh) {
				return
			}
			// Opportunistic drain.
		drain:
			for {
				select {
				case pm = <-p.outCh:
					p.freed()
					if !p.deliver(pm, closeCh) {
						return
					}
				default:
					break drain
				}
			}
		case <-link.closed:
			return
		case <-closeCh:
			// Write out what is left, for as long as the socket lingers.
			for {
				select {
				case <-p.abort:
					return
				default:
				}
				select {
				case pm := <-p.outCh:
					if !p.deliver(pm, closeCh) {
						return
					}
				default:
					return
				}
			}
		}
	}
}

// deliver puts pm on the inproc peer's receive queue. It returns false if the
// writer has to stop.
func (p *pipe) deliver(pm pipeMsg, closeCh <-chan struct{}) bool {
	// ZMTP has no way to send a message without frames, so over a transport
	// nothing arrives. The same here: a nil message would also read as the
	// sign of a dead pipe.
	if len(pm.prefix) == 0 && len(pm.body) == 0 {
		return true
	}
	peer := p.peer
	msg := buildInprocMsg(pm)
	if peer.accept != nil && !peer.accept(msg[0]) {
		return true
	}
	if peer.dropWhenFull && len(peer.inCh) == cap(peer.inCh) {
		return true // this writer is the only sender on inCh
	}
	select {
	case peer.inCh <- msg:
	case <-p.inprocLink.closed:
		return false
	case <-closeCh:
		// Lingering: wait until the peer makes room, unless it is closing too.
		select {
		case peer.inCh <- msg:
		case <-p.inprocLink.closed:
			return false
		case <-p.abort:
			return false
		case <-peer.socketCloseCh:
			return false
		}
	}
	select {
	case peer.inReady <- struct{}{}:
	default:
	}
	return true
}

// buildInprocMsg combines a pipeMsg's prefix and body into a single Message
// slice for direct delivery to the peer's inCh. When prefix is absent (PAIR,
// PUSH/PULL) the body is returned as-is with no allocation.
func buildInprocMsg(pm pipeMsg) Message {
	if len(pm.prefix) == 0 {
		return pm.body
	}
	total := len(pm.prefix) + len(pm.body)
	msg := make(Message, 0, total)
	msg = append(msg, pm.prefix...)
	msg = append(msg, pm.body...)
	return msg
}

// sendResult is the outcome of pipe.send.
type sendResult int

const (
	sendQueued    sendResult = iota
	sendRefused              // socket closing (Block) or queue full (Drop)
	sendPeerGone             // the connection ended; nothing will drain the queue
	sendCancelled            // cancel closed while waiting for queue space
	sendDropped              // queue full
)

// send enqueues pm for delivery according to the pipe's overflow policy.
// cancel only ends a wait: pm is queued if there is room, even if it is closed.
func (p *pipe) send(pm pipeMsg, closeCh, cancel <-chan struct{}) sendResult {
	res := p.trySend(pm, closeCh)
	if res != sendDropped || p.overflow == Drop {
		return res
	}
	select {
	case p.outCh <- pm:
		return sendQueued
	case <-closeCh:
		return sendRefused
	case <-p.done:
		return sendPeerGone
	case <-p.broken:
		return sendPeerGone
	case <-cancel:
		return sendCancelled
	}
}

// trySend is send without the wait: a full queue is sendDropped whatever the
// policy, and it is up to the caller whether the message is.
func (p *pipe) trySend(pm pipeMsg, closeCh <-chan struct{}) sendResult {
	select {
	case <-p.done:
		return sendPeerGone
	case <-p.broken:
		return sendPeerGone
	default:
	}
	if p.overflow != Drop {
		select {
		case <-closeCh:
			return sendRefused
		default:
		}
	}
	// Single-case selects are much cheaper than the wait in send.
	select {
	case p.outCh <- pm:
		return sendQueued
	default:
		return sendDropped
	}
}

func (p *pipe) hasRoom() bool { return len(p.outCh) < cap(p.outCh) }

// roomSignal tells senders that found every queue full that one has room again.
// It costs a writer one atomic load while nobody waits.
type roomSignal struct {
	waiting atomic.Int32
	mu      sync.Mutex
	ch      chan struct{}
}

// wait returns a channel that is closed when a message is next taken off a
// queue. The caller must have counted itself in waiting, and look at the queues
// once more before blocking.
func (r *roomSignal) wait() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ch == nil {
		r.ch = make(chan struct{})
	}
	return r.ch
}

func (r *roomSignal) freed() {
	if r == nil || r.waiting.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ch != nil {
		close(r.ch)
		r.ch = nil
	}
}

// pipeSet is a goroutine-safe set of active pipes.
type pipeSet struct {
	mu sync.Mutex

	// departed holds pipes whose connection has ended but whose inCh still has
	// messages for Recv. They are not sent to or routed to.
	departed    []*pipe
	nDeparted   atomic.Int32
	dropInbound bool // set by sockets that never receive from the set

	// While departed is not empty, Recv alternates between it and the live
	// pipes that were already there when its head left.
	seq          uint64
	departedTurn bool
	liveTurn     int
	readers      sync.WaitGroup // the readLoop of every pipe started

	// parked holds the send queues of endpoints that have no connection. They
	// are sent to only while no connected pipe can be.
	parked []*pipe

	// leaving holds the pipes that Recv has discarded and whose readLoop has not
	// dealt with the loss yet. close() still owns them.
	leaving []*pipe

	pipes []*pipe
	byID  map[string]*pipe // identity → pipe; O(1) lookup for ROUTER routing
	robin int
	// turn is where recvQueued looks first.
	turn  int
	added chan struct{}
	room  roomSignal

	// fastSingle is the sole pipe when exactly one peer is connected, nil otherwise.
	// Maintained under mu; read without mu for a lock-free singlePipe fast path.
	fastSingle atomic.Pointer[pipe]
}

func newPipeSet() *pipeSet {
	return &pipeSet{
		byID:  make(map[string]*pipe),
		added: make(chan struct{}),
	}
}

// recvQueued takes a queued message without waiting. It starts after the pipe it
// took from last, so that the pipes take turns. A closed queue is left to the
// caller's blocking wait.
func (ps *pipeSet) recvQueued() (Message, *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	n := len(ps.pipes)
	for i := range n {
		at := (ps.turn + i) % n
		p := ps.pipes[at]
		select {
		case msg, ok := <-p.inCh:
			if ok {
				ps.turn = at + 1
				return msg, p
			}
		default:
		}
	}
	return nil, nil
}

func (ps *pipeSet) add(p *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if p.ep != nil {
		ps.unpark(p.ep)
		if p.retain {
			p.ep.takeOver(p)
		} else {
			p.ep.outCh, p.ep.held = nil, nil
		}
		if p.immediate && p.ep.connected && mayTurnAway(p.conn) {
			p.confirm = true
			p.unconfirmed.Store(true)
		}
		p.ep.connected = true
	}
	p.room = &ps.room // before the writer starts
	ps.seq++
	p.joined = ps.seq
	ps.pipes = append(ps.pipes, p)
	ps.byID[string(p.identity)] = p
	if len(ps.pipes) == 1 {
		ps.fastSingle.Store(ps.pipes[0])
	} else {
		ps.fastSingle.Store(nil)
	}
	close(ps.added)
	ps.added = make(chan struct{})
}

func (ps *pipeSet) remove(p *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.removeLocked(p)
	ps.settled(p)
}

// discard removes a pipe that Recv has found dead, ahead of its readLoop, which
// may yet leave the reporting and the cleanup to close().
func (ps *pipeSet) discard(p *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.removeLocked(p) {
		ps.leaving = append(ps.leaving, p)
	}
}

// settled forgets a discarded pipe. ps.mu must be held.
func (ps *pipeSet) settled(p *pipe) {
	ps.leaving = slices.DeleteFunc(ps.leaving, func(q *pipe) bool { return q == p })
}

// retire removes a pipe whose connection has ended, keeping it readable while
// messages are queued on it.
func (ps *pipeSet) retire(p *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.settled(p)
	if ps.removeLocked(p) {
		ps.depart(p)
	}
}

// evict is retire for a pipe whose reader has yet to learn of the end. Until it
// does, a closing socket has to find the pipe.
func (ps *pipeSet) evict(p *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.removeLocked(p) {
		ps.leaving = append(ps.leaving, p)
		ps.depart(p)
	}
}

// depart keeps what is queued on a removed pipe for Recv. ps.mu must be held.
func (ps *pipeSet) depart(p *pipe) {
	if ps.dropInbound || len(p.inCh) == 0 {
		return
	}
	ps.seq++
	p.left = ps.seq
	ps.departed = append(ps.departed, p)
	ps.nDeparted.Store(int32(len(ps.departed)))
	// Wake a Recv that looked at departed before p was added to it.
	ps.changed()
}

// park sets up the entry that holds p's send queue until the next connection.
// It can be called more than once.
func (ps *pipeSet) park(p *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if p.handedOver {
		return
	}
	p.handedOver = true
	ps.parked = append(ps.parked, &pipe{
		ep: p.ep, parked: true, identity: p.identity, overflow: p.overflow,
		outCh: p.outCh, outReady: p.outReady, held: p.held,
		done: make(chan struct{}), broken: make(chan struct{}),
	})
	// Wake a Send that found nothing to send to before this.
	ps.changed()
}

// parkNew sets up the send queue of an endpoint that is yet to be connected.
func (ps *pipeSet) parkNew(ep *endpoint, hwm int, overflow OverflowPolicy) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ep.outCh, ep.outReady, ep.held = make(chan pipeMsg, hwm), make(chan struct{}, 1), &heldQueue{}
	ps.parked = append(ps.parked, &pipe{
		ep: ep, parked: true, overflow: overflow,
		outCh: ep.outCh, outReady: ep.outReady, held: ep.held,
		done: make(chan struct{}), broken: make(chan struct{}),
	})
	ps.changed()
}

// changed wakes those waiting for a change to the set. ps.mu must be held.
func (ps *pipeSet) changed() {
	close(ps.added)
	ps.added = make(chan struct{})
}

// wake is changed for callers that do not hold ps.mu.
func (ps *pipeSet) wake() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.changed()
}

// unpark drops the parked entry of ep, releasing the senders waiting on it.
// ps.mu must be held.
func (ps *pipeSet) unpark(ep *endpoint) {
	for i, q := range ps.parked {
		if q.ep == ep {
			ps.parked = append(ps.parked[:i], ps.parked[i+1:]...)
			close(q.done)
			return
		}
	}
}

// sendable returns the pipes a message could be queued on: the connected ones,
// or the parked ones if there is none.
func (ps *pipeSet) sendable() []*pipe {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	var live []*pipe
	for _, p := range ps.pipes {
		if !p.isBroken() && !p.unconfirmed.Load() {
			live = append(live, p)
		}
	}
	if live == nil {
		live = append(live, ps.parked...)
	}
	return live
}

// departedReadable reports whether a departed peer has left anything to read.
// A listed pipe can be empty: Recv may take its last message directly.
func (ps *pipeSet) departedReadable() bool {
	if ps.nDeparted.Load() == 0 {
		return false
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	for _, p := range ps.departed {
		if len(p.inCh) > 0 {
			return true
		}
	}
	return false
}

// recvDeparted takes the next message left by a departed peer. It returns a nil
// pipe if there is none.
func (ps *pipeSet) recvDeparted() (Message, *pipe) {
	if ps.nDeparted.Load() == 0 {
		return nil, nil
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	defer func() { ps.nDeparted.Store(int32(len(ps.departed))) }()
	for len(ps.departed) > 0 {
		p := ps.departed[0]
		if len(p.inCh) == 0 { // Recv has emptied it directly
			ps.departed = ps.departed[1:]
			continue
		}
		if !ps.departedTurn {
			if msg, q := ps.recvOlder(p.left); q != nil {
				ps.departedTurn = true
				return msg, q
			}
		}
		select {
		case msg, ok := <-p.inCh:
			// A concurrent Recv may have emptied the queue, which is closed.
			if !ok || len(p.inCh) == 0 {
				ps.departed = ps.departed[1:]
			}
			if ok {
				ps.departedTurn = false
				return msg, p
			}
		default:
			return nil, nil // taken by a concurrent Recv
		}
	}
	return nil, nil
}

// recvOlder takes a queued message from a live pipe that joined before the
// given moment, so that departed peers take turns with those that were already
// connected. It promises no order across a reconnect: a new connection made
// before the old one was seen to end is one of those, and as in libzmq the
// messages of the two can interleave. ps.mu must be held.
func (ps *pipeSet) recvOlder(than uint64) (Message, *pipe) {
	for i := range ps.pipes {
		at := (ps.liveTurn + i) % len(ps.pipes)
		p := ps.pipes[at]
		if p.joined >= than {
			continue
		}
		select {
		case msg, ok := <-p.inCh:
			if ok {
				ps.liveTurn = at + 1
				return msg, p
			}
		default:
		}
	}
	return nil, nil
}

// claim returns the pipes whose end a closing socket reports itself.
func (ps *pipeSet) claim() []*pipe {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	claimed := slices.Concat(ps.pipes, ps.leaving)
	for _, p := range claimed {
		p.claimed = true
	}
	return claimed
}

func (ps *pipeSet) isClaimed(p *pipe) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return p.claimed
}

// removeLocked takes p out of the live pipes and reports whether it was there.
func (ps *pipeSet) removeLocked(p *pipe) (found bool) {
	// A newer peer may have taken over the identity.
	if ps.byID[string(p.identity)] == p {
		delete(ps.byID, string(p.identity))
	}
	for i, q := range ps.pipes {
		if q == p {
			found = true
			ps.pipes = append(ps.pipes[:i], ps.pipes[i+1:]...)
			if i < ps.robin {
				ps.robin--
			}
			if ps.robin >= len(ps.pipes) {
				ps.robin = 0
			}
			break
		}
	}
	if len(ps.pipes) == 1 {
		ps.fastSingle.Store(ps.pipes[0])
	} else {
		ps.fastSingle.Store(nil)
	}
	return found
}

// next returns the next pipe in round-robin order that has room in its queue,
// or if all are full the next one; nil if empty. Parked queues are considered
// only while no pipe is connected.
func (ps *pipeSet) next() *pipe {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if p := ps.pick(ps.pipes); p != nil {
		return p
	}
	return ps.pick(ps.parked)
}

// pick is next over one list of pipes. ps.mu must be held.
func (ps *pipeSet) pick(pipes []*pipe) *pipe {
	var full *pipe
	after := 0
	for i := range pipes {
		at := (ps.robin + i) % len(pipes)
		p := pipes[at]
		switch {
		case p.isBroken() || p.unconfirmed.Load():
		case p.hasRoom():
			ps.robin = at + 1
			return p
		case full == nil:
			full, after = p, at+1
		}
	}
	if full != nil {
		ps.robin = after
	}
	return full
}

// holder returns the pipe that p would take an identity from: a live connection
// or the queue kept for a lost one, other than at p's own endpoint.
func (ps *pipeSet) holder(id []byte, ep *endpoint) *pipe {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if q := ps.byID[string(id)]; q != nil && (!q.isBroken() || q.moving()) && (ep == nil || q.ep != ep) {
		return q
	}
	for _, q := range ps.parked {
		if string(q.identity) == string(id) && (ep == nil || q.ep != ep) {
			return q
		}
	}
	return nil
}

// byIdentity returns the pipe with the given identity; nil if there is none to
// send to.
func (ps *pipeSet) byIdentity(id []byte) *pipe {
	p, _ := ps.route(id)
	return p
}

// route is byIdentity that also reports that the route is on its way from a
// lost connection to the queue kept for it: the set changes when it is there.
func (ps *pipeSet) route(id []byte) (_ *pipe, moving bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if p := ps.byID[string(id)]; p != nil {
		if !p.isBroken() {
			if p.unconfirmed.Load() {
				return nil, false // not connected yet
			}
			return p, false
		}
		moving = p.moving()
	}
	for _, p := range ps.parked {
		if string(p.identity) == string(id) {
			return p, false
		}
	}
	return nil, moving
}

// moving reports that a broken pipe's queue has yet to be parked. pipeSet.mu
// must be held.
func (p *pipe) moving() bool { return p.retain && !p.handedOver && p.isBroken() }

// all returns a snapshot of all current pipes.
func (ps *pipeSet) all() []*pipe {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	snap := make([]*pipe, len(ps.pipes))
	copy(snap, ps.pipes)
	return snap
}

// currentAdded returns the current added-notification channel.
func (ps *pipeSet) currentAdded() chan struct{} {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.added
}

func (ps *pipeSet) len() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.pipes)
}

// singlePipe returns the sole connected pipe when exactly one peer is active,
// nil otherwise. Used by recvAny as a reflect-free fast path.
// Lock-free: reads the fastSingle atomic maintained by add/remove.
func (ps *pipeSet) singlePipe() *pipe {
	return ps.fastSingle.Load()
}

// twoPipes returns both pipes when exactly two peers are active, nil otherwise.
// Used by recvAny as a reflect-free fast path.
func (ps *pipeSet) twoPipes() (*pipe, *pipe) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if len(ps.pipes) == 2 {
		return ps.pipes[0], ps.pipes[1]
	}
	return nil, nil
}

// peerIdentity extracts the peer's identity from handshake metadata or
// generates a random 5-byte identity. meta is wire.Metadata from
// conn.Conn.PeerMetadata(); its Get method performs case-insensitive lookup.
func peerIdentity(meta wire.Metadata) []byte {
	if id, ok := meta.Get("Identity"); ok && len(id) > 0 {
		return append([]byte(nil), id...) // owned copy
	}
	return randomIdentity()
}

// randomIdentity generates a 5-byte random identity using crypto/rand.
func randomIdentity() []byte {
	id := make([]byte, 5)
	if _, err := rand.Read(id); err != nil {
		panic("zmq4: crypto/rand failure: " + err.Error())
	}
	return id
}

// sendFrames writes prefix then body to c as a single ZMTP message, holding
// the write lock exactly once for the entire multi-frame payload.
func sendFrames(c *conn.Conn, prefix [][]byte, body Message) error {
	return c.WriteMsg(prefix, body)
}
