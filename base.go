package zmq4

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/transport"
	"github.com/tomi77/zmq4/internal/transport/inproc"
	"github.com/tomi77/zmq4/internal/wire"
	zmqzap "github.com/tomi77/zmq4/zap"
)

// linkOrStorePipe settles how p moves its messages: directly to the peer's
// pipe over inproc, if the other end brings one, and over the connection
// otherwise. Must be called before p.start().
func linkOrStorePipe(c *conn.Conn, p *pipe) {
	end, ok := c.Transport().(inproc.End)
	if !ok {
		p.markNonInproc()
		return
	}
	p.meeting = end
	end.Arrive(p)
}

// declineInproc is for connections that are kept but get no *pipe. Closing a
// connection declines by itself.
func declineInproc(c *conn.Conn) {
	if end, ok := c.Transport().(inproc.End); ok {
		end.Arrive(nil)
	}
}

// boundZAP is a ZAP caller that gives up with the handshake it works for.
type boundZAP struct {
	ctx    context.Context
	caller interface {
		AuthenticateContext(ctx context.Context, domain, address, identity, mechanism string, credentials [][]byte) (string, string, wire.Metadata, error)
	}
}

func (b boundZAP) Authenticate(domain, address, identity, mechanism string, credentials [][]byte) (string, string, wire.Metadata, error) {
	return b.caller.AuthenticateContext(b.ctx, domain, address, identity, mechanism, credentials)
}

func zapWithin(ctx context.Context, caller security.ZAPCaller) security.ZAPCaller {
	if c, ok := caller.(*zmqzap.Client); ok {
		return boundZAP{ctx: ctx, caller: c}
	}
	return caller
}

// compatiblePeers maps local socket type to allowed peer socket types.
var compatiblePeers = map[string]map[string]bool{
	"REQ":    {"REP": true, "ROUTER": true},
	"REP":    {"REQ": true, "DEALER": true},
	"DEALER": {"REP": true, "ROUTER": true, "DEALER": true},
	"ROUTER": {"REQ": true, "DEALER": true, "ROUTER": true},
	"PUB":    {"SUB": true, "XSUB": true},
	"SUB":    {"PUB": true, "XPUB": true},
	"XPUB":   {"SUB": true, "XSUB": true},
	"XSUB":   {"PUB": true, "XPUB": true},
	"PUSH":   {"PULL": true},
	"PULL":   {"PUSH": true},
	"PAIR":   {"PAIR": true},
}

// socketBase holds shared goroutine and lifecycle machinery for all socket
// types. Concrete types embed socketBase.
type socketBase struct {
	cfg       *socketConfig
	pipes     *pipeSet
	closeCh   chan struct{}
	closeOnce sync.Once
	// abortCh is closed when a closing socket gives up on unsent messages.
	abortCh   chan struct{}
	abortOnce sync.Once
	// wg tracks acceptor, handshake and Connect goroutines. closeCh is closed
	// with closeMu held, and wg is added to from outside them only with it held
	// and closeCh open, so nothing starts once close is waiting.
	wg          sync.WaitGroup
	closeMu     sync.Mutex
	listeners   []net.Listener
	listenersMu sync.Mutex
	// boundTo is what LastEndpoint returns; guarded by listenersMu.
	boundTo string

	// dialling says that a PAIR is dialling a peer it has not reached yet.
	dialling atomic.Bool

	// monitor is nil without WithMonitor.
	monitor *monitor

	// postHandshake, when non-nil, is called by addConn instead of the
	// default newPipe path. The compatibility check always runs first.
	// Used by PUB/XPUB (pubPipe creation) and SUB/XSUB (subscription replay).
	postHandshake func(c *conn.Conn, ep *endpoint) (link, error)

	// For Poller, on sockets whose traffic bypasses pipes: publishers are always
	// writable, and XPUB reads from inbox, signalling inboxReady.
	neverBlocks bool
	inbox       chan Message
	inboxReady  chan struct{}

	// retain says that the send queue of an outgoing connection outlives it.
	retain bool
	// replyPipe, if set, returns the only pipe Recv reads from, or nil.
	replyPipe func() *pipe
	// forget, if set, drops what the socket type keeps for an endpoint that is
	// given up.
	forget func(*endpoint)
	// readable, if set, tells a Poller whether Recv has something to return, on
	// a socket where a queued message does not have to be that.
	readable func() bool

	// uniqueIdentity says that peers are addressed by identity, so no two may
	// share one. identityMu makes checking and adding a peer one step.
	uniqueIdentity bool
	identityMu     sync.Mutex

	// managers counts the goroutines that keep endpoints connected.
	managersMu sync.Mutex
	managers   sync.WaitGroup

	// closeFn, when non-nil, is called inside close() before waiting for
	// goroutines. Used by PUB/XPUB to close pubPipes and wait for their wg.
	closeFn func()
	// inbound, if set, says what a new pipe does with what it receives. Sockets
	// that do not read every peer use it: a reader that waits for room in a
	// queue never learns that its peer has left.
	inbound func(*pipe)
}

func newSocketBase(cfg *socketConfig) socketBase {
	return socketBase{
		cfg:     cfg,
		monitor: openMonitor(cfg.monitorCh),
		pipes:   newPipeSet(),
		closeCh: make(chan struct{}),
		abortCh: make(chan struct{}),
	}
}

// emit sends ev to the monitor channel, if there is one that is still open.
// Non-blocking: events are silently dropped when the channel is full.
func (sb *socketBase) emit(ev SocketEvent) {
	sb.monitor.send(ev)
}

// bind opens a listener on endpoint and launches a background acceptor
// goroutine. Non-blocking after the listener is established.
func (sb *socketBase) bind(ctx context.Context, endpoint, socketType string) error {
	// Held across Listen: a listener on a closed socket would take in the
	// inproc dials that are waiting for its name.
	sb.closeMu.Lock()
	defer sb.closeMu.Unlock()
	if sb.closed() {
		return ErrClosed
	}
	if err := sb.cfg.checkServer(socketType); err != nil {
		sb.emit(SocketEvent{Type: EventBindFailed, Endpoint: endpoint, Err: err})
		return err
	}
	ln, err := transport.Listen(ctx, endpoint)
	if err != nil {
		sb.emit(SocketEvent{Type: EventBindFailed, Endpoint: endpoint, Err: err})
		return err
	}
	bound := endpoint
	if scheme, _, _ := transport.ParseEndpoint(endpoint); scheme == "tcp" {
		bound = "tcp://" + ln.Addr().String() // the port that "*" or 0 stood for
	}
	sb.listenersMu.Lock()
	sb.listeners = append(sb.listeners, ln)
	sb.boundTo = bound
	sb.listenersMu.Unlock()
	// Last, so that whoever hears of the listener can ask for its endpoint.
	sb.emit(SocketEvent{Type: EventListening, Endpoint: endpoint})
	sb.wg.Add(1)
	go sb.acceptLoop(ln, socketType)
	return nil
}

// The delay before Accept is tried again after a failure, doubling up to the
// maximum for as long as it goes on failing.
const (
	acceptRetryMin = 5 * time.Millisecond
	acceptRetryMax = time.Second
)

func (sb *socketBase) acceptLoop(ln net.Listener, socketType string) {
	defer sb.wg.Done()
	defer ln.Close()
	var delay time.Duration
	for {
		raw, err := ln.Accept()
		if err != nil {
			select {
			case <-sb.closeCh:
				// Normal shutdown — listener was closed by close(); no event.
				return
			default:
			}
			sb.emit(SocketEvent{Type: EventAcceptFailed, Endpoint: ln.Addr().String(), Err: err})
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// Anything else, such as running out of descriptors, may pass.
			delay = min(max(2*delay, acceptRetryMin), acceptRetryMax)
			select {
			case <-time.After(delay):
				continue
			case <-sb.closeCh:
				return
			}
		}
		delay = 0
		sb.wg.Add(1)
		go sb.doServerHandshake(raw, socketType)
	}
}

func (sb *socketBase) doServerHandshake(raw net.Conn, socketType string) {
	defer sb.wg.Done()
	hsCtx, cancel := context.WithTimeout(context.Background(), sb.cfg.handshakeTimeout)
	defer cancel()
	// Close does not wait for a peer, or a handler, that takes its time.
	go func() {
		select {
		case <-sb.closeCh:
			cancel()
		case <-hsCtx.Done():
		}
	}()

	addr := raw.RemoteAddr().String()
	sb.emit(SocketEvent{Type: EventAccepted, Endpoint: addr})

	mech, err := sb.cfg.serverMechFactory(socketType)
	if err != nil {
		sb.emit(SocketEvent{Type: EventHandshakeFailed, Endpoint: addr, Err: err})
		raw.Close()
		return
	}
	if sb.cfg.zapCaller != nil {
		if zc, ok := mech.(security.ZAPConfigurer); ok {
			zc.ConfigureZAP(zapWithin(hsCtx, sb.cfg.zapCaller), sb.cfg.zapDomain)
		}
	}
	if pas, ok := mech.(security.PeerAddrSetter); ok {
		pas.SetPeerAddr(addr)
	}
	c, err := conn.ServerHandshake(hsCtx, raw, mech, sb.cfg.connOptions()...)
	if err != nil {
		sb.emit(SocketEvent{Type: EventHandshakeFailed, Endpoint: addr, Err: err})
		return // raw already closed by F4 on handshake failure
	}
	sb.emit(SocketEvent{Type: EventHandshakeSucceeded, Endpoint: addr, UserID: c.UserID()})
	sb.admit(c, socketType, nil) //nolint:errcheck // reported to the monitor
}

// admit adds the connection that the handshake made. One that is turned away is
// reported and closed.
func (sb *socketBase) admit(c *conn.Conn, socketType string, ep *endpoint) (link, error) {
	l, err := sb.addConn(c, socketType, ep)
	if err != nil {
		sb.emit(SocketEvent{Type: EventDisconnected, Endpoint: c.RemoteAddr().String(), Err: err})
		c.Close()
	}
	return l, err
}

// connect dials endpoint, runs the ZMTP handshake, and adds the resulting
// pipe. Blocking — returns after handshake succeeds or fails, unless
// [WithConnectRetry] leaves the dialling to the background. A connection made
// this way is re-established when it is lost.
func (sb *socketBase) connect(ctx context.Context, endpoint, socketType string) error {
	sb.closeMu.Lock()
	if sb.closed() {
		sb.closeMu.Unlock()
		return ErrClosed
	}
	// close waits for us, so a pipe we add is one it gets to close.
	sb.wg.Add(1)
	sb.closeMu.Unlock()
	defer sb.wg.Done()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-sb.closeCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	if sb.cfg.connectRetry {
		if ep := sb.newEndpoint(endpoint, socketType); ep != nil {
			return sb.connectInBackground(ctx, ep)
		}
	}

	c, err := sb.dial(ctx, endpoint, socketType)
	if sb.closed() {
		if err == nil {
			// The handshake was reported, so the end has to be too.
			sb.emit(SocketEvent{Type: EventClosed, Endpoint: c.RemoteAddr().String()})
			c.Close()
		}
		return ErrClosed
	}
	if err != nil {
		return err
	}
	ep := sb.newEndpoint(endpoint, socketType)
	l, err := sb.admit(c, socketType, ep)
	if err != nil {
		return err
	}
	if ep != nil {
		sb.manage(ep, l, false)
	}
	return nil
}

// connectInBackground is connect for [WithConnectRetry]: it returns what no
// later attempt could get right, and leaves the dialling to the manager.
func (sb *socketBase) connectInBackground(ctx context.Context, ep *endpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := transport.CheckDial(ep.addr); err != nil {
		return err
	}
	mech, err := sb.cfg.clientMechFactory(ep.socketType)
	if err != nil {
		return err
	}
	security.Wipe(mech)
	if ep.socketType == "PAIR" {
		// Its one place is taken from now on, until there is a connection to
		// show for it or the peer refuses.
		if !sb.dialling.CompareAndSwap(false, true) {
			return ErrPairAlreadyConnected
		}
		ep.claims = true
	}
	// No caller saw this connection being made, so with WithImmediate it has to
	// be confirmed like one that was re-established.
	ep.connected = true
	// These send queues can be set up before the peer is known. Not ROUTER's,
	// which is found by the identity of the peer, nor a publisher's.
	switch ep.socketType {
	case "DEALER", "PUSH", "PAIR":
		if !sb.cfg.immediate {
			sb.pipes.parkNew(ep, sb.cfg.sndHWM, sb.cfg.sndOverflow)
		}
	}
	sb.manage(ep, link{}, true)
	if sb.closed() { // manage did nothing if so
		return ErrClosed
	}
	return nil
}

// dial connects to endpoint and runs the handshake.
func (sb *socketBase) dial(ctx context.Context, endpoint, socketType string) (*conn.Conn, error) {
	raw, err := transport.Dial(ctx, endpoint)
	if err != nil {
		sb.emit(SocketEvent{Type: EventConnectFailed, Endpoint: endpoint, Err: err})
		return nil, err
	}
	sb.emit(SocketEvent{Type: EventConnected, Endpoint: endpoint})
	hsCtx, cancel := context.WithTimeout(ctx, sb.cfg.handshakeTimeout)
	defer cancel()

	mech, err := sb.cfg.clientMechFactory(socketType)
	if err != nil {
		sb.emit(SocketEvent{Type: EventHandshakeFailed, Endpoint: endpoint, Err: err})
		raw.Close()
		return nil, err
	}
	c, err := conn.ClientHandshake(hsCtx, raw, mech, sb.cfg.connOptions()...)
	if err != nil {
		sb.emit(SocketEvent{Type: EventHandshakeFailed, Endpoint: endpoint, Err: err})
		return nil, err
	}
	sb.emit(SocketEvent{Type: EventHandshakeSucceeded, Endpoint: endpoint})
	return c, nil
}

// addConn validates socket-type compatibility, creates a pipe, and starts it.
func (sb *socketBase) addConn(c *conn.Conn, localSocketType string, ep *endpoint) (link, error) {
	meta := c.PeerMetadata()
	// Look up Socket-Type in wire.Metadata (a slice of MetadataProperty).
	// Use the Get method for case-insensitive lookup.
	peerTypeBytes, _ := meta.Get("Socket-Type")
	peerType := string(peerTypeBytes)
	if peerType != "" {
		allowed := compatiblePeers[localSocketType]
		if !allowed[peerType] {
			return link{}, ErrIncompatiblePeer
		}
	}
	if sb.postHandshake != nil {
		return sb.postHandshake(c, ep)
	}
	identity := peerIdentity(meta)
	p := newPipe(c, identity, sb.cfg.sndHWM, sb.cfg.rcvHWM, sb.cfg.sndOverflow)
	sb.adopt(p)
	sb.attach(p, c, ep)
	if sb.inbound != nil {
		sb.inbound(p)
	}
	if sb.uniqueIdentity {
		// Held until p is in the set, so that two peers cannot both claim it.
		sb.identityMu.Lock()
		defer sb.identityMu.Unlock()
		if q := sb.pipes.holder(identity, ep); q != nil {
			if !sb.cfg.routerHandover {
				return link{}, ErrDuplicateIdentity
			}
			if !q.parked {
				defer q.drop()
			}
		}
	}
	linkOrStorePipe(c, p)
	sb.pipes.add(p)
	p.start(sb.pipes, sb.closeCh)
	return p.link(), nil
}

// attach ties p to the endpoint it belongs to, if any. Must be called before p
// is added to the pipe set.
func (sb *socketBase) attach(p *pipe, c *conn.Conn, ep *endpoint) {
	if ep == nil {
		return
	}
	p.ep = ep
	p.retain = sb.retains(c)
	p.immediate = sb.cfg.immediate
	p.confirmWithin = sb.cfg.handshakeTimeout
}

// retains reports whether the send queue towards c's peer should outlive the
// connection. A reply left for a REQ peer could answer its next request.
func (sb *socketBase) retains(c *conn.Conn) bool {
	peerType, _ := c.PeerMetadata().Get("Socket-Type")
	return sb.retain && !sb.cfg.immediate && string(peerType) != "REQ"
}

func (p *pipe) link() link {
	return link{ended: p.done, writerDone: p.writerDone}
}

// adopt ties p to the socket's shutdown signals. Must be called before start.
func (sb *socketBase) adopt(p *pipe) {
	p.socketCloseCh = sb.closeCh
	p.abort = sb.abortCh
	if sb.cfg.monitorCh != nil {
		p.onDisconnect = sb.emitDisconnected
	}
}

func (sb *socketBase) emitDisconnected(addr string) {
	sb.emit(SocketEvent{Type: EventDisconnected, Endpoint: addr})
}

func (sb *socketBase) abort() {
	sb.abortOnce.Do(func() { close(sb.abortCh) })
}

// awaitWriter waits until a writer has returned or the socket stops lingering.
func (sb *socketBase) awaitWriter(done <-chan struct{}) {
	select {
	case <-done:
	case <-sb.abortCh:
	}
}

// close stops all acceptors and reader goroutines, waits for them to exit.
// Idempotent.
func (sb *socketBase) close() {
	sb.closeOnce.Do(func() {
		if sb.cfg.linger == 0 {
			sb.abort()
		}
		sb.closeMu.Lock()
		close(sb.closeCh)
		sb.closeMu.Unlock()
		if sb.cfg.linger > 0 {
			defer time.AfterFunc(sb.cfg.linger, sb.abort).Stop()
		}
		sb.listenersMu.Lock()
		for _, ln := range sb.listeners {
			ln.Close()
		}
		sb.listenersMu.Unlock()
		// Wait for all acceptor, handshake and Connect goroutines to finish. After
		// this point no new pipes will be added to the pipeSet, so the
		// snapshot below is authoritative. ReadLoops are not tracked by sb.wg
		// and are still blocked on ReadFrame — the pipes remain in pipeSet.
		sb.wg.Wait()
		// Endpoints that still have something to send go on reconnecting for as
		// long as the socket lingers, and may add pipes until they are done.
		// manage checks closeCh under this lock, so none starts after this.
		sb.managersMu.Lock()
		sb.managers.Wait()
		sb.managersMu.Unlock()
		if sb.closeFn != nil {
			sb.closeFn()
		}
		// Snapshot all live pipes. Emit EventClosed for each before closing
		// the connection so the remote address is still valid.
		// Inproc readLoop does NOT call ps.remove on the closeCh path (it lets
		// close() own cleanup), so inproc pipes are guaranteed to be here.
		closing := sb.pipes.claim()
		// Let the writers flush their queues; they share one linger deadline.
		for _, p := range closing {
			sb.awaitWriter(p.writerDone)
		}
		sb.abort()
		for _, p := range closing {
			if p.conn != nil { // conn is nil in test-only pipes created without a real connection
				sb.emit(SocketEvent{Type: EventClosed, Endpoint: p.conn.RemoteAddr().String()})
				p.conn.Close()
			}
		}
		// Wait for every snapshotted pipe's reader goroutine to exit.
		for _, p := range closing {
			p.wg.Wait()
		}
		// A pipe that was lost while lingering is not among them, and its reader
		// may still have to report it.
		sb.pipes.readers.Wait()
		sb.monitor.close()
	})
}

// recvAny fair-queues across all pipes. For the common single-peer case it
// uses a plain select to avoid reflect.Select overhead and slice allocation.
func (sb *socketBase) recvAny(ctx context.Context) (Message, *pipe, error) {
	if sb.closed() {
		return nil, nil, ErrClosed
	}
	for {
		// Every wait below also watches added, so a peer that connects while we
		// are blocked is picked up. It is read before the pipes are looked at:
		// an add() in between closes the channel we hold, so none is missed.
		added := sb.pipes.currentAdded()

		if msg, p := sb.pipes.recvDeparted(); p != nil {
			return msg, p, nil
		}

		// Fast path: exactly one connected pipe — direct channel receive,
		// no reflect.Select and no snapshot allocation.
		if p := sb.pipes.singlePipe(); p != nil {
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-sb.closeCh:
				return nil, nil, ErrClosed
			case <-added:
				continue
			case msg, ok := <-p.inCh:
				if ok {
					return msg, p, nil
				}
				// Pipe died. Proactively remove to avoid busy-loop in the
				// inproc case where readLoop's ps.remove may lag behind inCh
				// closure due to goroutine scheduling.
				sb.pipes.discard(p)
				continue
			}
		}

		// Two-pipe fast path: static 5-case select, no reflect.Select and no
		// snapshot allocation.
		if p1, p2 := sb.pipes.twoPipes(); p1 != nil {
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-sb.closeCh:
				return nil, nil, ErrClosed
			case <-added:
				continue
			case msg, ok := <-p1.inCh:
				if ok {
					return msg, p1, nil
				}
				sb.pipes.discard(p1)
				continue
			case msg, ok := <-p2.inCh:
				if ok {
					return msg, p2, nil
				}
				sb.pipes.discard(p2)
				continue
			}
		}

		// General path: 0 or ≥3 pipes. What is queued already is taken without
		// building the select below, which costs allocations for every pipe.
		if ctx.Err() == nil && !sb.closed() {
			if msg, p := sb.pipes.recvQueued(); p != nil {
				return msg, p, nil
			}
		}
		pipes := sb.pipes.all()
		if len(pipes) == 0 {
			select {
			case <-added:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-sb.closeCh:
				return nil, nil, ErrClosed
			}
			continue
		}
		msg, p, err := recvFromPipes(ctx, pipes, sb.closeCh, added)
		if err != nil {
			return nil, nil, err
		}
		if p == nil {
			continue // a peer joined; take a new snapshot
		}
		if msg == nil {
			// Dead pipe — proactively remove in case readLoop's ps.remove
			// hasn't fired yet (inproc scheduling window).
			sb.pipes.discard(p)
			continue
		}
		return msg, p, nil
	}
}

// recvFromPipes fair-queues across a snapshot of pipes using reflect.Select.
// It returns a nil pipe and no error when added is closed.
func recvFromPipes(ctx context.Context, pipes []*pipe, closeCh, added <-chan struct{}) (Message, *pipe, error) {
	cases := make([]reflect.SelectCase, 3+len(pipes))
	// ctx.Done() returns nil for context.Background(); a nil channel in
	// reflect.Select blocks forever, which is the correct behavior.
	cases[0] = reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())}
	cases[1] = reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(closeCh)}
	cases[2] = reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(added)}
	for i, p := range pipes {
		cases[3+i] = reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(p.inCh)}
	}
	chosen, recv, ok := reflect.Select(cases)
	switch chosen {
	case 0:
		return nil, nil, ctx.Err()
	case 1:
		return nil, nil, ErrClosed
	case 2:
		return nil, nil, nil
	default:
		p := pipes[chosen-3]
		if !ok {
			return nil, p, nil // dead pipe — caller retries
		}
		return recv.Interface().(Message), p, nil
	}
}

// sendToAny queues pm on the next peer that has room for it, and waits while
// none does, for any of them. Under the Drop policy it drops pm instead. before,
// if non-nil, runs on each pipe tried.
func (sb *socketBase) sendToAny(ctx context.Context, pm pipeMsg, before func(*pipe)) (*pipe, error) {
	if sb.closed() {
		return nil, ErrClosed
	}
	signal := &sb.pipes.room
	var room <-chan struct{} // non-nil once every peer was found full
	counted := false
	defer func() {
		if counted {
			signal.waiting.Add(-1)
		}
	}()
	for {
		// Read the notification channel before next() so any concurrent add()
		// between here and next() closes the channel we wait on.
		added := sb.pipes.currentAdded()
		p := sb.pipes.next()
		if p != nil {
			if before != nil {
				before(p)
			}
			switch p.trySend(pm, sb.closeCh) {
			case sendQueued:
				return p, nil
			case sendRefused:
				return nil, ErrClosed
			case sendPeerGone:
				continue
			}
			if p.overflow == Drop {
				return p, nil
			}
			// With nowhere else to go, wait on its queue: that is much cheaper
			// than being told of room.
			if sb.pipes.singlePipe() == p {
				select {
				case p.outCh <- pm:
					return p, nil
				case <-p.done:
				case <-p.broken:
				case <-added:
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-sb.closeCh:
					return nil, ErrClosed
				}
				continue
			}
			if room == nil {
				// Look once more now that the writers know we are waiting.
				if !counted {
					signal.waiting.Add(1)
					counted = true
				}
				room = signal.wait()
				continue
			}
		}
		select {
		case <-room:
			room = nil
		case <-added:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-sb.closeCh:
			return nil, ErrClosed
		}
	}
}
