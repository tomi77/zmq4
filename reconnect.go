package zmq4

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/tomi77/zmq4/internal/conn"
)

const (
	defaultReconnectMin = 100 * time.Millisecond
	defaultReconnectMax = 30 * time.Second

	// stableFactor times the initial delay is how long a connection has to last
	// for the next retry to start from the initial delay again. Without it, a
	// peer that drops us right after the handshake would be dialled for ever at
	// the fastest rate.
	stableFactor = 10
)

// endpoint is a successful Connect that is kept connected.
type endpoint struct {
	addr       string
	socketType string
	// connected says that a connection here is not the one a Connect call waited
	// for; guarded like outCh.
	connected bool

	// claims says that the endpoint holds socketBase.dialling. Only its manager
	// uses it once it runs.
	claims bool

	// What one connection hands to the next on sockets that retain their send
	// queue. For pipes these are guarded by the pipeSet's lock.
	outCh    chan pipeMsg
	outReady chan struct{}
	held     *heldQueue
	identity []byte // the peer's identity on the last connection
	explicit bool   // whether the peer chose it

	// The same for a publisher: its queue and what it is filtered by.
	pubOut    chan Message
	pubHeld   *heldQueue
	pubFilter *topicFilter
}

// link is one connection of an endpoint. Both fields are nil if there is
// nothing to watch.
type link struct {
	ended      <-chan struct{} // the connection is gone
	writerDone <-chan struct{} // nothing is writing from the queue any more
}

// newEndpoint returns nil if addr is not to be reconnected. A dial to an unbound
// inproc name waits, and could pair with an unrelated later Bind.
func (sb *socketBase) newEndpoint(addr, socketType string) *endpoint {
	if sb.cfg.reconnectMin == 0 || strings.HasPrefix(addr, "inproc://") {
		return nil
	}
	return &endpoint{addr: addr, socketType: socketType}
}

// manage starts keeping ep connected, unless the socket is closing. With
// dialFirst there is no connection yet, and l is empty.
func (sb *socketBase) manage(ep *endpoint, l link, dialFirst bool) {
	sb.managersMu.Lock()
	defer sb.managersMu.Unlock()
	select {
	case <-sb.closeCh:
		return
	default:
	}
	sb.managers.Add(1)
	go sb.keepConnected(ep, l, dialFirst)
}

// queued reports whether ep holds messages that are still to be sent.
func (sb *socketBase) queued(ep *endpoint) bool {
	sb.pipes.mu.Lock()
	defer sb.pipes.mu.Unlock()
	return len(ep.outCh) > 0 || len(ep.pubOut) > 0 ||
		ep.held != nil && ep.held.len() > 0 || ep.pubHeld != nil && ep.pubHeld.len() > 0
}

// keepConnected dials ep again each time its connection is lost, and at once
// with dialFirst. While the
// socket is closing it goes on only as long as something is queued and the
// socket lingers.
func (sb *socketBase) keepConnected(ep *endpoint, l link, dialFirst bool) {
	defer sb.managers.Done()
	min, max := sb.cfg.reconnectMin, sb.cfg.reconnectMax
	delay := min
	since := time.Now()
	for {
		if !dialFirst {
			if !sb.awaitLoss(ep, l) {
				return
			}
			if time.Since(since) >= stableFactor*min {
				delay = min
			}
		}
		for {
			var wait time.Duration
			if dialFirst {
				dialFirst = false
			} else {
				wait, delay = delay, nextDelay(delay, max)
			}
			if !sb.pause(ep, wait) {
				return
			}
			var err error
			if l, err = sb.redial(ep); err == nil {
				sb.unclaim(ep)
				break
			}
			if errors.Is(err, conn.ErrPeerRefused) {
				sb.abandon(ep)
				return
			}
		}
		since = time.Now()
	}
}

// abandon drops what was kept for a connection that will not be made again, and
// releases whoever waits to queue on it.
func (sb *socketBase) abandon(ep *endpoint) {
	sb.unclaim(ep)
	sb.pipes.mu.Lock()
	sb.pipes.unpark(ep)
	sb.pipes.changed()
	sb.pipes.mu.Unlock()
	if sb.forget != nil {
		sb.forget(ep)
	}
}

func (sb *socketBase) unclaim(ep *endpoint) {
	if ep.claims {
		ep.claims = false
		sb.dialling.Store(false)
	}
}

func nextDelay(d, max time.Duration) time.Duration {
	if d >= max/2 {
		return max
	}
	return 2 * d
}

// awaitLoss waits for the connection to be gone, with its writer. It reports
// false if there is no reason to dial again.
func (sb *socketBase) awaitLoss(ep *endpoint, l link) bool {
	select {
	case <-l.ended:
	case <-sb.closeCh:
		// The connection flushes its queue. If that fails, what is left needs
		// a new one.
		select {
		case <-l.writerDone:
		case <-sb.abortCh:
			return false
		}
		return sb.queued(ep)
	}
	select {
	case <-l.writerDone:
		return true
	case <-sb.abortCh:
		return false
	}
}

// pause waits before the next attempt, and reports whether to make it.
func (sb *socketBase) pause(ep *endpoint, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-sb.closeCh:
		if !sb.queued(ep) {
			return false
		}
		select {
		case <-t.C:
		case <-sb.abortCh:
			return false
		}
	case <-t.C:
	}
	select {
	case <-sb.abortCh:
		return false
	default:
		return true
	}
}

// redial makes one attempt. It is cut short when the socket stops lingering, or
// closes with nothing to send.
func (sb *socketBase) redial(ep *endpoint) (link, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sb.cfg.handshakeTimeout)
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-sb.closeCh:
			if sb.queued(ep) {
				select {
				case <-sb.abortCh:
				case <-done:
				}
			}
			cancel()
		case <-done:
		}
	}()

	c, err := sb.dial(ctx, ep.addr, ep.socketType)
	if err != nil {
		return link{}, err
	}
	return sb.admit(c, ep.socketType, ep)
}

// mayTurnAway reports whether c's peer can reject a connection after the
// handshake, so that what is written to it is lost until it has answered.
func mayTurnAway(c *conn.Conn) bool {
	peerType, _ := c.PeerMetadata().Get("Socket-Type")
	return string(peerType) == "ROUTER" || string(peerType) == "PAIR"
}

// takeOver hands p what the endpoint kept from its previous connection, and
// records what to keep from this one. The pipeSet's lock must be held.
func (ep *endpoint) takeOver(p *pipe) {
	// On a reconnect, a ROUTER or PAIR may still hold the connection it lost.
	if ep.outCh != nil && p.retain {
		p.confirm = mayTurnAway(p.conn)
	}
	id, explicit := p.conn.PeerMetadata().Get("Identity")
	explicit = explicit && len(id) > 0
	switch {
	case ep.outCh == nil:
	case ep.socketType != "ROUTER":
		p.outCh, p.outReady, p.held = ep.outCh, ep.outReady, ep.held
	case explicit == ep.explicit && (!explicit || string(id) == string(ep.identity)):
		p.outCh, p.outReady, p.held = ep.outCh, ep.outReady, ep.held
		p.identity = ep.identity
	}
	// Otherwise ROUTER finds another peer at this address: the queue was routed
	// to the old one.
	ep.outCh, ep.outReady, ep.held = p.outCh, p.outReady, p.held
	ep.identity, ep.explicit = p.identity, explicit
}
