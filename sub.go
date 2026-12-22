package zmq4

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/tomi77/zmq4/internal/conn"
)

// subState tracks active subscriptions with reference counts.
type subState struct {
	// sendMu keeps subscription changes in order on the way to the peers. It
	// may be held while a peer's queue is full.
	sendMu sync.Mutex

	// mu guards subs, and makes a snapshot of them and the registration of a
	// new pipe one step: every change reaches a pipe exactly once, either in
	// its replay or through its queue.
	mu   sync.Mutex
	subs map[string]int // topic → ref count; "" = subscribe-all

	// topics is the keys of subs, for reading without the lock.
	topics atomic.Pointer[[]string]
}

// matches reports whether topic starts with a subscribed prefix.
func (ss *subState) matches(topic []byte) bool {
	if topics := ss.topics.Load(); topics != nil {
		for _, t := range *topics {
			if len(topic) >= len(t) && string(topic[:len(t)]) == t {
				return true
			}
		}
	}
	return false
}

// publish updates topics. ss.mu must be held.
func (ss *subState) publish() {
	topics := slices.Collect(maps.Keys(ss.subs))
	ss.topics.Store(&topics)
}

func newSubState() *subState {
	return &subState{subs: make(map[string]int)}
}

// add increments the ref count for topic; returns true if this is the first reference.
// ss.mu must be held.
func (ss *subState) add(topic []byte) (isNew bool) {
	key := string(topic)
	ss.subs[key]++
	if ss.subs[key] > 1 {
		return false
	}
	ss.publish()
	return true
}

// remove decrements the ref count; returns true when count reaches zero.
// ss.mu must be held.
func (ss *subState) remove(topic []byte) (wasLast bool) {
	key := string(topic)
	if ss.subs[key] <= 1 {
		delete(ss.subs, key)
		ss.publish()
		return true
	}
	ss.subs[key]--
	return false
}

// replay returns the subscription frames for the active prefixes. ss.mu must
// be held.
func (ss *subState) replay() []Message {
	result := make([]Message, 0, len(ss.subs))
	for k := range ss.subs {
		result = append(result, Message{subFrame(opSubscribe, []byte(k)).Body})
	}
	return result
}

// addSubscriber registers the pipe of a new publisher peer, which is first
// sent the current subscriptions.
func (sb *socketBase) addSubscriber(c *conn.Conn, ss *subState, ep *endpoint, accept func([]byte) bool) (link, error) {
	// Subscriptions are never dropped, whatever the overflow policy says.
	p := newPipe(c, peerIdentity(c.PeerMetadata()), sb.cfg.sndHWM, sb.cfg.rcvHWM, Block)
	sb.adopt(p)
	p.ep = ep
	p.accept = accept
	linkOrStorePipe(c, p)

	ss.mu.Lock()
	defer ss.mu.Unlock()
	p.preamble = ss.replay()
	sb.pipes.add(p)
	p.start(sb.pipes, sb.closeCh)
	return p.link(), nil
}

// changeSubscription applies change to the subscription list and, if it says
// so, queues the matching frame for every peer. It waits for queue space.
func (sb *socketBase) changeSubscription(ss *subState, op byte, topic string, change func([]byte) bool) error {
	select {
	case <-sb.closeCh:
		return ErrClosed
	default:
	}
	ss.sendMu.Lock()
	defer ss.sendMu.Unlock()

	ss.mu.Lock()
	var pipes []*pipe
	if change([]byte(topic)) {
		pipes = sb.pipes.all()
	}
	ss.mu.Unlock()

	pm := pipeMsg{body: Message{subFrame(op, []byte(topic)).Body}}
	for _, p := range pipes {
		if p.send(pm, sb.closeCh, nil) == sendRefused {
			return ErrClosed
		}
	}
	return nil
}

// SUB is a subscribe socket. It fair-queues messages from connected PUB/XPUB
// peers that match at least one active subscription. Subscribe("") = subscribe-all.
type SUB struct {
	base  socketBase
	state *subState
}

// NewSUB creates a new SUB socket.
func NewSUB(opts ...Option) *SUB {
	s := &SUB{
		base:  newSocketBase(newSocketConfig(opts)),
		state: newSubState(),
	}
	s.base.postHandshake = s.onNewConn
	return s
}

// onNewConn registers the pipe for fair-queue receive and replays the current
// subscription list to the new peer.
func (s *SUB) onNewConn(c *conn.Conn, ep *endpoint) (link, error) {
	// Filter here too: a publisher may have queued messages before it knew
	// what is wanted now.
	return s.base.addSubscriber(c, s.state, ep, s.state.matches)
}

func (s *SUB) Bind(ctx context.Context, endpoint string) error {
	return s.base.bind(ctx, endpoint, "SUB")
}

func (s *SUB) Connect(ctx context.Context, endpoint string) error {
	return s.base.connect(ctx, endpoint, "SUB")
}

// Subscribe adds topic to the subscription list (ref-counted). On the first
// reference, queues a subscription frame for every connected peer, waiting if a
// queue is full. topic == "" subscribes to all messages.
func (s *SUB) Subscribe(topic string) error {
	return s.base.changeSubscription(s.state, opSubscribe, topic, s.state.add)
}

// Unsubscribe decrements the ref count for topic. When zero, queues an
// unsubscription frame for every connected peer.
func (s *SUB) Unsubscribe(topic string) error {
	return s.base.changeSubscription(s.state, opCancel, topic, s.state.remove)
}

// Recv fair-queues messages from all connected peers.
func (s *SUB) Recv(ctx context.Context) (Message, error) {
	msg, _, err := s.base.recvAny(ctx)
	return msg, err
}

// Close stops all goroutines and frees resources. Idempotent.
func (s *SUB) Close() error {
	s.base.close()
	return nil
}
