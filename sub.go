package zmq4

import (
	"context"
	"sync"

	"github.com/tomi77/zmq4/internal/conn"
)

// subState tracks active subscriptions with reference counts.
type subState struct {
	// sending is held, by having put a value in it, from recording a change to
	// queueing it for the last peer, so that the peers get the changes in the
	// order in which they were recorded. It is held while a peer's queue is full.
	sending chan struct{}

	// mu guards subs, and makes a snapshot of them and the registration of a
	// new pipe one step: every change reaches a pipe exactly once, either in
	// its replay or through its queue.
	mu   sync.Mutex
	subs map[string]int // topic → ref count; "" = subscribe-all

	// filter holds the keys of subs, for matching without the lock.
	filter *topicFilter
}

func newSubState() *subState {
	return &subState{
		sending: make(chan struct{}, 1),
		subs:    make(map[string]int),
		filter:  newTopicFilter(),
	}
}

// acquire takes sending, unless closeCh or cancel is closed first; it then
// returns what a pipe's send does. Like send, it only looks at cancel to wait.
func (ss *subState) acquire(closeCh, cancel <-chan struct{}) sendResult {
	select {
	case ss.sending <- struct{}{}:
		return sendQueued
	default:
	}
	select {
	case ss.sending <- struct{}{}:
		return sendQueued
	case <-closeCh:
		return sendRefused
	case <-cancel:
		return sendCancelled
	}
}

func (ss *subState) release() { <-ss.sending }

// add increments the ref count for topic; returns true if this is the first reference.
// ss.mu must be held.
func (ss *subState) add(topic []byte) (isNew bool) {
	key := string(topic)
	ss.subs[key]++
	if ss.subs[key] > 1 {
		return false
	}
	ss.filter.addSub(topic)
	return true
}

// remove decrements the ref count; returns true when count reaches zero, which
// it does not if topic is not subscribed. ss.mu must be held.
func (ss *subState) remove(topic []byte) (wasLast bool) {
	key := string(topic)
	switch ss.subs[key] {
	case 0:
		return false
	case 1:
		delete(ss.subs, key)
		ss.filter.removeSub(topic)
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
	if ss.acquire(sb.closeCh, nil) != sendQueued {
		return ErrClosed
	}
	defer ss.release()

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

	// held is a message that readable took off its queue. No queue is taken from
	// by readable while a Recv is under way: that would put the messages out of
	// order. missed says that it had to give up for this reason.
	recvMu    sync.Mutex
	held      Message
	receivers int
	missed    bool
	turn      int // the pipe that readable starts from
}

// NewSUB creates a new SUB socket.
func NewSUB(opts ...Option) *SUB {
	s := &SUB{
		base:  newSocketBase(newSocketConfig(opts)),
		state: newSubState(),
	}
	s.base.postHandshake = s.onNewConn
	s.base.readable = s.readable
	return s
}

// onNewConn registers the pipe for fair-queue receive and replays the current
// subscription list to the new peer.
func (s *SUB) onNewConn(c *conn.Conn, ep *endpoint) (link, error) {
	// Filter here too: a publisher may have queued messages before it knew
	// what is wanted now.
	return s.base.addSubscriber(c, s.state, ep, s.state.filter.matches)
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
// unsubscription frame for every connected peer. Messages of the topic that are
// waiting for Recv are dropped, unless another subscription matches them. Does
// nothing if topic is not subscribed.
func (s *SUB) Unsubscribe(topic string) error {
	return s.base.changeSubscription(s.state, opCancel, topic, s.state.remove)
}

// Recv fair-queues messages from all connected peers.
func (s *SUB) Recv(ctx context.Context) (Message, error) {
	if s.base.closed() {
		return nil, ErrClosed
	}
	if msg := s.beginRecv(); msg != nil {
		return msg, nil
	}
	defer s.endRecv()
	for {
		msg, _, err := s.base.recvAny(ctx)
		// It was wanted on arrival, but may not be any more.
		if err != nil || s.state.filter.matches(msg[0]) {
			return msg, err
		}
	}
}

// beginRecv returns the held message if there is one. If not, it counts the
// caller among the receivers, until endRecv.
func (s *SUB) beginRecv() Message {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	msg := s.held
	s.held = nil
	if msg != nil && s.state.filter.matches(msg[0]) {
		return msg
	}
	s.receivers++
	return nil
}

func (s *SUB) endRecv() {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	s.receivers--
	if s.receivers == 0 && s.missed {
		s.missed = false
		s.base.pipes.wake()
	}
}

// readable reports for a Poller whether Recv would find a message. A queue may
// hold only messages that are not wanted any more, so it takes them off until it
// has one that is, and keeps that for Recv. While another goroutine is in Recv
// it reports false, as the next message is for that one.
func (s *SUB) readable() bool {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	if s.receivers > 0 {
		s.missed = true
		return false
	}
	for s.held == nil || !s.state.filter.matches(s.held[0]) {
		if s.held = s.takeQueued(); s.held == nil {
			return false
		}
	}
	return true
}

// takeQueued takes a message from the peers in turn, or returns nil. s.recvMu
// must be held.
func (s *SUB) takeQueued() Message {
	if msg, p := s.base.pipes.recvDeparted(); p != nil {
		return msg
	}
	pipes := s.base.pipes.all()
	for range pipes {
		s.turn = (s.turn + 1) % len(pipes)
		select {
		case msg := <-pipes[s.turn].inCh: // nil if closed
			if msg != nil {
				return msg
			}
		default:
		}
	}
	return nil
}

// Close stops all goroutines and frees resources. Idempotent.
func (s *SUB) Close() error {
	s.base.close()
	return nil
}
