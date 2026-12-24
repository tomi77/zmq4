// Package zmq4 provides a pure-Go implementation of the ZeroMQ core protocol
// stack (ZMTP 3.1).
//
// # Socket types
//
// Request-reply pattern (RFC 28):
//
//   - [REQ] — request socket (alternating Send→Recv)
//   - [REP] — reply socket (alternating Recv→Send)
//   - [DEALER] — async request socket (round-robin send, fair-queue recv)
//   - [ROUTER] — identity-routing socket (msg[0] is always the peer identity)
//
// Publish-subscribe pattern (RFC 29):
//
//   - [PUB] — publish socket (topic-filtered broadcast; drop on slow peers)
//   - [SUB] — subscribe socket (Subscribe/Unsubscribe + fair-queue recv)
//   - [XPUB] — extended publish (like PUB; Recv returns subscription frames)
//   - [XSUB] — extended subscribe (like SUB; Send forwards messages upstream)
//
// Pipeline pattern (RFC 30):
//
//   - [PUSH] — push socket (round-robin send; blocks while no peer has room)
//   - [PULL] — pull socket (fair-queue recv; no send)
//
// Exclusive-pair pattern (RFC 31):
//
//   - [PAIR] — exclusive-pair socket (single peer; bidirectional)
//
// # Creating a socket
//
//	push := zmq4.NewPUSH()
//	if err := push.Bind(ctx, "tcp://127.0.0.1:5555"); err != nil { ... }
//	defer push.Close()
//
//	pull := zmq4.NewPULL()
//	if err := pull.Connect(ctx, "tcp://127.0.0.1:5555"); err != nil { ... }
//	msg, err := pull.Recv(ctx)
//
// # Security
//
// Select a security mechanism via constructor options:
//
//	zmq4.WithNULL()                       // no authentication (default)
//	zmq4.WithPLAIN(username, password)    // PLAIN credentials (Connect side)
//	zmq4.WithPLAINServer(auth)            // PLAIN authentication (Bind side)
//	zmq4.WithCURVE(clientOptions)         // CURVE encryption (Connect side)
//	zmq4.WithCURVEServer(serverOptions)   // CURVE encryption (Bind side)
//
// CURVE keys and options are in package [github.com/tomi77/zmq4/curve].
//
// # Blocking sends
//
// A Send waiting for room in a full queue returns when its context is done.
// After that a [REP] still owes the reply: call Send again.
//
// With a ctx that is already done, Send does not wait at all, like
// ZMQ_DONTWAIT in libzmq: it queues the message if there is room and returns
// ctx.Err() if not. PUB and XPUB never wait and do not look at ctx, a send queue
// with the [Drop] policy drops instead, and ROUTER returns [ErrNoRoute] for an
// identity it does not know.
//
// Recv does not wait either, but it is no such thing: with a message queued it
// may return it or ctx.Err(), at random. The message is not lost. To receive
// only what is there, ask a [Poller] with a timeout of 0 and then call Recv; give
// that Recv a deadline if other goroutines receive from the socket as well.
//
// Subscribe and Unsubscribe only queue the change for each peer, so they can
// return before it is sent. They wait, without a context, while a queue is full.
//
// # Closing
//
// Close discards messages that Send accepted but that have not been written out
// yet. Set [WithLinger] to have Close wait for them.
//
// Messages already received from a peer stay readable after it disconnects.
//
// # Memory ownership
//
// Every [Message] returned by Recv is caller-owned: parts may be retained
// and mutated freely without affecting the socket's internal state.
//
// Send keeps a reference to the buffers of the message until they are written
// out, and over inproc hands them to the receiver as they are. Do not modify
// them after Send; pass msg.Clone() to reuse them. [PUB] and [XPUB] send their
// own copy.
package zmq4
