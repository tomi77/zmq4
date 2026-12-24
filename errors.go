package zmq4

import (
	"errors"

	"github.com/tomi77/zmq4/internal/conn"
)

var (
	// ErrClosed is returned by any socket operation after the socket is closed.
	ErrClosed = errors.New("zmq4: socket closed")

	// ErrState is returned when an operation is called out of sequence
	// (e.g. REQ sends twice without an intervening Recv).
	ErrState = errors.New("zmq4: operation out of sequence")

	// ErrNoRoute is returned when no connected peer is available for routing.
	ErrNoRoute = errors.New("zmq4: no route to peer")

	// ErrIncompatiblePeer is returned when the remote socket type is not
	// compatible with the local socket type.
	ErrIncompatiblePeer = errors.New("zmq4: incompatible peer socket type")

	// ErrSecurityMismatch is returned when a security option is not valid for
	// the socket's role: by Bind with a client-side option, and by Connect with
	// a server-side one.
	ErrSecurityMismatch = errors.New("zmq4: security option not valid for this role")

	// ErrPeerRefused matches, with errors.Is, the error of a handshake that the
	// peer ended with an ERROR, such as a server that rejects the credentials.
	// Connect returns it, and it is in [EventHandshakeFailed]. Seen there on an
	// attempt made in the background, by [WithConnectRetry] or to re-establish a
	// connection, it means that the socket has given up on the endpoint; see
	// [WithReconnect].
	ErrPeerRefused = conn.ErrPeerRefused

	// ErrDuplicateIdentity is returned by ROUTER.Connect when the peer reached
	// announces an identity that another peer of the socket holds. See
	// [WithRouterHandover].
	ErrDuplicateIdentity = errors.New("zmq4: identity already in use")

	// ErrNoIdentity is returned by ROUTER.Send when msg[0] (the identity frame)
	// is empty.
	ErrNoIdentity = errors.New("zmq4: ROUTER Send requires non-empty msg[0]")

	// ErrSubscriptionFrames is returned by XSUB.Send for a subscription or a
	// cancel that has more frames than one.
	ErrSubscriptionFrames = errors.New("zmq4: a subscription is a single frame")

	// ErrNoTopic is returned by PUB/XPUB.Send when the message has no frames
	// (a topic prefix is required).
	ErrNoTopic = errors.New("zmq4: PUB/XPUB Send requires at least one frame (topic)")

	// ErrPairAlreadyConnected is returned by Connect on a PAIR socket that
	// already has a peer. The other end of a refused connection is not told.
	ErrPairAlreadyConnected = errors.New("zmq4: PAIR socket already has a peer")

	// ErrNotSocket is returned by Poller methods when the value passed is not
	// a recognised zmq4 socket type.
	ErrNotSocket = errors.New("zmq4: value is not a zmq4 socket")

	// ErrAlreadyRegistered is returned by Poller.Add when the socket is already
	// registered with this Poller.
	ErrAlreadyRegistered = errors.New("zmq4: socket already registered with poller")

	// ErrNotRegistered is returned by Poller.Remove and Poller.Update when the
	// socket is not registered with this Poller.
	ErrNotRegistered = errors.New("zmq4: socket not registered with poller")

	// ErrInvalidEvents is returned by Poller.Add and Poller.Update when the
	// event mask is zero.
	ErrInvalidEvents = errors.New("zmq4: event mask must not be zero")
)
