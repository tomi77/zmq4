package zmq4

// EventType identifies the kind of lifecycle event a socket emitted.
type EventType int

const (
	// EventListening is emitted when Bind() establishes a listener.
	EventListening EventType = iota + 1
	// EventBindFailed is emitted when Bind() fails, also because of options
	// that no server can work with.
	EventBindFailed
	// EventAccepted is emitted when a raw incoming connection is accepted,
	// before the ZMTP handshake starts.
	EventAccepted
	// EventAcceptFailed is emitted when accepting a connection fails. The
	// listener tries again after a delay, so it can repeat.
	EventAcceptFailed
	// EventConnected is emitted after transport.Dial succeeds, before the
	// ZMTP handshake starts.
	EventConnected
	// EventConnectFailed is emitted when transport.Dial fails.
	EventConnectFailed
	// EventHandshakeSucceeded is emitted when a ZMTP handshake completes
	// successfully, on both client and server sides.
	EventHandshakeSucceeded
	// EventHandshakeFailed is emitted when a ZMTP handshake fails.
	EventHandshakeFailed
	// EventDisconnected is emitted when a connection ends while the socket is
	// still open, whether the peer closed it or the socket dropped it. A socket
	// also emits it, with Err set, for a peer that it turns away after the
	// handshake, accepted or dialled, e.g. with [ErrDuplicateIdentity] or
	// [ErrIncompatiblePeer].
	EventDisconnected
	// EventClosed is emitted once per pipe during socket.Close(), also for a
	// connection that Close overtook before Connect could use it.
	EventClosed
	// EventMonitorStopped is the final event. The socket closes the monitor
	// channel immediately after emitting it.
	EventMonitorStopped
)

// SocketEvent is a lifecycle event emitted by a socket to its monitor channel.
type SocketEvent struct {
	Type     EventType
	Endpoint string // transport address; format varies by context (see WithMonitor)
	Err      error  // non-nil for *Failed events, and for a peer turned away
	// UserID is what the ZAP handler replied for this peer. It is set only on
	// EventHandshakeSucceeded of an accepted connection.
	UserID string
}
