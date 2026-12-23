package null

import (
	"errors"

	"github.com/tomi77/zmq4/internal/security"
)

var (
	// ErrAlreadyStarted is returned by Start when called more than once.
	ErrAlreadyStarted = errors.New("null: handshake already started")

	// ErrNotStarted is returned by Receive when called before Start.
	ErrNotStarted = errors.New("null: handshake not started")

	// ErrAlreadyDone is returned by Receive when called after a previous
	// Receive returned done=true. Start in the same situation returns
	// ErrAlreadyStarted, since Start completed successfully on first call.
	ErrAlreadyDone = errors.New("null: handshake already complete")

	// ErrAlreadyFailed is returned when any method is called after a
	// previous error.
	ErrAlreadyFailed = errors.New("null: handshake already failed")

	// ErrUnexpectedCommand is returned when the peer sends a command
	// whose name is neither READY nor ERROR during the handshake.
	ErrUnexpectedCommand = errors.New("null: unexpected command")

	// ErrPeerError is returned when the peer sends an ERROR command.
	// The wrapped error includes the peer's reason string, quoted.
	ErrPeerError = errors.New("null: peer sent ERROR")

	// ErrMalformedReady is returned when the peer's READY command-data
	// fails to parse as metadata.
	ErrMalformedReady = errors.New("null: malformed READY")
)

// ErrZAPDenied is returned by State.Receive when the ZAP handler rejects
// the connection. Alias of security.ErrZAPDenied.
var ErrZAPDenied = security.ErrZAPDenied
