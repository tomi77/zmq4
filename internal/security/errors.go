package security

import (
	"errors"
	"fmt"
)

// ErrNotDone is returned by Wrap/Unwrap if the handshake has not
// completed.
var ErrNotDone = errors.New("security: handshake not done")

// ErrClosed is returned by every method after Close has been called
// (CURVE-only; NULL/PLAIN have no Close).
var ErrClosed = errors.New("security: state closed")

// ErrZAPDenied is returned by server-side Mechanism.Receive when the ZAP
// handler rejected the connection (status code 300, 400 or 500, or an error
// from the Handler). For 400 and 500 the Receive method returns this error
// together with a non-nil output command containing the ERROR frame that MUST
// be sent before closing the connection.
var ErrZAPDenied = errors.New("security: ZAP denied connection")

// ErrZAPTemporary is the ErrZAPDenied of status 300. The peer is told nothing:
// the connection is closed, so that it tries again.
var ErrZAPTemporary = fmt.Errorf("%w: temporary failure", ErrZAPDenied)
