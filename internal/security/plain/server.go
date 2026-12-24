package plain

import (
	"fmt"

	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/security/seccommon"
	"github.com/tomi77/zmq4/internal/wire"
)

// ServerState drives the server side of a ZMTP 3.1 PLAIN handshake.
// Single-shot; not safe for concurrent use.
type ServerState struct {
	auth  Authenticator
	local wire.Metadata // metadata for READY
	peer  wire.Metadata // metadata from peer INITIATE (defensively copied)

	helloProcessed bool
	done           bool
	failed         bool

	// ZAP — set by ConfigureZAP; only used on the server side.
	zap      security.ZAPCaller
	domain   string
	peerAddr string
	zapMeta  wire.Metadata
	userID   string // from the ZAP reply
}

// Authenticator decides whether to accept a (username, password) pair.
// Returning nil ⇒ WELCOME. Returning non-nil ⇒ ERROR with the reason "400": the
// client is told only that it was refused, the text of the error stays on this
// side. Runs synchronously; must not do I/O or take locks held elsewhere.
type Authenticator func(username, password []byte) error

// NewServer constructs a server. auth must not be nil; passing nil is
// a programming error and panics. localMetadata is sent in READY at the
// end of the handshake; referenced, not copied.
func NewServer(auth Authenticator, localMetadata wire.Metadata) *ServerState {
	if auth == nil {
		panic("plain: NewServer requires a non-nil Authenticator")
	}
	return &ServerState{auth: auth, local: localMetadata}
}

// ConfigureZAP injects a ZAP client and domain. Satisfies security.ZAPConfigurer.
func (s *ServerState) ConfigureZAP(caller security.ZAPCaller, domain string) {
	s.zap = caller
	s.domain = domain
}

// SetPeerAddr stores the peer's network address for ZAP requests.
// Satisfies security.PeerAddrSetter.
func (s *ServerState) SetPeerAddr(addr string) { s.peerAddr = addr }

// Done reports whether the handshake has completed successfully.
func (s *ServerState) Done() bool { return s.done && !s.failed }

// PeerMetadata returns the peer's READY metadata merged with any ZAP reply
// metadata. Valid only after Receive returned done=true.
// The returned slice is owned by the State; callers MUST NOT mutate it.
// Where both name a property, see seccommon.MergeZAPMetadata.
func (s *ServerState) PeerMetadata() wire.Metadata {
	return seccommon.MergeZAPMetadata(s.peer, s.zapMeta)
}

// Wrap returns f unchanged. PLAIN does no traffic encapsulation.
// Returns security.ErrNotDone if called before the handshake completes.
func (s *ServerState) Wrap(f wire.Frame) (wire.Frame, error) {
	if !s.Done() {
		return wire.Frame{}, security.ErrNotDone
	}
	return f, nil
}

// Unwrap returns f unchanged. PLAIN does no traffic encapsulation.
// Returns security.ErrNotDone if called before the handshake completes.
func (s *ServerState) Unwrap(f wire.Frame) (wire.Frame, error) {
	if !s.Done() {
		return wire.Frame{}, security.ErrNotDone
	}
	return f, nil
}

// Name returns "PLAIN". See security.Mechanism.Name.
func (s *ServerState) Name() string { return "PLAIN" }

// Receive consumes one peer command and advances the state machine.
// See spec §4.2 for the contract.
func (s *ServerState) Receive(cmd wire.Command) (out *wire.Command, done bool, err error) {
	if s.failed {
		return nil, false, ErrAlreadyFailed
	}
	if s.done {
		s.failed = true
		return nil, false, ErrAlreadyDone
	}

	if !s.helloProcessed {
		// Expecting HELLO.
		switch cmd.Name {
		case helloCommandName:
			body, perr := parseHello(cmd)
			if perr != nil {
				s.failed = true
				return nil, false, perr
			}
			if s.zap != nil {
				code, userID, zapMeta, zapErr := s.zap.Authenticate(
					s.domain, s.peerAddr, "", "PLAIN",
					[][]byte{body.Username, body.Password},
				)
				if zapErr != nil || code != "200" {
					return s.failZAPDenied(code)
				}
				s.zapMeta = zapMeta
				s.userID = userID
			} else if authErr := s.auth(body.Username, body.Password); authErr != nil {
				return s.failAuthRejected(authErr)
			}
			welcome := encodeWelcome()
			s.helloProcessed = true
			return &welcome, false, nil
		case wire.ErrorCommandName:
			return nil, false, s.failPeerError(cmd)
		}
		s.failed = true
		return nil, false, fmt.Errorf("%w: %q (expected HELLO)", ErrUnexpectedCommand, cmd.Name)
	}

	// Expecting INITIATE.
	switch cmd.Name {
	case initiateCommandName:
		md, perr := wire.ParseMetadata(cmd.Data)
		if perr != nil {
			s.failed = true
			return nil, false, fmt.Errorf("%w: %v", ErrMalformedInitiate, perr)
		}
		s.peer = seccommon.CloneMetadata(md)
		ready, encErr := wire.ReadyCommand{Metadata: s.local}.Encode()
		if encErr != nil {
			s.failed = true
			return nil, false, fmt.Errorf("plain: encode READY: %w", encErr)
		}
		s.done = true
		return &ready, true, nil
	case wire.ErrorCommandName:
		return nil, false, s.failPeerError(cmd)
	}
	s.failed = true
	return nil, false, fmt.Errorf("%w: %q (expected INITIATE)", ErrUnexpectedCommand, cmd.Name)
}

// failAuthRejected encodes an ERROR command, puts the authenticator's
// reason in the error and marks the state as failed. The caller MUST send
// the returned out command before closing the connection.
func (s *ServerState) failAuthRejected(authErr error) (*wire.Command, bool, error) {
	s.failed = true
	errCmd, encErr := wire.ErrorCommand{Reason: seccommon.AuthRefused}.Encode()
	if encErr != nil {
		return nil, false, fmt.Errorf("plain: encode ERROR: %w", encErr)
	}
	return &errCmd, false, fmt.Errorf("%w: %s", ErrAuthRejected, seccommon.SanitizeReason(authErr.Error()))
}

func (s *ServerState) failZAPDenied(statusCode string) (*wire.Command, bool, error) {
	s.failed = true
	statusCode = seccommon.ZAPStatus(statusCode)
	if statusCode == seccommon.ZAPTemporary {
		return nil, false, fmt.Errorf("%w: status %s", security.ErrZAPTemporary, statusCode)
	}
	reason := statusCode
	errCmd, encErr := wire.ErrorCommand{Reason: reason}.Encode()
	if encErr != nil {
		return nil, false, fmt.Errorf("plain: encode ERROR: %w", encErr)
	}
	return &errCmd, false, fmt.Errorf("%w: status %s", security.ErrZAPDenied, statusCode)
}

func (s *ServerState) failPeerError(cmd wire.Command) error {
	s.failed = true
	ec, perr := wire.ParseError(cmd)
	if perr != nil {
		return fmt.Errorf("%w: malformed ERROR: %v", ErrPeerError, perr)
	}
	return fmt.Errorf("%w: %q", ErrPeerError, ec.Reason)
}

// ZAPUserID returns the User-Id of the ZAP reply that accepted the peer.
func (s *ServerState) ZAPUserID() string { return s.userID }
