package conn

import (
	"time"

	"github.com/tomi77/zmq4/internal/wire"
)

// config holds resolved F4 limits for one handshake. Built from defaults
// and Option callbacks at the entry of ClientHandshake / ServerHandshake.
type config struct {
	maxMetadataSize         int
	maxHandshakeCommandSize int
	maxFrameBodySize        int64
	// Zero means no limit.
	maxMessageSize int64

	// Zero disables heartbeats.
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
}

// Defaults match spec §3.2.
const (
	defaultMaxMetadataSize         = 8 * 1024
	defaultMaxHandshakeCommandSize = 64 * 1024

	// curveMessageOverhead is what a MESSAGE command adds to the frame it
	// carries: name (1+7), nonce (8), flags (1) and box authenticator (16).
	curveMessageOverhead = 33

	// minCommandBodyLimit is the lowest the frame limit goes for commands.
	// PING and PONG need 23 bytes at most.
	minCommandBodyLimit = 64
)

// newConfig builds a config from defaults plus opts. Each Option
// receives the partially-built config and mutates it in place.
func newConfig(opts []Option) *config {
	c := &config{
		maxMetadataSize:         defaultMaxMetadataSize,
		maxHandshakeCommandSize: defaultMaxHandshakeCommandSize,
		maxFrameBodySize:        wire.MaxFrameBodySize,
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// Option configures a handshake. Defaults: max-metadata=8 KiB,
// max-handshake-cmd=64 KiB, max-frame-body=wire.MaxFrameBodySize.
type Option func(*config)

// WithMaxMetadataSize caps the total wire-level body of metadata-bearing
// handshake commands (READY for all mechanisms; INITIATE for
// PLAIN/CURVE). Default 8192. Panics if n <= 0. Spec §6.2.
func WithMaxMetadataSize(n int) Option {
	if n <= 0 {
		panic("conn: WithMaxMetadataSize: n must be positive")
	}
	return func(c *config) { c.maxMetadataSize = n }
}

// WithMaxHandshakeCommandSize caps the body of any single handshake
// command frame. Default 65536. Panics if n <= 0. Plumbed into the
// transient handshake FrameReader. Spec §4.2.
func WithMaxHandshakeCommandSize(n int) Option {
	if n <= 0 {
		panic("conn: WithMaxHandshakeCommandSize: n must be positive")
	}
	return func(c *config) { c.maxHandshakeCommandSize = n }
}

// WithHeartbeat sends a PING every interval and drops the connection if
// nothing arrives within timeout of one. Panics unless both are positive. It has
// no effect on inproc connections.
func WithHeartbeat(interval, timeout time.Duration) Option {
	if interval <= 0 || timeout <= 0 {
		panic("conn: WithHeartbeat: interval and timeout must be positive")
	}
	return func(c *config) { c.heartbeatInterval, c.heartbeatTimeout = interval, timeout }
}

// MessageFrameCost is what each frame adds to the size of its message, on top of
// its body: the memory it takes even when empty.
const MessageFrameCost = 64

// WithMaxMessageSize caps the bodies of the frames of one message, plus
// MessageFrameCost for each. Panics if n <= 0.
func WithMaxMessageSize(n int64) Option {
	if n <= 0 {
		panic("conn: WithMaxMessageSize: n must be positive")
	}
	return func(c *config) { c.maxMessageSize = n }
}

// WithMaxFrameBodySize caps the body of post-handshake frames. Default
// wire.MaxFrameBodySize. Plumbed into the persistent post-handshake
// FrameReader. Panics if n <= 0. Spec §4.2.
func WithMaxFrameBodySize(n int64) Option {
	if n <= 0 {
		panic("conn: WithMaxFrameBodySize: n must be positive")
	}
	return func(c *config) { c.maxFrameBodySize = n }
}
