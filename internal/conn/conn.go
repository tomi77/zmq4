package conn

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tomi77/zmq4/internal/security"
	"github.com/tomi77/zmq4/internal/wire"
)

// Conn is one ZMTP 3.1 connection: a single, full-duplex peering over a
// raw net.Conn that has completed greeting and security handshake.
// Returned by ClientHandshake / ServerHandshake; never constructed by F5
// directly.
//
// ReadFrame is not goroutine-safe (one reader at a time). WriteFrame is
// goroutine-safe (internal mutex serialises bytes on raw). Close is
// idempotent; concurrent reads/writes after Close observe net.ErrClosed
// (or io.ErrClosedPipe for inproc per F3 §4.4).
type Conn struct {
	raw      net.Conn
	fr       *wire.FrameReader
	fw       *wire.FrameWriter
	mech     security.Mechanism
	peerMeta wire.Metadata
	userID   string // of the ZAP reply, if any

	maxFrame   int64 // limit on the body of a message frame
	maxMessage int64 // zero means no limit
	message    int64 // size of the message being read

	// Wrap runs under writeMu and Unwrap under unwrapMu, so that Close can wipe
	// the keys. unwrapMu is never held while waiting for the network.
	unwrapMu    sync.Mutex
	writeMu     sync.Mutex
	closed      atomic.Bool
	pongPending atomic.Bool
	msgFrames   [wire.MsgMaxFrames]wire.Frame // scratch for WriteMsg, used under writeMu
	starts      []int                         // scratch for WriteBatch, used under writeMu

	live *liveness     // nil on inproc connections
	stop chan struct{} // stops sendPings; nil if we send none

	heard     chan struct{} // closed at the first frame the peer sends
	heardOnce sync.Once
	probeTTL  uint16 // of the PING that Probe sends
}

// Probe sends a PING and returns a channel that is closed once the peer has
// sent anything but ERROR. A peer only does that after taking the connection,
// so this tells whether one that was turned away after the handshake would
// lose what is written to it. The channel is closed by ReadFrame.
func (c *Conn) Probe() (<-chan struct{}, error) {
	body, err := pingBody(c.probeTTL)
	if err != nil {
		return nil, err
	}
	if err := c.WriteFrame(wire.Frame{Kind: wire.FrameCommand, Body: body}); err != nil {
		return nil, err
	}
	return c.heard, nil
}

func (c *Conn) hear() {
	c.heardOnce.Do(func() {
		if c.heard != nil {
			close(c.heard)
		}
	})
}

// UserID returns the User-Id of the ZAP reply that accepted the peer.
func (c *Conn) UserID() string { return c.userID }

// count adds f to the message being read, and fails once it is too large.
func (c *Conn) count(f wire.Frame) error {
	if c.maxMessage == 0 {
		return nil
	}
	c.message += int64(len(f.Body)) + MessageFrameCost
	if c.message > c.maxMessage {
		return ErrMessageTooLarge
	}
	if !f.More {
		c.message = 0
	}
	return nil
}

// ReadFrame reads one post-handshake application frame. NOT goroutine-safe.
// PING is answered here and, like PONG, never returned.
// See *Conn doc-comment for the full return-value contract.
func (c *Conn) ReadFrame() (wire.Frame, error) {
	for {
		f, err := c.fr.ReadFrame()
		if err != nil {
			return wire.Frame{}, err
		}
		// CURVE carries everything, commands included, inside MESSAGE frames;
		// Unwrap rejects anything else, so unauthenticated frames never get
		// through. For NULL/PLAIN Unwrap is an alias pass-through.
		if f.Kind == wire.FrameMessage || c.mech.Name() == "CURVE" {
			f, err = c.unwrap(f)
			if err == nil && f.Kind == wire.FrameMessage {
				if c.maxFrame > 0 && int64(len(f.Body)) > c.maxFrame {
					err = wire.ErrFrameTooLarge
				} else {
					err = c.count(f)
				}
			}
			if err != nil {
				return wire.Frame{}, err
			}
			if f.Kind == wire.FrameMessage {
				c.hear()
				return f, nil
			}
		}
		cmd, perr := wire.ParseCommand(f.Body)
		if perr != nil {
			return wire.Frame{}, fmt.Errorf("conn: bad post-handshake command: %w", perr)
		}
		if cmd.Name != wire.ErrorCommandName {
			c.hear()
		}
		switch cmd.Name {
		case wire.ErrorCommandName:
			ec, eperr := wire.ParseError(cmd)
			if eperr != nil {
				return wire.Frame{}, fmt.Errorf("conn: malformed peer ERROR: %w", eperr)
			}
			return wire.Frame{}, &ErrPeerError{Reason: ec.Reason}
		case wire.PingCommandName:
			ping, pperr := wire.ParsePing(cmd)
			if pperr != nil {
				return wire.Frame{}, fmt.Errorf("conn: malformed PING: %w", pperr)
			}
			if c.live != nil {
				c.live.peerTTL = time.Duration(ping.TTL) * ttlUnit
			}
			c.pong(ping.Context)
		case wire.PongCommandName:
			// Any traffic shows the peer is alive; there is nothing else to do.
		default:
			// SUBSCRIBE / CANCEL / unknown — pass through to F5.
			return f, nil
		}
	}
}

func (c *Conn) unwrap(f wire.Frame) (wire.Frame, error) {
	c.unwrapMu.Lock()
	defer c.unwrapMu.Unlock()
	f, err := c.mech.Unwrap(f)
	if errors.Is(err, security.ErrClosed) {
		err = net.ErrClosed
	}
	return f, err
}

// pong answers a PING from another goroutine: the reader must not wait behind a
// write that the peer is not draining. While one PONG is pending, further PINGs
// are not answered.
func (c *Conn) pong(context []byte) {
	if !c.pongPending.CompareAndSwap(false, true) {
		return
	}
	cmd, err := wire.PongCommand{Context: bytes.Clone(context)}.Encode()
	var body []byte
	if err == nil {
		body, err = wire.EncodeCommand(cmd)
	}
	if err != nil {
		c.pongPending.Store(false)
		return
	}
	go func() {
		defer c.pongPending.Store(false)
		// A write error surfaces on the reader and writer of the connection.
		c.WriteFrame(wire.Frame{Kind: wire.FrameCommand, Body: body}) //nolint:errcheck
	}()
}

// WriteMsg writes prefix followed by body as one logical ZMTP message,
// holding writeMu for the entire operation. This reduces N lock/unlock
// cycles and N net.Buffers.WriteTo calls to 1 each for an N-frame message.
// For NULL/PLAIN mechanisms (the common case) mech.Wrap is a no-op
// pass-through, so the frame bodies are written verbatim with zero copies.
func (c *Conn) WriteMsg(prefix, body [][]byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return net.ErrClosed
	}
	total := len(prefix) + len(body)
	last := total - 1
	var frames []wire.Frame
	if total <= len(c.msgFrames) {
		frames = c.msgFrames[:total]
	} else {
		frames = make([]wire.Frame, total)
	}
	k := 0
	for _, part := range prefix {
		f := wire.Frame{Kind: wire.FrameMessage, More: k < last, Body: part}
		out, err := c.mech.Wrap(f)
		if err != nil {
			return fmt.Errorf("conn: mech.Wrap: %w", err)
		}
		frames[k] = out
		k++
	}
	for _, part := range body {
		f := wire.Frame{Kind: wire.FrameMessage, More: k < last, Body: part}
		out, err := c.mech.Wrap(f)
		if err != nil {
			return fmt.Errorf("conn: mech.Wrap: %w", err)
		}
		frames[k] = out
		k++
	}
	return c.fw.WriteMsg(frames)
}

// Outgoing is one message of a batch: Prefix followed by Body.
type Outgoing struct{ Prefix, Body [][]byte }

// WriteBatch writes messages at once, as WriteMsg would one by one. idle says
// that nothing waits to be written after them, so that memory grown by a burst
// can be released. After an
// error, untouched is the index of the first message of which not a byte was
// written; those from there on can be sent over another connection.
func (c *Conn) WriteBatch(msgs []Outgoing, idle bool) (untouched int, err error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	c.starts = c.starts[:0]
	for _, m := range msgs {
		c.starts = append(c.starts, c.fw.Queued())
		total := len(m.Prefix) + len(m.Body)
		k := 0
		for _, parts := range [2][][]byte{m.Prefix, m.Body} {
			for _, part := range parts {
				k++
				out, err := c.mech.Wrap(wire.Frame{Kind: wire.FrameMessage, More: k < total, Body: part})
				if err == nil {
					err = c.fw.Queue(out)
				} else {
					err = fmt.Errorf("conn: mech.Wrap: %w", err)
				}
				if err != nil {
					c.fw.Discard()
					return 0, err
				}
			}
		}
	}
	n, err := c.fw.Flush()
	if idle {
		c.fw.Trim()
	}
	if err == nil {
		return len(msgs), nil
	}
	for i, start := range c.starts {
		if start >= n {
			return i, err
		}
	}
	return len(msgs), err
}

// WriteFrame writes one post-handshake application frame. Goroutine-safe
// via internal mutex (one writer at a time on raw; bytes per frame are
// atomic on the wire). See *Conn doc-comment for the full return-value
// contract.
func (c *Conn) WriteFrame(f wire.Frame) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.closed.Load() {
		return net.ErrClosed
	}

	// Commands go through Wrap too: CURVE encrypts them, NULL/PLAIN pass
	// them through. F5 owns command-name correctness.
	out, err := c.mech.Wrap(f)
	if err != nil {
		return fmt.Errorf("conn: mech.Wrap: %w", err)
	}
	return c.fw.WriteFrame(out)
}

// PeerMetadata returns the metadata advertised by the peer in handshake.
// The returned Metadata is a defensive clone made at handshake done
// (spec §4.2): owned by *Conn, decoupled from the mechanism, stable for
// the lifetime of the *Conn. Callers MUST NOT mutate it.
func (c *Conn) PeerMetadata() wire.Metadata { return c.peerMeta }

// Close releases the underlying raw net.Conn and unblocks any in-flight
// reader or writer. Idempotent. After Close, ReadFrame and WriteFrame
// return net.ErrClosed (or io.ErrClosedPipe for inproc). The session keys, if
// any, are zeroed before Close returns.
//
// ZMTP 3.1 has no graceful disconnect handshake; F4 just releases the
// FD. F5 owns linger semantics for in-flight messages.
func (c *Conn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.stop != nil {
		close(c.stop)
	}
	err := c.raw.Close() // first: it releases a writer that holds writeMu
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.unwrapMu.Lock()
	defer c.unwrapMu.Unlock()
	security.Wipe(c.mech)
	return err
}

// RemoteAddr returns the underlying raw net.Conn's remote address.
// Stable for the lifetime of the *Conn including post-Close.
func (c *Conn) RemoteAddr() net.Addr { return c.raw.RemoteAddr() }

// LocalAddr returns the underlying raw net.Conn's local address.
// Stable for the lifetime of the *Conn including post-Close.
func (c *Conn) LocalAddr() net.Addr { return c.raw.LocalAddr() }

// Transport returns the connection the handshake ran on.
func (c *Conn) Transport() net.Conn { return c.raw }

// InprocPairID returns the inproc pair ID and true when the underlying
// transport is an inproc connection (both ends share the same pair ID).
// Returns (0, false) for TCP, IPC, and other transports.
func (c *Conn) InprocPairID() (uint64, bool) {
	type pairIDer interface{ PairID() uint64 }
	if p, ok := c.raw.(pairIDer); ok {
		return p.PairID(), true
	}
	return 0, false
}
