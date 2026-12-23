package conn

import (
	"encoding/binary"
	"math"
	"net"
	"time"

	"github.com/tomi77/zmq4/internal/wire"
)

// ttlUnit is the unit of the TTL field of a PING.
const ttlUnit = 100 * time.Millisecond

// liveness sits between the network and the frame reader and bounds how long a
// read may wait. The bound is set before each read from the network, so time the
// reader spends elsewhere does not count. Used by the reading goroutine only.
type liveness struct {
	raw     net.Conn
	maxIdle time.Duration // our heartbeat; 0 = none
	peerTTL time.Duration // from the peer's last PING, until it is met; 0 = none
	armed   bool          // a read deadline is set on raw
}

func (l *liveness) Read(p []byte) (int, error) {
	wait := l.maxIdle
	if l.peerTTL > 0 && (wait == 0 || l.peerTTL < wait) {
		wait = l.peerTTL
	}
	switch {
	case wait > 0:
		if err := l.raw.SetReadDeadline(time.Now().Add(wait)); err != nil {
			return 0, err
		}
		l.armed = true
	case l.armed:
		if err := l.raw.SetReadDeadline(time.Time{}); err != nil {
			return 0, err
		}
		l.armed = false
	}
	n, err := l.raw.Read(p)
	if n > 0 {
		l.peerTTL = 0 // the peer has been heard from
	}
	return n, err
}

// pingTTL is the TTL of our PINGs. It tells the peer how long it may hear
// nothing from us, which has to cover the gap to the next one.
func pingTTL(interval, timeout time.Duration) uint16 {
	return uint16(min((addDurations(interval, timeout)-1)/ttlUnit+1, math.MaxUint16))
}

// addDurations returns the sum of two positive durations, or the longest one
// there is if that is too much.
func addDurations(a, b time.Duration) time.Duration {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func pingBody(ttl uint16) ([]byte, error) {
	data := binary.BigEndian.AppendUint16(nil, ttl)
	return wire.EncodeCommand(wire.Command{Name: wire.PingCommandName, Data: data})
}

// sendPings writes a PING every interval until the connection is closed.
func (c *Conn) sendPings(interval, timeout time.Duration) {
	body, err := pingBody(pingTTL(interval, timeout))
	if err != nil {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			// A write error is left to the reader, which may still have data to
			// read.
			c.WriteFrame(wire.Frame{Kind: wire.FrameCommand, Body: body}) //nolint:errcheck
		}
	}
}
