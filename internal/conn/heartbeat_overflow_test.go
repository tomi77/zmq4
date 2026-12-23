package conn

import (
	"math"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/wire"
)

// "Practically never" as the timeout must not turn heartbeats off.
func TestHugeHeartbeatTimeout(t *testing.T) {
	const interval = 20 * time.Millisecond
	for name, timeout := range map[string]time.Duration{
		"sum overflows":      math.MaxInt64,
		"rounding overflows": math.MaxInt64 - interval,
	} {
		t.Run(name, func(t *testing.T) {
			c, peer := nullPair(t, WithHeartbeat(interval, timeout))
			got := readInBackground(c)
			if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			f, err := wire.NewFrameReader(peer).ReadFrame()
			if err != nil {
				t.Fatalf("no PING: %v", err)
			}
			if want := commandFrame(t, "PING", "\xff\xff"); string(f.Body) != string(want.Body) {
				t.Fatalf("got %q, want a PING with the longest TTL", f.Body)
			}
			if err := wire.NewFrameWriter(peer).WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: []byte("real")}); err != nil {
				t.Fatal(err)
			}
			expect(t, got, "real")
		})
	}
}
