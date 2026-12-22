package conn

import (
	"net"
	"testing"
	"time"

	"github.com/tomi77/zmq4/internal/wire"
)

// readPing reads the next frame on the peer's side and parses it as a PING.
func readPing(t *testing.T, raw net.Conn) wire.PingCommand {
	t.Helper()
	raw.SetReadDeadline(time.Now().Add(2 * time.Second))
	f, err := wire.NewFrameReader(raw).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := wire.ParseCommand(f.Body)
	if err != nil {
		t.Fatal(err)
	}
	ping, err := wire.ParsePing(cmd)
	if err != nil {
		t.Fatal(err)
	}
	return ping
}

func writeFrame(t *testing.T, raw net.Conn, f wire.Frame) {
	t.Helper()
	if err := wire.NewFrameWriter(raw).WriteFrame(f); err != nil {
		t.Fatal(err)
	}
}

func expectDropped(t *testing.T, got <-chan string, within time.Duration) {
	t.Helper()
	select {
	case <-got:
	case <-time.After(within):
		t.Fatal("the silent connection was not dropped")
	}
}

// The TTL covers the gap to the next PING: a shorter one would have the peer
// drop an idle connection between two of them.
func TestHeartbeatSendsPingWithTTL(t *testing.T) {
	_, raw := nullPair(t, WithHeartbeat(200*time.Millisecond, 300*time.Millisecond))
	if ttl := readPing(t, raw).TTL; ttl != 5 {
		t.Fatalf("TTL = %d tenths of a second, want 5", ttl)
	}
	readPing(t, raw) // and again
}

func TestHeartbeatDropsSilentPeer(t *testing.T) {
	c, _ := nullPair(t, WithHeartbeat(100*time.Millisecond, 100*time.Millisecond))
	expectDropped(t, readInBackground(c), time.Second)
}

func TestPeerTTLDropsSilentPeer(t *testing.T) {
	c, raw := nullPair(t)
	got := readInBackground(c)
	writeFrame(t, raw, commandFrame(t, wire.PingCommandName, "\x00\x02"))
	expectDropped(t, got, time.Second)
}

func TestPeerTTLIsMetByAnyTraffic(t *testing.T) {
	c, raw := nullPair(t)
	got := readInBackground(c)
	writeFrame(t, raw, commandFrame(t, wire.PingCommandName, "\x00\x03"))
	time.Sleep(100 * time.Millisecond)
	writeFrame(t, raw, commandFrame(t, wire.PongCommandName, ""))
	select {
	case s := <-got:
		t.Fatalf("dropped after the peer spoke again: %q", s)
	case <-time.After(700 * time.Millisecond):
	}
}
