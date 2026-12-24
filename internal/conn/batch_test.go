package conn

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"testing"

	"github.com/tomi77/zmq4/internal/wire"
)

// shortConn takes budget bytes and then fails.
type shortConn struct {
	net.Conn
	budget int
	got    bytes.Buffer
}

func (c *shortConn) Write(p []byte) (int, error) {
	n := min(len(p), c.budget)
	c.budget -= n
	c.got.Write(p[:n])
	if n < len(p) {
		return n, errors.New("cut")
	}
	return n, nil
}

// Wherever a write of several messages is cut, WriteBatch names the first
// message of which not a byte went out, and what did go out is a prefix of the
// same messages written one by one.
func TestWriteBatchCutAnywhere(t *testing.T) {
	large := bytes.Repeat([]byte{'L'}, 5000) // goes out without being copied
	msgs := []Outgoing{
		{Body: [][]byte{[]byte("first")}},
		{Prefix: [][]byte{nil}, Body: [][]byte{[]byte("second"), large}},
		{Body: [][]byte{large}},
		{Body: [][]byte{bytes.Repeat([]byte{'m'}, 300), []byte("x")}},
		{Body: [][]byte{[]byte("last")}},
	}
	newConn := func(budget int) (*Conn, *shortConn) {
		raw := &shortConn{budget: budget}
		return &Conn{raw: raw, fw: wire.NewFrameWriter(raw), mech: passThroughMech{}}, raw
	}

	whole, all := newConn(1 << 20)
	var starts []int
	for _, m := range msgs {
		starts = append(starts, all.got.Len())
		if err := whole.WriteMsg(m.Prefix, m.Body); err != nil {
			t.Fatal(err)
		}
	}
	want := all.got.Bytes()

	for cut := 0; cut <= len(want); cut++ {
		c, raw := newConn(cut)
		untouched, err := c.WriteBatch(msgs, false)
		if (err == nil) != (cut == len(want)) {
			t.Fatalf("cut %d: err = %v", cut, err)
		}
		if !bytes.Equal(raw.got.Bytes(), want[:cut]) {
			t.Fatalf("cut %d: wrote other bytes than WriteMsg does", cut)
		}
		first := 0
		for first < len(starts) && starts[first] < cut {
			first++
		}
		if err == nil {
			first = len(msgs)
		}
		if untouched != first {
			t.Fatalf("cut %d: untouched = %d, want %d", cut, untouched, first)
		}
	}
}

// A batch read back by a FrameReader is the messages that went in.
func TestWriteBatchReadsBack(t *testing.T) {
	raw := &shortConn{budget: 1 << 22}
	c := &Conn{raw: raw, fw: wire.NewFrameWriter(raw), mech: passThroughMech{}}
	sizes := []int{0, 1, 255, 256, 4096, 4097, 200 << 10, 3}
	var msgs []Outgoing
	for i, n := range sizes {
		msgs = append(msgs, Outgoing{Body: [][]byte{bytes.Repeat([]byte{byte(i)}, n)}})
	}
	for range 2 { // the second time with what the first one left behind
		raw.got.Reset()
		if _, err := c.WriteBatch(msgs, false); err != nil {
			t.Fatal(err)
		}
		fr := wire.NewFrameReader(bufio.NewReader(bytes.NewReader(raw.got.Bytes())))
		for i, m := range msgs {
			f, err := fr.ReadFrame()
			if err != nil {
				t.Fatalf("frame %d: %v", i, err)
			}
			if f.More || !bytes.Equal(f.Body, m.Body[0]) {
				t.Fatalf("frame %d: %d bytes, more=%v", i, len(f.Body), f.More)
			}
		}
	}
}

// The buffer grown by a burst goes once there is nothing left to write, however
// small the last batch is.
func TestWriteBatchReleasesTheBufferWhenIdle(t *testing.T) {
	raw := &shortConn{budget: 1 << 22}
	c := &Conn{raw: raw, fw: wire.NewFrameWriter(raw), mech: passThroughMech{}}
	var burst []Outgoing
	for range 64 {
		burst = append(burst, Outgoing{Body: [][]byte{make([]byte, 1024)}})
	}
	if _, err := c.WriteBatch(burst, false); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteBatch(burst[:1], true); err != nil {
		t.Fatal(err)
	}
	if n := c.fw.Buffered(); n > 16<<10 {
		t.Fatalf("an idle connection keeps %d bytes", n)
	}
}
