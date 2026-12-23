package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"runtime"
	"testing"
)

func longHeader(size uint64) []byte {
	h := make([]byte, 9)
	h[0] = 0x02
	binary.BigEndian.PutUint64(h[1:], size)
	return h
}

// A claimed size that no stream will deliver is an error, not a panic.
func TestReadFrameHugeClaim(t *testing.T) {
	for _, size := range []uint64{1 << 40, 1 << 62, math.MaxInt64} {
		fr := NewFrameReader(bytes.NewReader(longHeader(size)), WithMaxBodySize(math.MaxInt64))
		if _, err := fr.ReadFrame(); err == nil {
			t.Fatalf("size %d: no error", size)
		}
	}
	// Beyond int64 the limit refuses it.
	fr := NewFrameReader(bytes.NewReader(longHeader(math.MaxUint64)), WithMaxBodySize(math.MaxInt64))
	if _, err := fr.ReadFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("got %v, want ErrFrameTooLarge", err)
	}
}

// Memory follows the bytes that arrive, not the size the header claims.
func TestReadFrameDoesNotReserveClaimedSize(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fr := NewFrameReader(bytes.NewReader(longHeader(MaxFrameBodySize)))
	_, err := fr.ReadFrame()
	runtime.ReadMemStats(&after)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v, want io.ErrUnexpectedEOF", err)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 4<<20 {
		t.Fatalf("allocated %d bytes for a header alone", got)
	}
}

// Sizes around the step at which the body starts to grow.
func TestReadFrameLargeBodies(t *testing.T) {
	const step = 1 << 20
	for _, n := range []int{step - 1, step, step + 1, 2 * step, 5*step + 7} {
		body := make([]byte, n)
		for i := range body {
			body[i] = byte(i % 251)
		}
		stream := append(longHeader(uint64(n)), body...)
		f, err := NewFrameReader(bytes.NewReader(stream)).ReadFrame()
		if err != nil || !bytes.Equal(f.Body, body) {
			t.Fatalf("size %d: err=%v, %d bytes back", n, err, len(f.Body))
		}
		// Cut short exactly where one step ends.
		if n > step {
			_, err = NewFrameReader(bytes.NewReader(stream[:9+step])).ReadFrame()
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("size %d cut at %d: %v", n, step, err)
			}
		}
	}
}
