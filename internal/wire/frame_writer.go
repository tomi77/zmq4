package wire

import (
	"encoding/binary"
	"io"
	"net"
)

// MsgMaxFrames is the number of frames of a message that conn handles without
// allocating.
const MsgMaxFrames = 8

// inlineBody is the largest body that Queue copies next to its header. A larger
// one is handed to the kernel where it is.
const inlineBody = 4 << 10

// keptBuffer is the largest buffer a FrameWriter holds on to between writes,
// and idleBuffer the largest it keeps once Trim says there is nothing to write.
const (
	keptBuffer = 128 << 10
	idleBuffer = 16 << 10
)

// FrameWriter writes ZMTP 3.1 frames to an io.Writer. Not safe for
// concurrent use.
//
// Queue and Flush write any number of frames at once: small ones are gathered
// in one buffer, and large bodies go along uncopied, by writev where the writer
// supports it.
type FrameWriter struct {
	w       io.Writer
	header  [9]byte
	bufsArr [2][]byte // backing array for the per-call net.Buffers slice

	buf    []byte      // headers and small bodies queued
	mark   int         // the part of buf already in vec
	vec    net.Buffers // what Flush writes
	out    net.Buffers // the header WriteTo consumes; here so as not to allocate
	queued int
}

// NewFrameWriter returns a FrameWriter wrapping w.
func NewFrameWriter(w io.Writer) *FrameWriter {
	return &FrameWriter{w: w}
}

// Queue encodes f for the next Flush. f.Body must not change until then.
func (fw *FrameWriter) Queue(f Frame) error {
	if f.Kind == FrameCommand && f.More {
		return ErrCommandHasMore
	}
	var flags byte
	if f.More {
		flags |= 0x01
	}
	if f.Kind == FrameCommand {
		flags |= 0x04
	}
	start := len(fw.buf)
	if len(f.Body) > MaxShortBodySize {
		fw.buf = append(fw.buf, flags|0x02)
		fw.buf = binary.BigEndian.AppendUint64(fw.buf, uint64(len(f.Body)))
	} else {
		fw.buf = append(fw.buf, flags, byte(len(f.Body)))
	}
	fw.queued += len(fw.buf) - start + len(f.Body)
	if len(f.Body) <= inlineBody {
		fw.buf = append(fw.buf, f.Body...)
		return nil
	}
	// Should buf move as it grows, this slice goes on pointing at what was
	// written to the old array.
	fw.vec = append(fw.vec, fw.buf[fw.mark:], f.Body)
	fw.mark = len(fw.buf)
	return nil
}

// Queued returns the number of bytes waiting for Flush.
func (fw *FrameWriter) Queued() int { return fw.queued }

// Flush writes what was queued and returns how many bytes of it were written.
// The queue is empty afterwards, also after an error.
func (fw *FrameWriter) Flush() (int, error) {
	if fw.queued == 0 {
		return 0, nil
	}
	defer fw.Discard()
	if len(fw.vec) == 0 {
		return fw.w.Write(fw.buf)
	}
	if fw.mark < len(fw.buf) {
		fw.vec = append(fw.vec, fw.buf[fw.mark:])
	}
	fw.out = fw.vec
	n, err := fw.out.WriteTo(fw.w)
	return int(n), err
}

// Discard empties the queue without writing it.
func (fw *FrameWriter) Discard() {
	clear(fw.vec)
	fw.vec, fw.out = fw.vec[:0], nil
	fw.mark, fw.queued = 0, 0
	if cap(fw.buf) > keptBuffer {
		fw.buf = nil
		return
	}
	fw.buf = fw.buf[:0]
}

// Buffered returns the size of the buffer kept between writes.
func (fw *FrameWriter) Buffered() int { return cap(fw.buf) }

// Trim releases a buffer that a burst of messages grew large, so that an idle
// connection does not keep it. It must not be called between Queue and Flush.
func (fw *FrameWriter) Trim() {
	if cap(fw.buf) > idleBuffer {
		fw.buf = nil
	}
}

// WriteMsg writes all frames of a message at once.
func (fw *FrameWriter) WriteMsg(frames []Frame) error {
	if len(frames) == 1 {
		return fw.WriteFrame(frames[0])
	}
	for _, f := range frames {
		if err := fw.Queue(f); err != nil {
			fw.Discard()
			return err
		}
	}
	_, err := fw.Flush()
	return err
}

// WriteFrame encodes f and writes it to the underlying writer. Returns
// ErrCommandHasMore if f is a command with the MORE flag set.
func (fw *FrameWriter) WriteFrame(f Frame) error {
	if f.Kind == FrameCommand && f.More {
		return ErrCommandHasMore
	}
	var flags byte
	if f.More {
		flags |= 0x01
	}
	long := len(f.Body) > MaxShortBodySize
	if long {
		flags |= 0x02
	}
	if f.Kind == FrameCommand {
		flags |= 0x04
	}
	fw.header[0] = flags
	hdrLen := 2
	if long {
		binary.BigEndian.PutUint64(fw.header[1:9], uint64(len(f.Body)))
		hdrLen = 9
	} else {
		fw.header[1] = byte(len(f.Body))
	}
	// Reuse bufsArr instead of a fresh net.Buffers literal: the literal
	// would heap-allocate the underlying [2][]byte on every call.
	// net.Buffers.WriteTo handles partial writes internally (retries until
	// all bytes are flushed or an error occurs), so both empty and non-empty
	// bodies are safe against partial-write silently dropping data.
	fw.bufsArr[0] = fw.header[:hdrLen]
	fw.bufsArr[1] = f.Body
	bufs := net.Buffers(fw.bufsArr[:])
	_, err := bufs.WriteTo(fw.w)
	return err
}
