package zmq4

import (
	"slices"
	"sync/atomic"

	"github.com/tomi77/zmq4/internal/conn"
)

// Limits of one write. A writer takes what is already queued, up to these, and
// writes it at once; it never waits for more.
const (
	maxBatchMessages = 64
	maxBatchBytes    = 64 << 10
)

// batchLimit keeps a batch small against the send queue, as the messages in it
// no longer count towards the queue's HWM.
func batchLimit(hwm int) int {
	return max(1, min(maxBatchMessages, hwm/8))
}

// heldQueue keeps the messages a writer took off a send queue and did not start
// to write. They are older than anything in the queue, and move with it from one
// connection to the next. Only the writer in charge of the queue touches msgs.
type heldQueue struct {
	msgs []pipeMsg
	n    atomic.Int32 // len(msgs), for other goroutines
}

func (h *heldQueue) len() int { return int(h.n.Load()) }

// putBack returns the unwritten rest of a batch to the front.
func (h *heldQueue) putBack(rest []conn.Outgoing) {
	msgs := make([]pipeMsg, len(rest), len(rest)+len(h.msgs))
	for i, o := range rest {
		msgs[i] = pipeMsg{prefix: o.Prefix, body: o.Body}
	}
	h.msgs = append(msgs, h.msgs...)
	h.n.Store(int32(len(h.msgs)))
}

// batch collects the messages of one write. It belongs to one writer.
type batch struct {
	msgs  []conn.Outgoing
	bytes int
}

func (b *batch) add(prefix, body [][]byte) {
	b.msgs = append(b.msgs, conn.Outgoing{Prefix: prefix, Body: body})
	for _, part := range prefix {
		b.bytes += len(part) + 1
	}
	for _, part := range body {
		b.bytes += len(part) + 2
	}
}

func (b *batch) full(limit int) bool {
	return len(b.msgs) >= limit || b.bytes >= maxBatchBytes
}

// takeHeld moves what h keeps into the batch, as far as the limits allow.
func (b *batch) takeHeld(h *heldQueue, limit int) {
	n := 0
	for n < len(h.msgs) && !b.full(limit) {
		b.add(h.msgs[n].prefix, h.msgs[n].body)
		n++
	}
	if n > 0 {
		h.msgs = slices.Delete(h.msgs, 0, n)
		h.n.Store(int32(len(h.msgs)))
	}
}

// write sends the batch and empties it. After an error, keep says to put the
// messages of which nothing was written back into h. idle says that nothing
// waits to be written after this.
func (b *batch) write(c *conn.Conn, h *heldQueue, keep, idle bool) error {
	untouched, err := c.WriteBatch(b.msgs, idle)
	if err != nil && keep {
		h.putBack(b.msgs[untouched:])
	}
	clear(b.msgs) // the buffers are the caller's again
	b.msgs, b.bytes = b.msgs[:0], 0
	return err
}
