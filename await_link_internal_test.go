package zmq4

import "testing"

// A pipe whose link was decided before the socket started closing keeps it,
// whichever of the closed channels awaitLink happens to see first.
func TestAwaitLinkKeepsADecidedLink(t *testing.T) {
	closed := make(chan struct{})
	close(closed)
	for range 1000 {
		p := newPipe(nil, nil, 1, 1, Block)
		p.markNonInproc()
		p.abort = closed
		if !p.awaitLink(closed) {
			t.Fatal("a linked pipe was given up")
		}
	}
}

// A pipe that close() takes over before its link was made stays in the set, so
// that close() reports its end.
func TestUnlinkedPipeStaysForClose(t *testing.T) {
	closed := make(chan struct{})
	close(closed)
	ps := newPipeSet()
	p := newPipe(nil, nil, 1, 1, Block)
	p.abort = closed
	ps.add(p)
	p.start(ps, closed)
	p.wg.Wait()
	if got := ps.claim(); len(got) != 1 {
		t.Fatalf("close() has %d pipes to report, want 1", len(got))
	}
}

// PAIR evicts a dead peer to make room for a new one. If the socket closes
// before the evicted pipe's reader has run, close() still has to report it.
func TestEvictedPipeIsStillClaimed(t *testing.T) {
	closed := make(chan struct{})
	close(closed)
	ps := newPipeSet()
	p, other := newPipe(nil, nil, 1, 1, Block), newPipe(nil, nil, 1, 1, Block)
	linkInproc(p, other)
	p.abort = closed
	ps.add(p)
	p.closeInCh()
	ps.evict(p)
	p.inprocLink.close()
	p.wg.Add(1)
	ps.readers.Add(1)
	p.readLoop(ps, closed)
	if got := ps.claim(); len(got) != 1 {
		t.Fatalf("close() has %d pipes to report, want 1", len(got))
	}
}
