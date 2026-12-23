package zmq4

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"
	"time"
)

// The filter agrees with a plain list of prefixes, whatever is added and removed.
func TestFilterMatchesLikeAList(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	word := func(max int) string {
		b := make([]byte, rnd.IntN(max+1))
		for i := range b {
			b[i] = "abc"[rnd.IntN(3)]
		}
		return string(b)
	}
	pp := newPubPipe(nil, nil, 1)
	list := map[string]bool{}
	for i := range 20000 {
		sub := word(6)
		if sub == "" && i%50 != 0 {
			continue // subscribe-all would hide the rest most of the time
		}
		if rnd.IntN(2) == 0 {
			pp.addSub([]byte(sub))
			list[sub] = true
		} else {
			pp.removeSub([]byte(sub))
			delete(list, sub)
		}
		if i%50 == 0 {
			pp.removeSub(nil)
			delete(list, "")
		}
		topic := word(8)
		want := false
		for s := range list {
			want = want || strings.HasPrefix(topic, s)
		}
		if got := pp.matches([]byte(topic)); got != want {
			t.Fatalf("step %d: matches(%q) = %v with %v", i, topic, got, list)
		}
	}
}

// A flood of subscriptions costs memory in proportion to their number.
func TestManySubscriptionsAreCheapToAdd(t *testing.T) {
	const n = 20000
	pp := newPubPipe(nil, nil, 1)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range n {
		pp.addSub(fmt.Appendf(nil, "topic-%d", i))
	}
	runtime.ReadMemStats(&after)
	if got := (after.TotalAlloc - before.TotalAlloc) / n; got > 8<<10 {
		t.Fatalf("adding a subscription allocates %d bytes on average", got)
	}
}

func TestMatchingManySubscriptionsIsCheap(t *testing.T) {
	cost := func(n int) time.Duration {
		pp := newPubPipe(nil, nil, 1)
		for i := range n {
			pp.addSub(fmt.Appendf(nil, "topic-%d", i))
		}
		best := time.Hour
		for range 5 {
			start := time.Now()
			for range 1000 {
				if pp.matches([]byte("topic-x")) {
					t.Fatal("matched")
				}
			}
			best = min(best, time.Since(start))
		}
		return best
	}
	if few, many := cost(10), cost(5000); many > 20*few {
		t.Fatalf("1000 lookups take %v with 10 subscriptions, %v with 5000", few, many)
	}
}
