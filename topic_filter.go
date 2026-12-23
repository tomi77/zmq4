package zmq4

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// topicFilter is a set of topic prefixes. A lookup takes no lock, and its cost
// depends on the topic, not on the size of the set.
type topicFilter struct {
	mu   sync.Mutex // serialises addSub / removeSub only
	root atomic.Pointer[topicNode]
}

func newTopicFilter() *topicFilter {
	f := &topicFilter{}
	f.root.Store(&topicNode{})
	return f
}

// matches reports whether topic starts with a prefix in the set.
func (f *topicFilter) matches(topic []byte) bool {
	return f.root.Load().matches(topic)
}

func (f *topicFilter) addSub(prefix []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.root.Store(f.root.Load().with(string(prefix)))
}

func (f *topicFilter) removeSub(prefix []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	root := f.root.Load().without(string(prefix))
	if root == nil {
		root = &topicNode{}
	}
	f.root.Store(root)
}

func (f *topicFilter) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.root.Store(&topicNode{})
}

// topicNode is a node of a radix tree. Nodes never change: with and without
// copy those on the path to the change and share the rest.
type topicNode struct {
	label string // what this node adds to the prefix of its parent
	end   bool   // the prefix up to here is in the set
	first string // the first byte of each kid's label
	kids  []*topicNode
}

func (n *topicNode) matches(topic []byte) bool {
	for !n.end {
		if len(topic) == 0 {
			return false
		}
		i := strings.IndexByte(n.first, topic[0])
		if i < 0 {
			return false
		}
		n = n.kids[i]
		if len(topic) < len(n.label) || string(topic[:len(n.label)]) != n.label {
			return false
		}
		topic = topic[len(n.label):]
	}
	return true
}

// with returns n with rest, which follows its label, added.
func (n *topicNode) with(rest string) *topicNode {
	if rest == "" {
		if n.end {
			return n
		}
		c := *n
		c.end = true
		return &c
	}
	c := *n
	i := strings.IndexByte(n.first, rest[0])
	if i < 0 {
		c.first += rest[:1]
		c.kids = append(slices.Clip(n.kids), &topicNode{label: rest, end: true})
		return &c
	}
	kid := n.kids[i]
	common := 0
	for common < min(len(rest), len(kid.label)) && rest[common] == kid.label[common] {
		common++
	}
	if common < len(kid.label) {
		// Split the kid. A short label must not keep the long string that it was
		// cut from in memory; no more than rest is copied.
		tail := *kid
		tail.label = kid.label[common:]
		if len(tail.label) < common {
			tail.label = strings.Clone(tail.label)
		}
		kid = &topicNode{
			label: strings.Clone(rest[:common]),
			first: strings.Clone(tail.label[:1]),
			kids:  []*topicNode{&tail},
		}
	}
	next := kid.with(rest[common:])
	if next == n.kids[i] {
		return n
	}
	c.kids = slices.Clone(n.kids)
	c.kids[i] = next
	return &c
}

// without returns n with rest removed, or nil if nothing is left. Nodes that
// could be joined again are left split: joining would copy their labels, however
// long, for each short prefix that comes and goes.
func (n *topicNode) without(rest string) *topicNode {
	c := *n
	if rest == "" {
		if !n.end {
			return n
		}
		c.end = false
	} else {
		i := strings.IndexByte(n.first, rest[0])
		if i < 0 || !strings.HasPrefix(rest, n.kids[i].label) {
			return n
		}
		switch next := n.kids[i].without(rest[len(n.kids[i].label):]); next {
		case n.kids[i]:
			return n
		case nil:
			c.first = n.first[:i] + n.first[i+1:]
			c.kids = slices.Concat(n.kids[:i], n.kids[i+1:])
		default:
			c.kids = slices.Clone(n.kids)
			c.kids[i] = next
		}
	}
	if !c.end && len(c.kids) == 0 {
		return nil
	}
	return &c
}
