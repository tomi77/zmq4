package zmq4

// Message is an ordered sequence of message parts.
// Send does not copy the parts: after it, the sender must neither change them nor
// use their arrays for anything else, since they may still be queued, and over
// inproc the receiver gets the very same arrays. Use Clone to keep a copy. A
// received Message belongs to the receiver, except that over inproc the sender
// may still hold the arrays.
// ZMTP has no way to send a message without parts. REQ and REP send one empty
// part instead, which the peer receives; the others deliver nothing, though
// Send succeeds. Send an empty part to signal something without content.
type Message [][]byte

// atLeastOnePart returns msg, or a single empty part for a message without any.
func atLeastOnePart(msg Message) Message {
	if len(msg) == 0 {
		return Message{{}}
	}
	return msg
}

// NewMsg returns a Message composed of the given frames.
// Called with no arguments it returns an empty Message.
func NewMsg(frames ...[]byte) Message { return Message(frames) }

// NewStringMsg returns a Message whose frames are the UTF-8 encodings of
// the given strings.
func NewStringMsg(frames ...string) Message {
	msg := make(Message, len(frames))
	for i, s := range frames {
		msg[i] = []byte(s)
	}
	return msg
}

// Frames returns the number of frames in the message.
func (m Message) Frames() int { return len(m) }

// Frame returns the i-th frame. Panics if i is out of range, matching the
// behaviour of a plain slice index expression.
func (m Message) Frame(i int) []byte { return m[i] }

// String returns the first frame decoded as a UTF-8 string.
// Returns "" for an empty message. For multi-frame messages only frame 0
// is returned.
func (m Message) String() string {
	if len(m) == 0 {
		return ""
	}
	return string(m[0])
}

// Clone returns a deep copy of m. Each frame body is a new allocation
// independent of the original, so caller and clone may be used concurrently
// without data races.
func (m Message) Clone() Message {
	c := make(Message, len(m))
	for i, part := range m {
		c[i] = append([]byte(nil), part...)
	}
	return c
}
