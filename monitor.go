package zmq4

import "sync"

// monitor is what the sockets that report to one channel share, so that none
// sends to it, or closes it again, after one of them has closed it.
type monitor struct {
	ch    chan<- SocketEvent
	users int // guarded by monitors

	mu     sync.RWMutex // held to send, and exclusively to close
	closed bool
}

var monitors = struct {
	sync.Mutex
	m map[chan<- SocketEvent]*monitor
}{m: map[chan<- SocketEvent]*monitor{}}

// openMonitor returns the monitor of ch, or nil for a nil ch.
func openMonitor(ch chan<- SocketEvent) *monitor {
	if ch == nil {
		return nil
	}
	monitors.Lock()
	defer monitors.Unlock()
	m := monitors.m[ch]
	if m == nil {
		m = &monitor{ch: ch}
		monitors.m[ch] = m
	}
	m.users++
	return m
}

// send drops ev if the channel is full or closed.
func (m *monitor) send(ev SocketEvent) {
	if m == nil {
		return
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return
	}
	select {
	case m.ch <- ev:
	default:
	}
}

// close is called once by each socket, when it closes.
func (m *monitor) close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if !m.closed {
		select {
		case m.ch <- SocketEvent{Type: EventMonitorStopped}:
		default:
		}
		m.closed = true
		close(m.ch)
	}
	m.mu.Unlock()

	monitors.Lock()
	defer monitors.Unlock()
	if m.users--; m.users == 0 {
		delete(monitors.m, m.ch)
	}
}
