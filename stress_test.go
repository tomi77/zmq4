//go:build stress

package zmq4_test

// Randomized lifecycle stress harness .
//
//	STRESS_SEED=n   base seed (default: time)      STRESS_ITERS=n  iterations (default 20)
//	STRESS_SCEN=s   only scenarios whose name contains s (pipeline, dealer, reqrep, pair)
//	STRESS_ONE=n    run exactly the iteration with this seed
//	STRESS_BUDGET=s stop starting iterations after s seconds (default 75)
//
// Every iteration prints "stress seed=<n> scen=<name> cfg=<...>"; a failure prints
// "STRESSFAIL seed=<n> KIND: detail". Re-run one with STRESS_ONE=<n> STRESS_SCEN=<name>.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/tomi77/zmq4"
)

func stressEnv(name string, def int64) int64 {
	if v := os.Getenv(name); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			return n
		}
	}
	return def
}

// ---------------------------------------------------------------- run state

type stressRun struct {
	t    *testing.T
	seed int64
	scen string

	mu     sync.Mutex
	fails  []string
	kinds  map[string]int
	dumped bool

	actors           sync.WaitGroup
	mons             []*stressMon
	env              atomic.Int64 // failures of the machine, not of the library
	wired, delivered atomic.Int64
	hung             atomic.Bool
	armed            chan struct{}
	armOnce          sync.Once
	seq              atomic.Int64
}

func (r *stressRun) fail(kind, format string, a ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.kinds[kind]++
	if r.kinds[kind] <= 3 {
		r.fails = append(r.fails, kind+": "+fmt.Sprintf(format, a...))
	}
}

func (r *stressRun) dump(why string) {
	r.mu.Lock()
	if r.dumped {
		r.mu.Unlock()
		return
	}
	r.dumped = true
	r.mu.Unlock()
	buf := make([]byte, 1<<21)
	buf = buf[:runtime.Stack(buf, true)]
	name := fmt.Sprintf("%s/stress-dump-%s-%d.txt", os.TempDir(), r.scen, r.seed)
	if d := os.Getenv("STRESS_DUMPDIR"); d != "" {
		name = fmt.Sprintf("%s/stress-dump-%s-%d.txt", d, r.scen, r.seed)
	}
	_ = os.WriteFile(name, append([]byte(why+"\n\n"), buf...), 0o644)
	r.t.Logf("stress: goroutine dump (%s) in %s", why, name)
}

// call runs f and reports whether it returned within d. A call that does not is
// a HANG; its goroutine is left behind.
func (r *stressRun) call(what string, d time.Duration, f func()) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer r.recovered(what)
		f()
	}()
	if r.hung.Load() {
		d = time.Second // one hang makes others likely: wind down quickly
	}
	select {
	case <-done:
		return true
	case <-time.After(d):
		r.dump("hang: " + what)
		r.fail("HANG", "%s did not return within %v", what, d)
		r.hung.Store(true)
		return false
	}
}

func (r *stressRun) recovered(what string) {
	if p := recover(); p != nil {
		r.fail("PANIC", "%s: %v", what, p)
	}
}

// actor starts a goroutine the iteration waits for.
func (r *stressRun) actor(what string, f func()) {
	r.actors.Add(1)
	go func() {
		defer r.actors.Done()
		defer r.recovered(what)
		f()
	}()
}

// op guards one context-bound call: it must return soon after its deadline.
func (r *stressRun) op(what string, f func()) {
	t := time.AfterFunc(10*time.Second, func() {
		r.dump("hang: " + what)
		r.fail("HANG", "%s still running after 10s", what)
		r.hung.Store(true)
	})
	defer t.Stop()
	f()
}

func (r *stressRun) waitActors(what string) bool {
	return r.call("actors:"+what, 45*time.Second, r.actors.Wait)
}

func (r *stressRun) name(prefix string) string {
	return fmt.Sprintf("%s%d", prefix, r.seq.Add(1))
}

// ---------------------------------------------------------------- monitor

type stressMon struct {
	name string
	ch   chan zmq4.SocketEvent
}

func (r *stressRun) mon(name string, size ...int) zmq4.Option {
	n := 1 << 15
	if len(size) > 0 {
		n = size[0]
	}
	m := &stressMon{name: name, ch: make(chan zmq4.SocketEvent, n)}
	r.mu.Lock()
	r.mons = append(r.mons, m)
	r.mu.Unlock()
	return zmq4.WithMonitor(m.ch)
}

func stressAddr(s string) string {
	s = strings.TrimPrefix(s, "tcp://")
	if strings.HasPrefix(s, "127.0.0.1:") {
		return s
	}
	return "inproc"
}

// checkMonitors is called once every socket is closed: every connection that
// was reported established has exactly one final event, and the channel ends
// with one EventMonitorStopped.
func (r *stressRun) checkMonitors() {
	for _, m := range r.mons {
		open := map[string]int{}
		var trace []string
		stopped := 0
		closed := false
		deadline := time.After(10 * time.Second)
	drain:
		for {
			select {
			case ev, ok := <-m.ch:
				if !ok {
					closed = true
					break drain
				}
				if stopped > 0 {
					r.fail("EVENT", "%s: event %d after MonitorStopped", m.name, ev.Type)
				}
				a := stressAddr(ev.Endpoint)
				switch ev.Type {
				case zmq4.EventHandshakeSucceeded:
					open[a]++
					trace = append(trace, "+"+a)
				case zmq4.EventDisconnected, zmq4.EventClosed:
					open[a]--
					kind := "-D"
					if ev.Type == zmq4.EventClosed {
						kind = "-C"
					}
					if ev.Err != nil {
						kind += "(" + ev.Err.Error() + ")"
					}
					trace = append(trace, kind+a)
					if open[a] < 0 {
						r.fail("EVENT-EXTRA", "%s: final event for %s without a connection (or twice); trace %v", m.name, a, stressTail(trace))
						open[a] = 0
					}
				case zmq4.EventMonitorStopped:
					stopped++
				default:
					trace = append(trace, fmt.Sprintf("e%d:%s", ev.Type, a))
				}
			case <-deadline:
				r.fail("EVENT", "%s: monitor channel not closed 10s after Close", m.name)
				break drain
			}
		}
		if closed && stopped != 1 {
			r.fail("EVENT", "%s: %d EventMonitorStopped", m.name, stopped)
		}
		for a, n := range open {
			if n > 0 {
				r.fail("EVENT-MISSING", "%s: %d connection(s) to %s without a final event; trace %v", m.name, n, a, stressTail(trace))
			}
		}
	}
}

func stressTail(s []string) []string {
	if len(s) > 24 {
		return s[len(s)-24:]
	}
	return s
}

// ---------------------------------------------------------------- proxy

// stressProxy forwards tcp connections to target; cut() breaks all of them.
type stressProxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
	closed bool
}

func stressNewProxy(target string) (*stressProxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &stressProxy{ln: ln, target: strings.TrimPrefix(target, "tcp://"), conns: map[net.Conn]struct{}{}}
	p.wg.Add(1)
	go p.accept()
	return p, nil
}

func (p *stressProxy) addr() string { return "tcp://" + p.ln.Addr().String() }

func (p *stressProxy) accept() {
	defer p.wg.Done()
	for {
		a, err := p.ln.Accept()
		if err != nil {
			return
		}
		b, err := net.DialTimeout("tcp", p.target, 2*time.Second)
		if err != nil {
			a.Close()
			continue
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			a.Close()
			b.Close()
			return
		}
		p.conns[a], p.conns[b] = struct{}{}, struct{}{}
		p.mu.Unlock()
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			half := make(chan struct{})
			go func() {
				defer close(half)
				io.Copy(a, b) //nolint:errcheck
				if t, ok := a.(*net.TCPConn); ok {
					t.CloseWrite() //nolint:errcheck
				}
			}()
			io.Copy(b, a) //nolint:errcheck
			if t, ok := b.(*net.TCPConn); ok {
				t.CloseWrite() //nolint:errcheck
			}
			<-half
			a.Close()
			b.Close()
			p.mu.Lock()
			delete(p.conns, a)
			delete(p.conns, b)
			p.mu.Unlock()
		}()
	}
}

func (p *stressProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		c.Close()
	}
}

func (p *stressProxy) close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	p.ln.Close()
	p.cut()
	p.wg.Wait()
}

func stressFreeTCP() string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	return "tcp://" + ln.Addr().String()
}

// ---------------------------------------------------------------- recording

// stressSink records what one receiving end got: "<stream>/<seq>" payloads.
type stressSink struct {
	r       *stressRun
	name    string
	ordered bool // single consumer and no kills: order per stream is checked

	mu    sync.Mutex
	last  map[string]int
	seen  map[string]map[int]bool
	total atomic.Int64
}

func (r *stressRun) sink(name string, ordered bool) *stressSink {
	return &stressSink{r: r, name: name, ordered: ordered, last: map[string]int{}, seen: map[string]map[int]bool{}}
}

func stressPayload(stream string, seq int) []byte {
	return []byte(stream + "/" + strconv.Itoa(seq))
}

func stressParse(b []byte) (string, int, bool) {
	i := bytes.LastIndexByte(b, '/')
	if i < 0 {
		return "", 0, false
	}
	n, err := strconv.Atoi(string(b[i+1:]))
	return string(b[:i]), n, err == nil
}

// got records one received message; payload is its last frame.
func (s *stressSink) got(msg zmq4.Message, err error) {
	if err != nil {
		return
	}
	if len(msg) == 0 {
		s.r.fail("NILMSG", "%s: Recv returned message %#v with a nil error", s.name, msg)
		return
	}
	stream, seq, ok := stressParse(msg[len(msg)-1])
	if !ok {
		s.r.fail("GARBAGE", "%s: unexpected message %q", s.name, msg)
		return
	}
	s.total.Add(1)
	s.r.delivered.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.seen[stream]
	if m == nil {
		m = map[int]bool{}
		s.seen[stream] = m
		s.last[stream] = -1
	}
	if m[seq] {
		s.r.fail("DUP", "%s: %s/%d received twice", s.name, stream, seq)
	}
	m[seq] = true
	if s.ordered && seq < s.last[stream] {
		s.r.fail("ORDER", "%s: %s/%d received after %s/%d", s.name, stream, seq, stream, s.last[stream])
	}
	if seq > s.last[stream] {
		s.last[stream] = seq
	}
}

func (s *stressSink) missing(stream string, from, to int) (n int, first int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	first = -1
	for i := from; i < to; i++ {
		if !s.seen[stream][i] {
			if first < 0 {
				first = i
			}
			n++
		}
	}
	return n, first
}

// gaps reports a missing message that is followed by a received one.
func (s *stressSink) gap(stream string, to int) (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hi := s.last[stream]
	if s.seen[stream] == nil {
		return 0, false
	}
	for i := 0; i < hi && i < to; i++ {
		if !s.seen[stream][i] {
			return i, true
		}
	}
	return 0, false
}

// stressStream is one sender's numbered messages.
type stressStream struct {
	name      string
	acked     atomic.Int64 // Send returned nil for 0..acked-1
	quietFrom atomic.Int64 // from here on nothing may be lost
	mode      int          // how it ends: stressDrain, stressLingerClose, stressAbrupt
	stopped   atomic.Bool  // its socket was closed under it
	peerGone  *atomic.Bool // set when its only peer is closed on purpose
}

const (
	stressDrain       = iota // wait for delivery, then Close
	stressLingerClose        // Close at once with an unlimited linger
	stressAbrupt             // Close at some point, linger 0
)

type stressSender interface {
	Send(context.Context, zmq4.Message) error
}

type stressReceiver interface {
	Recv(context.Context) (zmq4.Message, error)
}

type stressCloser interface{ Close() error }

// pump sends n more messages of st. A Send that fails is repeated with the same
// number: a failed Send must not have queued anything. It reports false if the
// socket closed or nothing could be sent for 15 s.
func (r *stressRun) pump(s stressSender, st *stressStream, n int, rng *rand.Rand, short bool, wrap func([]byte) zmq4.Message) bool {
	lastOK := time.Now()
	for i := 0; i < n; {
		seq := int(st.acked.Load())
		d := 2 * time.Second
		if short && rng.Intn(3) == 0 {
			d = time.Duration(50+rng.Intn(3000)) * time.Microsecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), d)
		var err error
		r.op("Send "+st.name, func() { err = s.Send(ctx, wrap(stressPayload(st.name, seq))) })
		cancel()
		switch {
		case err == nil:
			st.acked.Add(1)
			i++
			lastOK = time.Now()
		case errors.Is(err, zmq4.ErrClosed):
			st.stopped.Store(true)
			return false
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, zmq4.ErrNoRoute):
			if st.peerGone != nil && st.peerGone.Load() {
				st.stopped.Store(true)
				return false
			}
			if time.Since(lastOK) > 8*time.Second {
				r.fail("SEND-STUCK", "%s: no Send succeeded for 8s at seq %d (last error %v)", st.name, seq, err)
				return false
			}
			if errors.Is(err, zmq4.ErrNoRoute) {
				time.Sleep(time.Millisecond)
			}
		default:
			r.fail("SEND-ERR", "%s: Send = %v", st.name, err)
			return false
		}
		if rng.Intn(64) == 0 {
			runtime.Gosched()
		}
	}
	return true
}

// consume reads from s into sink until stop is closed or the socket closes.
// mode 0: plain Recv; mode 1: Poll then Recv (single consumer only).
func (r *stressRun) consume(what string, sock any, sink *stressSink, stop <-chan struct{}, rng *rand.Rand, poll, short bool, each func(zmq4.Message)) {
	s := sock.(stressReceiver)
	var poller *zmq4.Poller
	if poll {
		poller = zmq4.NewPoller()
		if err := poller.Add(sock, zmq4.POLLIN); err != nil {
			r.fail("POLL", "%s: Add = %v", what, err)
			return
		}
	}
	for {
		select {
		case <-stop:
			return
		default:
		}
		d := 100 * time.Millisecond
		if short && rng.Intn(2) == 0 {
			d = time.Duration(20+rng.Intn(2000)) * time.Microsecond
		}
		if poller != nil {
			var evs []zmq4.Event
			var err error
			r.op("Poll "+what, func() { evs, err = poller.Poll(d) })
			if errors.Is(err, zmq4.ErrClosed) {
				return
			}
			if err != nil {
				r.fail("POLL", "%s: Poll = %v", what, err)
				return
			}
			if len(evs) == 0 {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			var msg zmq4.Message
			r.op("Recv "+what, func() { msg, err = s.Recv(ctx) })
			cancel()
			if errors.Is(err, context.DeadlineExceeded) {
				r.fail("POLL", "%s: Poll reported POLLIN, Recv then blocked for 3s (single consumer)", what)
				continue
			}
			if errors.Is(err, zmq4.ErrClosed) {
				return
			}
			sink.got(msg, err)
			if err == nil && each != nil && len(msg) > 0 {
				each(msg)
			}
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), d)
		var msg zmq4.Message
		var err error
		r.op("Recv "+what, func() { msg, err = s.Recv(ctx) })
		cancel()
		switch {
		case err == nil:
			sink.got(msg, nil)
			if each != nil && len(msg) > 0 {
				each(msg)
			}
		case errors.Is(err, zmq4.ErrClosed):
			return
		case errors.Is(err, context.DeadlineExceeded):
		default:
			r.fail("RECV-ERR", "%s: Recv = %v", what, err)
			return
		}
	}
}

// awaitDelivery waits until sink has everything the streams must deliver, or
// nothing has arrived for idle.
func stressAwait(sink *stressSink, streams []*stressStream, kills bool, idle time.Duration) {
	last, since := sink.total.Load(), time.Now()
	for {
		done := true
		for _, st := range streams {
			if st.mode == stressAbrupt || st.stopped.Load() {
				continue
			}
			if n, _ := sink.missing(st.name, int(st.quietFrom.Load()), int(st.acked.Load())); n > 0 {
				done = false
				break
			}
		}
		if done {
			return
		}
		if n := sink.total.Load(); n != last {
			last, since = n, time.Now()
		} else if time.Since(since) > idle {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// checkLoss applies the loss rules to one stream as seen by sink.
func (r *stressRun) checkLoss(sink *stressSink, st *stressStream, kills bool) {
	acked := int(st.acked.Load())
	if st.mode == stressAbrupt || st.stopped.Load() {
		if !kills {
			if at, ok := sink.gap(st.name, acked); ok {
				r.fail("LOSS-GAP", "%s: %s/%d missing although later ones arrived, no connection was cut", sink.name, st.name, at)
			}
		}
		return
	}
	from := int(st.quietFrom.Load())
	if n, first := sink.missing(st.name, from, acked); n > 0 {
		r.fail("LOSS", "%s: %d of %s/%d..%d missing (first %d); kills=%v mode=%d", sink.name, n, st.name, from, acked-1, first, kills, st.mode)
	}
	if !kills {
		return
	}
	// Chaos part: loss is allowed, nothing to check beyond order and duplicates.
}

// killer cuts the proxies n times while the chaos phase runs.
func (r *stressRun) killer(proxies []*stressProxy, n int, rng *rand.Rand) <-chan struct{} {
	done := make(chan struct{})
	if n == 0 || len(proxies) == 0 {
		close(done)
		return done
	}
	seed := rng.Int63()
	r.actor("killer", func() {
		defer close(done)
		rng := rand.New(rand.NewSource(seed))
		select { // no cut before every Connect has returned: it would fail
		case <-r.armed:
		case <-time.After(10 * time.Second):
		}
		for i := 0; i < n; i++ {
			time.Sleep(time.Duration(2+rng.Intn(40)) * time.Millisecond)
			if rng.Intn(3) == 0 {
				for _, p := range proxies {
					p.cut()
				}
			} else {
				proxies[rng.Intn(len(proxies))].cut()
			}
		}
	})
	return done
}

const stressSettle = 600 * time.Millisecond

// ---------------------------------------------------------------- wiring

type stressNet struct {
	r       *stressRun
	tcp     bool
	proxied bool
	proxies []*stressProxy
}

// endpoint returns where the binder binds and where the connector connects.
func (n *stressNet) endpoint() (bind, connect string) {
	if !n.tcp {
		a := fmt.Sprintf("inproc://stress-%d-%d", n.r.seed, n.r.seq.Add(1))
		return a, a
	}
	a := stressFreeTCP()
	if !n.proxied {
		return a, a
	}
	p, err := stressNewProxy(a)
	if err != nil {
		panic(err)
	}
	n.proxies = append(n.proxies, p)
	return a, p.addr()
}

func (n *stressNet) close() {
	for _, p := range n.proxies {
		p.close()
	}
}

type stressBinder interface {
	Bind(context.Context, string) error
}

type stressConnector interface {
	Connect(context.Context, string) error
}

func (r *stressRun) bind(what string, s stressBinder, addr string) bool {
	var err error
	ok := r.call("Bind "+what, 15*time.Second, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = s.Bind(ctx, addr)
	})
	if ok && err != nil {
		r.fail("SETUP", "%s: Bind(%s) = %v", what, addr, err)
		return false
	}
	return ok
}

func (r *stressRun) connect(what string, s stressConnector, addr string) bool {
	var err error
	ok := r.call("Connect "+what, 15*time.Second, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		err = s.Connect(ctx, addr)
	})
	if ok && err != nil {
		if errors.Is(err, zmq4.ErrClosed) {
			return false
		}
		if strings.Contains(err.Error(), "can't assign requested address") {
			// The machine ran out of ephemeral ports: not the library's doing.
			r.env.Add(1)
			time.Sleep(50 * time.Millisecond)
			return false
		}
		r.fail("SETUP", "%s: Connect(%s) = %v", what, addr, err)
		return false
	}
	return ok
}

// stressTCP picks the transport: tcp once in oneIn, unless STRESS_TCP forces it.
func stressTCP(rng *rand.Rand, oneIn int) bool {
	pick := rng.Intn(oneIn) == 0
	switch os.Getenv("STRESS_TCP") {
	case "1":
		return true
	case "0":
		return false
	}
	return pick
}

func (r *stressRun) closeSock(what string, s stressCloser) {
	r.call("Close "+what, 12*time.Second, func() { s.Close() })
}

// common random configuration
type stressCfg struct {
	tcp, proxied bool
	kills        int
	hwm          int
	poll         bool
	consumers    int
	shortRecv    bool
	shortSend    bool
	chaos, quiet int
	reconnect    bool
}

func stressRandCfg(rng *rand.Rand) stressCfg {
	c := stressCfg{tcp: stressTCP(rng, 2), reconnect: true}
	if c.tcp {
		c.proxied = rng.Intn(4) != 0
		if c.proxied && rng.Intn(3) != 0 {
			c.kills = 1 + rng.Intn(5)
		}
	}
	if c.kills == 0 && rng.Intn(4) == 0 {
		c.reconnect = false
	}
	if n := int(stressEnv("STRESS_KILLS", 0)); n > 0 {
		c.tcp, c.proxied, c.kills, c.reconnect = true, true, n, true
	}
	c.hwm = []int{1, 2, 3, 8, 64, 1000}[rng.Intn(6)]
	switch rng.Intn(4) {
	case 0:
		c.poll, c.consumers = true, 1
	case 1:
		c.consumers = 2 + rng.Intn(2)
	default:
		c.consumers = 1
	}
	c.shortRecv = rng.Intn(2) == 0
	c.shortSend = rng.Intn(2) == 0
	c.chaos = 40 + rng.Intn(300)
	c.quiet = 20 + rng.Intn(100)
	return c
}

func (c stressCfg) String() string {
	return fmt.Sprintf("tcp=%v proxied=%v kills=%d hwm=%d poll=%v consumers=%d shortRecv=%v shortSend=%v chaos=%d quiet=%d reconnect=%v",
		c.tcp, c.proxied, c.kills, c.hwm, c.poll, c.consumers, c.shortRecv, c.shortSend, c.chaos, c.quiet, c.reconnect)
}

func (r *stressRun) opts(c stressCfg, name string, mode int) []zmq4.Option {
	o := []zmq4.Option{zmq4.WithSndHWM(c.hwm), zmq4.WithRcvHWM(c.hwm), r.mon(name)}
	if c.reconnect {
		o = append(o, stressReconnect(10*time.Millisecond, 40*time.Millisecond)...)
	} else {
		o = append(o, stressReconnect(0, 0)...)
	}
	if mode == stressLingerClose {
		o = append(o, zmq4.WithLinger(-1))
	}
	return o
}

func stressMode(rng *rand.Rand) int {
	switch n := rng.Intn(5); {
	case n < 2:
		return stressDrain
	case n < 4:
		return stressLingerClose
	case n < 4:
		return stressDrain
	default:
		return stressAbrupt
	}
}

func stressPlain(b []byte) zmq4.Message { return zmq4.Message{b} }

// stream runs one sender's life: chaos messages, the quiet phase after the last
// cut, and how it ends. sent is closed when it has stopped sending.
func (r *stressRun) stream(s stressSender, st *stressStream, c stressCfg, rng *rand.Rand, killed <-chan struct{}, wrap func([]byte) zmq4.Message) {
	if !r.pump(s, st, c.chaos, rng, c.shortSend, wrap) {
		return
	}
	<-killed
	if c.kills > 0 {
		time.Sleep(stressSettle)
		st.quietFrom.Store(st.acked.Load())
	}
	r.pump(s, st, c.quiet, rng, c.shortSend, wrap)
}

// abrupt closes s at a random moment of its stream.
func (r *stressRun) abrupt(what string, s stressCloser, rng *rand.Rand, gone ...*atomic.Bool) {
	d := time.Duration(rng.Intn(30000)) * time.Microsecond
	r.actor("abrupt "+what, func() {
		time.Sleep(d)
		for _, g := range gone {
			g.Store(true) // before: whoever sends to it may stop from now on
		}
		r.closeSock(what+" (abrupt)", s)
	})
}

// ---------------------------------------------------------------- pipeline

func stressPipeline(r *stressRun, rng *rand.Rand) string {
	c := stressRandCfg(rng)
	nS := 1 + rng.Intn(4)
	pullBinds := rng.Intn(3) != 0
	abruptPull := rng.Intn(5) == 0
	lateBind := !c.tcp && rng.Intn(2) == 0
	desc := fmt.Sprintf("%v senders=%d pullBinds=%v abruptPull=%v lateBind=%v", c, nS, pullBinds, abruptPull, lateBind)

	nw := &stressNet{r: r, tcp: c.tcp, proxied: c.proxied}
	pull := zmq4.NewPULL(r.opts(c, "pull", stressDrain)...)
	sink := r.sink("pull", c.consumers == 1 && c.kills == 0)
	pullGone := &atomic.Bool{}

	type sender struct {
		s    *zmq4.PUSH
		st   *stressStream
		bind string
		conn string
	}
	senders := make([]*sender, nS)
	var sharedBind, sharedConn string
	if pullBinds {
		sharedBind, sharedConn = nw.endpoint()
	}
	for i := range senders {
		st := &stressStream{name: r.name("p"), mode: stressMode(rng)}
		if abruptPull && st.mode == stressLingerClose {
			st.mode = stressDrain // an unlimited linger waits for a reader for ever
		}
		if abruptPull {
			st.peerGone = pullGone
		}
		sd := &sender{st: st, s: zmq4.NewPUSH(r.opts(c, st.name, st.mode)...)}
		if pullBinds {
			sd.conn = sharedConn
		} else {
			sd.bind, sd.conn = nw.endpoint()
		}
		senders[i] = sd
	}

	// Wiring. Over inproc a Connect may come before its Bind.
	bindAll := func() bool {
		if pullBinds {
			return r.bind("pull", pull, sharedBind)
		}
		for _, sd := range senders {
			if !r.bind(sd.st.name, sd.s, sd.bind) {
				return false
			}
		}
		return true
	}
	if !lateBind && !bindAll() {
		return desc
	}
	if lateBind {
		wait := time.Duration(rng.Intn(3000)) * time.Microsecond
		r.actor("late bind", func() {
			time.Sleep(wait)
			bindAll()
		})
	}

	stop := make(chan struct{})
	var consumers sync.WaitGroup
	for i := 0; i < c.consumers; i++ {
		seed := rng.Int63()
		consumers.Add(1)
		r.actor("pull consumer", func() {
			defer consumers.Done()
			r.consume("pull", pull, sink, stop, rand.New(rand.NewSource(seed)), c.poll, c.shortRecv, nil)
		})
	}

	killed := r.killer(nw.proxies, c.kills, rng)
	var sending, wired sync.WaitGroup
	wired.Add(len(senders))
	go func() { wired.Wait(); r.arm() }()
	for _, sd := range senders {
		seed := rng.Int63()
		sending.Add(1)

		early := pullBinds && rng.Intn(2) == 0 // Close may hit its own Connect
		if sd.st.mode == stressAbrupt && early {
			r.abrupt(sd.st.name, sd.s, rng)
		}
		r.actor("pusher "+sd.st.name, func() {
			defer sending.Done()
			rng := rand.New(rand.NewSource(seed))
			var ok bool
			if pullBinds {
				ok = r.connect(sd.st.name, sd.s, sd.conn)
			} else {
				ok = r.connect("pull->"+sd.st.name, pull, sd.conn)
			}
			wired.Done()
			if !ok {
				sd.st.stopped.Store(true)
				return
			}
			if sd.st.mode == stressAbrupt && !early {
				r.abrupt(sd.st.name, sd.s, rng)
			}
			r.stream(sd.s, sd.st, c, rng, killed, stressPlain)
			if sd.st.mode == stressLingerClose {
				r.closeSock(sd.st.name+" (linger)", sd.s)
			}
		})
	}
	if abruptPull {
		wired.Wait()
		r.abrupt("pull", pull, rng, pullGone)
	}
	if !r.call("senders", 40*time.Second, sending.Wait) {
		return desc
	}
	streams := make([]*stressStream, len(senders))
	for i, sd := range senders {
		streams[i] = sd.st
	}
	if !abruptPull {
		stressAwait(sink, streams, c.kills > 0, 4*time.Second)
	}
	for _, sd := range senders {
		r.closeSock(sd.st.name, sd.s)
	}
	if rng.Intn(2) == 0 {
		close(stop)
		r.call("consumers", 12*time.Second, consumers.Wait)
		r.closeSock("pull", pull)
	} else {
		r.closeSock("pull", pull)
		close(stop)
	}
	r.waitActors("pipeline")
	nw.close()
	if !abruptPull {
		for _, st := range streams {
			r.checkLoss(sink, st, c.kills > 0)
		}
	}
	return desc
}

// ---------------------------------------------------------------- dealer / router

func stressDealer(r *stressRun, rng *rand.Rand) string {
	c := stressRandCfg(rng)
	nD := 1 + rng.Intn(3)
	routerBinds := rng.Intn(3) != 0
	explicit := rng.Intn(2) == 0
	handover := rng.Intn(3) == 0
	desc := fmt.Sprintf("%v dealers=%d routerBinds=%v explicitID=%v handover=%v", c, nD, routerBinds, explicit, handover)

	nw := &stressNet{r: r, tcp: c.tcp, proxied: c.proxied}
	ro := r.opts(c, "router", stressDrain)
	if handover {
		ro = append(ro, zmq4.WithRouterHandover())
	}
	router := zmq4.NewROUTER(ro...)
	atRouter := r.sink("router", c.consumers == 1 && c.kills == 0)

	type dealer struct {
		s     *zmq4.DEALER
		st    *stressStream
		echo  *stressSink
		bind  string
		conn  string
		ready chan struct{}
	}
	dealers := make([]*dealer, nD)
	var sharedBind, sharedConn string
	if routerBinds {
		sharedBind, sharedConn = nw.endpoint()
		if !r.bind("router", router, sharedBind) {
			return desc
		}
	}
	for i := range dealers {
		st := &stressStream{name: r.name("d"), mode: stressMode(rng)}
		if st.mode == stressLingerClose {
			st.mode = stressDrain // the echo has to come back first
		}
		o := r.opts(c, st.name, st.mode)
		if explicit {
			o = append(o, zmq4.WithIdentity([]byte("id-"+st.name)))
		}
		d := &dealer{st: st, s: zmq4.NewDEALER(o...), echo: r.sink("echo-"+st.name, c.consumers == 1 && c.kills == 0), ready: make(chan struct{})}
		if routerBinds {
			d.conn = sharedConn
		} else {
			d.bind, d.conn = nw.endpoint()
			if !r.bind(st.name, d.s, d.bind) {
				return desc
			}
		}
		dealers[i] = d
		desc += fmt.Sprintf(" %s:mode%d", st.name, st.mode)
	}

	// The router echoes every message to where it came from.
	var echoLost atomic.Int64
	var lostBy, firstLost, down sync.Map // per stream
	stop := make(chan struct{})
	var consumers sync.WaitGroup
	for i := 0; i < c.consumers; i++ {
		seed := rng.Int63()
		consumers.Add(1)
		r.actor("router consumer", func() {
			defer consumers.Done()
			r.consume("router", router, atRouter, stop, rand.New(rand.NewSource(seed)), c.poll, c.shortRecv, func(msg zmq4.Message) {
				// While a connection is cut the queue kept for its peer fills up. A
				// router that then waits in Send does not read, and so (as
				// documented) delays the reconnect: do not wait long.
				stream, _, _ := stressParse(msg[len(msg)-1])
				// The same holds for a dealer that was closed on purpose: the router
				// keeps a queue for the endpoint it connected to, and waits on it.
				tries, wait := 1, time.Second
				if c.kills > 0 {
					wait = 30 * time.Millisecond
				}
				{
					if _, isDown := down.Load(stream); isDown {
						wait = 200 * time.Microsecond
					}
				}
				for try := 0; try < tries; try++ {
					ctx, cancel := context.WithTimeout(context.Background(), wait)
					var err error
					r.op("router Send", func() { err = router.Send(ctx, msg) })
					cancel()
					if err == nil {
						down.Delete(stream)
						return
					}
					down.Store(stream, true)
					if errors.Is(err, zmq4.ErrClosed) {
						return
					}
					if !errors.Is(err, zmq4.ErrNoRoute) && !errors.Is(err, context.DeadlineExceeded) {
						r.fail("SEND-ERR", "router: Send = %v", err)
						return
					}
					if errors.Is(err, zmq4.ErrNoRoute) {
						break
					}
				}
				echoLost.Add(1)
				if stream, seq, ok := stressParse(msg[len(msg)-1]); ok {
					n, _ := lostBy.LoadOrStore(stream, new(atomic.Int64))
					if n.(*atomic.Int64).Add(1) == 1 {
						firstLost.Store(stream, seq)
					}
				}
			})
		})
	}

	killed := r.killer(nw.proxies, c.kills, rng)
	var wired sync.WaitGroup
	wired.Add(len(dealers))
	go func() { wired.Wait(); r.arm() }()
	var sending sync.WaitGroup
	stopEcho := make(chan struct{})
	var echoers sync.WaitGroup
	for _, d := range dealers {
		seed, seed2 := rng.Int63(), rng.Int63()
		sending.Add(1)
		echoers.Add(1)
		r.actor("dealer recv "+d.st.name, func() {
			defer echoers.Done()
			r.consume("dealer "+d.st.name, d.s, d.echo, stopEcho, rand.New(rand.NewSource(seed2)), false, c.shortRecv, nil)
		})
		r.actor("dealer "+d.st.name, func() {
			defer sending.Done()
			rng := rand.New(rand.NewSource(seed))
			var ok bool
			if routerBinds {
				ok = r.connect(d.st.name, d.s, d.conn)
			} else {
				ok = r.connect("router->"+d.st.name, router, d.conn)
			}
			wired.Done()
			if !ok {
				d.st.stopped.Store(true)
				return
			}
			if d.st.mode == stressAbrupt {
				r.abrupt(d.st.name, d.s, rng)
			}
			r.stream(d.s, d.st, c, rng, killed, stressPlain)
		})
	}
	if !r.call("senders", 40*time.Second, sending.Wait) {
		return desc
	}
	streams := make([]*stressStream, len(dealers))
	for i, d := range dealers {
		streams[i] = d.st
	}
	stressAwait(atRouter, streams, c.kills > 0, 4*time.Second)
	for _, d := range dealers {
		stressAwait(d.echo, []*stressStream{d.st}, c.kills > 0, 3*time.Second)
	}
	lost := echoLost.Load()
	for _, d := range dealers {
		r.closeSock(d.st.name, d.s)
	}
	close(stopEcho)
	if rng.Intn(2) == 0 {
		close(stop)
		r.call("consumers", 12*time.Second, consumers.Wait)
		r.closeSock("router", router)
	} else {
		r.closeSock("router", router)
		close(stop)
	}
	r.waitActors("dealer")
	nw.close()
	for _, d := range dealers {
		r.checkLoss(atRouter, d.st, c.kills > 0)
		// The echo of a quiet-phase message can only be lost if the router said so.
		if d.st.mode == stressAbrupt || d.st.stopped.Load() {
			continue
		}
		_ = lost
		n, _ := lostBy.Load(d.st.name)
		if n == nil {
			r.checkLoss(d.echo, d.st, c.kills > 0)
		} else if c.kills == 0 {
			at, _ := firstLost.Load(d.st.name)
			r.fail("ROUTE", "router could not send %d echoes to live dealer %s (first %v) although no connection was cut", n.(*atomic.Int64).Load(), d.st.name, at)
		}
	}
	return desc
}

// ---------------------------------------------------------------- req / rep

func stressReqRep(r *stressRun, rng *rand.Rand) string {
	c := stressRandCfg(rng)
	nC := 1 + rng.Intn(3)
	withRouter := rng.Intn(3) == 0
	slow := rng.Intn(2) == 0
	giveUp := 1 + rng.Intn(60)
	desc := fmt.Sprintf("%v clients=%d server=%s slow=%v giveUpAfter=%d", c, nC, map[bool]string{false: "REP", true: "ROUTER"}[withRouter], slow, giveUp)

	nw := &stressNet{r: r, tcp: c.tcp, proxied: c.proxied}
	bindAt, connAt := nw.endpoint()
	var server interface {
		stressSender
		stressReceiver
		stressBinder
		stressCloser
	}
	if withRouter {
		server = zmq4.NewROUTER(r.opts(c, "server", stressDrain)...)
	} else {
		server = zmq4.NewREP(r.opts(c, "server", stressDrain)...)
	}
	if !r.bind("server", server, bindAt) {
		return desc
	}
	stop := make(chan struct{})
	var serving sync.WaitGroup
	serving.Add(1)
	srvSeed := rng.Int63()
	r.actor("server", func() {
		defer serving.Done()
		rng := rand.New(rand.NewSource(srvSeed))
		var poller *zmq4.Poller
		if c.poll {
			poller = zmq4.NewPoller()
			poller.Add(server, zmq4.POLLIN) //nolint:errcheck
		}
		for {
			select {
			case <-stop:
				return
			default:
			}
			if poller != nil {
				evs, err := poller.Poll(50 * time.Millisecond)
				if errors.Is(err, zmq4.ErrClosed) {
					return
				}
				if len(evs) == 0 {
					continue
				}
			}
			d := 50 * time.Millisecond
			if poller != nil {
				d = 3 * time.Second
			} else if c.shortRecv && rng.Intn(2) == 0 {
				d = time.Duration(20+rng.Intn(2000)) * time.Microsecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), d)
			var msg zmq4.Message
			var err error
			r.op("server Recv", func() { msg, err = server.Recv(ctx) })
			cancel()
			if errors.Is(err, zmq4.ErrClosed) {
				return
			}
			if errors.Is(err, context.DeadlineExceeded) {
				if poller != nil {
					r.fail("POLL", "server: Poll reported POLLIN, Recv then blocked for 3s")
				}
				continue
			}
			if err != nil {
				r.fail("RECV-ERR", "server: Recv = %v", err)
				return
			}
			if msg == nil {
				r.fail("NILMSG", "server: Recv returned a nil message with a nil error")
				continue
			}
			if slow && rng.Intn(4) == 0 {
				time.Sleep(time.Duration(rng.Intn(3000)) * time.Microsecond)
			}
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				r.op("server Send", func() { err = server.Send(ctx, msg) })
				cancel()
				if !errors.Is(err, context.DeadlineExceeded) || withRouter {
					break
				}
				select {
				case <-stop:
					return
				default:
				}
			}
			if errors.Is(err, zmq4.ErrClosed) {
				return
			}
			if err != nil && !errors.Is(err, zmq4.ErrNoRoute) && !errors.Is(err, context.DeadlineExceeded) {
				r.fail("SEND-ERR", "server: Send = %v", err)
			}
		}
	})

	killed := r.killer(nw.proxies, c.kills, rng)
	r.arm()
	var clients sync.WaitGroup
	var socks sync.Map
	for i := 0; i < nC; i++ {
		seed := rng.Int63()
		id := r.name("c")
		clients.Add(1)
		r.actor("client "+id, func() {
			defer clients.Done()
			rng := rand.New(rand.NewSource(seed))
			gen := 0
			newReq := func() *zmq4.REQ {
				gen++
				s := zmq4.NewREQ(r.opts(c, fmt.Sprintf("%s.%d", id, gen), stressDrain)...)
				socks.Store(s, true)
				// A cut can hit the handshake; only then may Connect fail.
				for try := 0; ; try++ {
					ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
					var err error
					ok := r.call("Connect "+id, 15*time.Second, func() { err = s.Connect(ctx, connAt) })
					cancel()
					if ok && err == nil {
						return s
					}
					if !ok || c.kills == 0 || try > 50 {
						r.fail("SETUP", "%s: Connect = %v", id, err)
						return nil
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
			req := newReq()
			if req == nil {
				return
			}
			var poller *zmq4.Poller
			usePoll := rng.Intn(3) == 0
			total := c.chaos/4 + c.quiet/4
			quiet := false
			for seq := 0; seq < total; seq++ {
				if !quiet && seq >= c.chaos/4 {
					<-killed
					if c.kills > 0 {
						time.Sleep(stressSettle)
					}
					quiet = true
				}
				payload := stressPayload(fmt.Sprintf("%s.%d", id, gen), seq)
				sendBy := time.Now().Add(15 * time.Second)
				for {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					var err error
					r.op("req Send", func() { err = req.Send(ctx, zmq4.Message{payload}) })
					cancel()
					if err == nil {
						break
					}
					if !errors.Is(err, context.DeadlineExceeded) {
						r.fail("SEND-ERR", "%s: REQ.Send = %v", id, err)
						return
					}
					if time.Now().After(sendBy) {
						r.fail("SEND-STUCK", "%s: REQ.Send found no peer for 15s", id)
						return
					}
				}
				if usePoll {
					poller = zmq4.NewPoller()
					poller.Add(req, zmq4.POLLIN) //nolint:errcheck
				}
				tries := 0
				started := time.Now()
			recv:
				for {
					d := time.Duration(50+rng.Intn(4000)) * time.Microsecond
					if poller != nil {
						evs, err := poller.Poll(d)
						if err != nil {
							r.fail("POLL", "%s: Poll = %v", id, err)
							return
						}
						if len(evs) == 0 {
							tries++
							if tries < giveUp*4 && time.Since(started) < 10*time.Second {
								continue
							}
						}
						if len(evs) > 0 {
							d = 3 * time.Second
						}
					}
					ctx, cancel := context.WithTimeout(context.Background(), d)
					var msg zmq4.Message
					var err error
					r.op("req Recv", func() { msg, err = req.Recv(ctx) })
					cancel()
					switch {
					case err == nil:
						if msg == nil {
							r.fail("NILMSG", "%s: REQ.Recv returned a nil message with a nil error", id)
						} else if len(msg) != 1 || !bytes.Equal(msg[0], payload) {
							r.fail("REQ-MISMATCH", "%s: request %q answered by %q", id, payload, msg)
						}
						break recv
					case errors.Is(err, io.EOF):
						if c.kills == 0 {
							r.fail("REQ-EOF", "%s: REQ.Recv = EOF for %q although no connection was cut", id, payload)
						} else if quiet {
							r.fail("REQ-EOF", "%s: REQ.Recv = EOF for %q in the quiet phase", id, payload)
						}
						break recv
					case errors.Is(err, context.DeadlineExceeded):
						if poller != nil && d == 3*time.Second {
							r.fail("POLL", "%s: Poll reported POLLIN on REQ, Recv then blocked for 3s", id)
						}
						tries++
						if tries < giveUp*4 && time.Since(started) < 10*time.Second {
							continue
						}
						if (c.kills == 0 || quiet) && time.Since(started) >= 10*time.Second {
							r.fail("REQ-NOREPLY", "%s: no reply to %q within 10s, no connection was cut", id, payload)
						}
						// Give up on the request: a new socket.
						r.closeSock(id, req)
						if req = newReq(); req == nil {
							return
						}
						break recv
					default:
						r.fail("RECV-ERR", "%s: REQ.Recv = %v", id, err)
						return
					}
				}
			}
		})
	}
	if !r.call("clients", 45*time.Second, clients.Wait) {
		return desc
	}
	closeClients := func() {
		socks.Range(func(k, _ any) bool {
			r.closeSock("req", k.(*zmq4.REQ))
			return true
		})
	}
	if rng.Intn(2) == 0 {
		closeClients()
		close(stop)
		r.call("server", 12*time.Second, serving.Wait)
		r.closeSock("server", server)
	} else {
		r.closeSock("server", server)
		close(stop)
		closeClients()
	}
	r.waitActors("reqrep")
	nw.close()
	return desc
}

// ---------------------------------------------------------------- pair

func stressPair(r *stressRun, rng *rand.Rand) string {
	c := stressRandCfg(rng)
	c.consumers, c.poll = 1, rng.Intn(3) == 0
	desc := c.String()
	nw := &stressNet{r: r, tcp: c.tcp, proxied: c.proxied}
	bindAt, connAt := nw.endpoint()

	type end struct {
		s    *zmq4.PAIR
		st   *stressStream
		sink *stressSink
	}
	mk := func(n string) *end {
		st := &stressStream{name: r.name(n), mode: stressMode(rng)}
		if st.mode == stressLingerClose {
			st.mode = stressDrain
		}
		return &end{st: st, s: zmq4.NewPAIR(r.opts(c, st.name, st.mode)...), sink: r.sink("pair-"+n, c.kills == 0)}
	}
	a, b := mk("A"), mk("B")
	if a.st.mode == stressAbrupt && b.st.mode == stressAbrupt {
		b.st.mode = stressDrain
	}
	desc += fmt.Sprintf(" modeA=%d modeB=%d", a.st.mode, b.st.mode)
	lateBind := !c.tcp && rng.Intn(2) == 0
	if !lateBind {
		if !r.bind("A", a.s, bindAt) {
			return desc
		}
	} else {
		r.actor("late bind", func() {
			time.Sleep(time.Millisecond)
			r.bind("A", a.s, bindAt)
		})
	}
	if !r.connect("B", b.s, connAt) {
		r.closeSock("A", a.s)
		r.closeSock("B", b.s)
		r.waitActors("pair")
		nw.close()
		return desc
	}
	stop := make(chan struct{})
	var consumers, sending sync.WaitGroup
	killed := r.killer(nw.proxies, c.kills, rng)
	r.arm()
	if a.st.mode == stressAbrupt {
		b.st.peerGone = &atomic.Bool{}
	}
	if b.st.mode == stressAbrupt {
		a.st.peerGone = &atomic.Bool{}
	}
	for _, pr := range [][2]*end{{a, b}, {b, a}} {
		me, other := pr[0], pr[1]
		s1, s2 := rng.Int63(), rng.Int63()
		consumers.Add(1)
		r.actor("pair recv", func() {
			defer consumers.Done()
			r.consume("pair "+me.st.name, me.s, me.sink, stop, rand.New(rand.NewSource(s1)), c.poll, c.shortRecv, nil)
		})
		sending.Add(1)
		if me.st.mode == stressAbrupt {
			r.abrupt(me.st.name, me.s, rng, other.st.peerGone)
		}
		r.actor("pair send", func() {
			defer sending.Done()
			r.stream(me.s, me.st, c, rand.New(rand.NewSource(s2)), killed, stressPlain)
		})
	}
	if !r.call("senders", 40*time.Second, sending.Wait) {
		return desc
	}
	anyAbrupt := a.st.mode == stressAbrupt || b.st.mode == stressAbrupt
	if !anyAbrupt {
		stressAwait(b.sink, []*stressStream{a.st}, c.kills > 0, 4*time.Second)
		stressAwait(a.sink, []*stressStream{b.st}, c.kills > 0, 4*time.Second)
	}
	if rng.Intn(2) == 0 {
		close(stop)
		r.call("consumers", 12*time.Second, consumers.Wait)
		r.closeSock("A", a.s)
		r.closeSock("B", b.s)
	} else {
		r.closeSock("B", b.s)
		r.closeSock("A", a.s)
		close(stop)
	}
	r.waitActors("pair")
	nw.close()
	if !anyAbrupt {
		r.checkLoss(b.sink, a.st, c.kills > 0)
		r.checkLoss(a.sink, b.st, c.kills > 0)
	}
	return desc
}

// ---------------------------------------------------------------- driver

// stressFDs counts the open descriptors. The listing itself holds one or two while
// it runs; they are closed, and so not counted, by the time each is checked.
func stressFDs() int {
	n := 0
	for _, d := range stressFDList() {
		if !strings.Contains(d, ":nostat:") && !strings.HasPrefix(d, "0:") && !strings.HasPrefix(d, "1:") && !strings.HasPrefix(d, "2:") {
			n++
		}
	}
	return n
}

var stressScenarios = []struct {
	name string
	run  func(*stressRun, *rand.Rand) string
}{
	{"pipeline", stressPipeline},
	{"dealer", stressDealer},
	{"reqrep", stressReqRep},
	{"pair", stressPair},
}

func TestStress(t *testing.T) {
	base := stressEnv("STRESS_SEED", time.Now().UnixNano()%1_000_000_000)
	iters := int(stressEnv("STRESS_ITERS", 20))
	budget := time.Duration(stressEnv("STRESS_BUDGET", 75)) * time.Second
	only := os.Getenv("STRESS_SCEN")
	one := stressEnv("STRESS_ONE", -1)
	start := time.Now()
	t.Logf("stress base seed=%d iters=%d", base, iters)
	totals := map[string]int{}
	ran, failed, envSkipped := 0, 0, 0
	defer func() { t.Logf("stress: %d iterations skipped for lack of ephemeral ports", envSkipped) }()
	for i := 0; i < iters && time.Since(start) < budget; i++ {
		seed := base + int64(i)
		if one >= 0 {
			seed = one
		}
		rng := rand.New(rand.NewSource(seed))
		sc := stressScenarios[rng.Intn(len(stressScenarios))]
		if only != "" {
			found := false
			for _, s := range stressScenarios {
				if s.name == only || (!found && strings.Contains(s.name, only)) {
					sc, found = s, true
				}
			}
			if !found {
				t.Fatalf("no scenario %q", only)
			}
		}
		// Baseline for the leak check.
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
		g0, fd0 := runtime.NumGoroutine(), stressFDs()

		r := &stressRun{t: t, seed: seed, scen: sc.name, kinds: map[string]int{}, armed: make(chan struct{})}
		var desc string
		func() {
			defer r.recovered("scenario")
			desc = sc.run(r, rng)
		}()
		r.checkMonitors()

		// Goroutines and descriptors return to the baseline.
		var g1, fd1 int
		for end := time.Now().Add(8 * time.Second); ; {
			g1, fd1 = runtime.NumGoroutine(), stressFDs()
			if (g1 <= g0 && fd1 <= fd0) || time.Now().After(end) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if g1 > g0 {
			r.dump(fmt.Sprintf("goroutine leak %d -> %d", g0, g1))
			r.fail("LEAK-GOROUTINE", "%d goroutines before, %d after everything was closed", g0, g1)
		}
		if fd1 > fd0 {
			r.fail("LEAK-FD", "%d descriptors before, %d after everything was closed: %v", fd0, fd1, stressFDList())
		}
		ran++
		t.Logf("stress seed=%d scen=%s cfg=[%s] fails=%d", seed, sc.name, desc, len(r.fails))
		if n := r.env.Load(); n > 0 {
			// Loss checks do not hold for a stream that could not connect.
			t.Logf("stress seed=%d: %d connects failed for lack of ephemeral ports; iteration not counted", seed, n)
			envSkipped++
			continue
		}
		if len(r.kinds) > 0 {
			failed++
			for k, n := range r.kinds {
				totals[k] += n
			}
			for _, f := range r.fails {
				t.Errorf("STRESSFAIL seed=%d scen=%s %s", seed, sc.name, f)
			}
		}
		if r.hung.Load() {
			t.Logf("stress: stopping after a hang: goroutines left behind would spoil the next iterations")
			break
		}
		if one >= 0 {
			break
		}
	}
	t.Logf("stress summary: %d iterations, %d failed, kinds=%v, %v", ran, failed, totals, time.Since(start).Round(time.Millisecond))
}

// stressFDList describes the open descriptors (darwin: F_GETPATH and the file mode).
func stressFDList() []string {
	es, err := os.ReadDir("/dev/fd")
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range es {
		fd, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		var st syscall.Stat_t
		kind := "?"
		if syscall.Fstat(fd, &st) == nil {
			switch st.Mode & syscall.S_IFMT {
			case syscall.S_IFSOCK:
				kind = "socket"
			case syscall.S_IFIFO:
				kind = "fifo"
			case syscall.S_IFREG:
				kind = "file"
			case syscall.S_IFDIR:
				kind = "dir"
			case syscall.S_IFCHR:
				kind = "chr"
			default:
				kind = fmt.Sprintf("mode%o", st.Mode&syscall.S_IFMT)
			}
		} else {
			kind = "nostat"
		}
		buf := make([]byte, 1024)
		path := ""
		if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), 50 /* F_GETPATH */, uintptr(unsafe.Pointer(&buf[0]))); errno == 0 {
			path = string(buf[:bytes.IndexByte(buf, 0)])
		}
		out = append(out, fmt.Sprintf("%d:%s:%s", fd, kind, path))
	}
	return out
}

// arm lets the killer start: every Connect of the scenario has returned.
func (r *stressRun) arm() { r.armOnce.Do(func() { close(r.armed) }) }

func stressReconnect(min, max time.Duration) []zmq4.Option {
	return []zmq4.Option{zmq4.WithReconnect(min, max)}
}
