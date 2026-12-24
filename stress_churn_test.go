//go:build stress

package zmq4_test

// Churn scenarios for the stress stress harness: many short-lived sockets, so that
// connections end while messages are still queued, while a Recv is waiting, and
// while the other side is closing.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tomi77/zmq4"
)

func init() {
	stressScenarios = append(stressScenarios,
		struct {
			name string
			run  func(*stressRun, *rand.Rand) string
		}{"churnsink", stressChurnSink},
		struct {
			name string
			run  func(*stressRun, *rand.Rand) string
		}{"churnpairs", stressChurnPairs},
	)
}

type stressSock interface {
	stressBinder
	stressConnector
	stressCloser
}

func (r *stressRun) smallOpts(name string, hwm int, linger bool) []zmq4.Option {
	o := []zmq4.Option{zmq4.WithSndHWM(hwm), zmq4.WithRcvHWM(hwm), r.mon(name, 256)}
	o = append(o, stressReconnect(10*time.Millisecond, 40*time.Millisecond)...)
	if linger {
		o = append(o, zmq4.WithLinger(-1))
	}
	return o
}

// stressChurnSink: one long-lived receiver, and workers that each connect a new
// sender, send a few messages and close it at once (unlimited linger), over and
// over. Every message must arrive: the receiver reads what departed peers left.
func stressChurnSink(r *stressRun, rng *rand.Rand) string {
	c := stressRandCfg(rng)
	c.proxied, c.kills, c.tcp = false, 0, stressTCP(rng, 6)
	workers := 1 + rng.Intn(4)
	rounds := 5 + rng.Intn(30)
	maxMsgs := []int{1, 1, 3, 20, 60}[rng.Intn(5)]
	if n := int(stressEnv("STRESS_MAXMSGS", 0)); n > 0 {
		maxMsgs = n
	}
	if n := int(stressEnv("STRESS_CONSUMERS", 0)); n > 0 {
		c.consumers, c.poll = n, false
	}
	if c.consumers == 1 && !c.poll && rng.Intn(2) == 0 {
		c.consumers = 3 // departed peers are read by several receivers at once
	}
	if c.consumers > 1 && rng.Intn(3) != 0 {
		// Small queues that are left with messages in them.
		c.hwm, maxMsgs = []int{1, 2, 3, 8}[rng.Intn(4)], []int{20, 60}[rng.Intn(2)]
	}
	kind := []string{"PULL", "ROUTER", "DEALER"}[rng.Intn(3)]
	concurrentClose := rng.Intn(2) == 0
	desc := fmt.Sprintf("%v workers=%d rounds=%d maxMsgs=%d sink=%s concurrentClose=%v", c, workers, rounds, maxMsgs, kind, concurrentClose)

	nw := &stressNet{r: r, tcp: c.tcp}
	addr, _ := nw.endpoint()
	var sinkSock stressSock
	switch kind {
	case "PULL":
		sinkSock = zmq4.NewPULL(r.opts(c, "sink", stressDrain)...)
	case "ROUTER":
		sinkSock = zmq4.NewROUTER(r.opts(c, "sink", stressDrain)...)
	default:
		sinkSock = zmq4.NewDEALER(r.opts(c, "sink", stressDrain)...)
	}
	if !r.bind("sink", sinkSock, addr) {
		return desc
	}
	sink := r.sink("sink", c.consumers == 1 && c.kills == 0)
	stop := make(chan struct{})
	var consumers sync.WaitGroup
	for i := 0; i < c.consumers; i++ {
		seed := rng.Int63()
		consumers.Add(1)
		r.actor("sink consumer", func() {
			defer consumers.Done()
			r.consume("sink", sinkSock, sink, stop, rand.New(rand.NewSource(seed)), c.poll, c.shortRecv, nil)
		})
	}

	var mu sync.Mutex
	var streams []*stressStream
	var working sync.WaitGroup
	for w := 0; w < workers; w++ {
		seed := rng.Int63()
		working.Add(1)
		r.actor("churn worker", func() {
			defer working.Done()
			rng := rand.New(rand.NewSource(seed))
			for round := 0; round < rounds; round++ {
				st := &stressStream{name: r.name("s"), mode: stressLingerClose}
				var s interface {
					stressSock
					stressSender
				}
				o := r.smallOpts(st.name, c.hwm, true)
				switch kind {
				case "PULL":
					s = zmq4.NewPUSH(o...)
				default:
					s = zmq4.NewDEALER(o...)
				}
				mu.Lock()
				streams = append(streams, st)
				mu.Unlock()
				if !r.connect(st.name, s, addr) {
					r.closeSock(st.name, s)
					return
				}
				ok := r.pump(s, st, rng.Intn(maxMsgs+1), rng, c.shortSend, stressPlain)
				r.closeSock(st.name, s)
				if !ok {
					return
				}
			}
		})
	}
	if !r.call("workers", 40*time.Second, working.Wait) {
		return desc
	}
	mu.Lock()
	all := append([]*stressStream(nil), streams...)
	mu.Unlock()
	stressAwait(sink, all, false, 4*time.Second)
	if concurrentClose {
		r.closeSock("sink", sinkSock)
		close(stop)
	} else {
		close(stop)
		r.call("consumers", 12*time.Second, consumers.Wait)
		r.closeSock("sink", sinkSock)
	}
	r.waitActors("churnsink")
	nw.close()
	for _, st := range all {
		r.checkLoss(sink, st, false)
	}
	return desc
}

// stressChurnPairs: workers that each build a fresh pair of sockets per round,
// pass a few messages and close both ends in a random choreography while the
// receiver is still in Recv.
func stressChurnPairs(r *stressRun, rng *rand.Rand) string {
	workers := 1 + rng.Intn(4)
	rounds := 5 + rng.Intn(25)
	desc := fmt.Sprintf("workers=%d rounds=%d", workers, rounds)
	var working sync.WaitGroup
	for w := 0; w < workers; w++ {
		seed := rng.Int63()
		working.Add(1)
		r.actor("pair worker", func() {
			defer working.Done()
			rng := rand.New(rand.NewSource(seed))
			for round := 0; round < rounds; round++ {
				if rng.Intn(4) == 0 {
					stressReqRound(r, rng)
				} else {
					stressStreamRound(r, rng)
				}
			}
		})
	}
	r.call("workers", 40*time.Second, working.Wait)
	r.waitActors("churnpairs")
	return desc + fmt.Sprintf(" wired=%d delivered=%d", r.wired.Load(), r.delivered.Load())
}

// stressStreamRound: sender -> receiver, n messages, then a close choreography.
func stressStreamRound(r *stressRun, rng *rand.Rand) {
	tcp := stressTCP(rng, 5)
	hwm := []int{1, 2, 8, 1000}[rng.Intn(4)]
	n := rng.Intn(12)
	// 0: sender closes at once with an unlimited linger; the receiver must get
	//    everything, and closes right after a Recv that came back empty-handed.
	// 1: both close at about the same time.
	// 2: the receiver closes first.
	end := rng.Intn(3)
	senderBinds := rng.Intn(2) == 0
	kind := rng.Intn(4)
	what := fmt.Sprintf("round(kind=%d tcp=%v hwm=%d n=%d end=%d senderBinds=%v)", kind, tcp, hwm, n, end, senderBinds)

	st := &stressStream{name: r.name("r"), mode: stressLingerClose}
	so := r.smallOpts(what+"/snd", hwm, end == 0)
	ro := r.smallOpts(what+"/rcv", hwm, false)
	var snd interface {
		stressSock
		stressSender
	}
	var rcv interface {
		stressSock
		stressReceiver
	}
	switch kind {
	case 0:
		snd, rcv = zmq4.NewPUSH(so...), zmq4.NewPULL(ro...)
	case 1:
		snd, rcv = zmq4.NewPAIR(so...), zmq4.NewPAIR(ro...)
	case 2:
		snd, rcv = zmq4.NewDEALER(so...), zmq4.NewROUTER(ro...)
	default:
		snd, rcv = zmq4.NewDEALER(so...), zmq4.NewDEALER(ro...)
	}
	nw := &stressNet{r: r, tcp: tcp}
	addr, _ := nw.endpoint()
	binder, connector := stressSock(rcv), stressSock(snd)
	if senderBinds {
		binder, connector = snd, rcv
	}
	closeBoth := func() {
		r.closeSock(what+" snd", snd)
		r.closeSock(what+" rcv", rcv)
	}
	if !r.bind(what, binder, addr) || !r.connect(what, connector, addr) {
		closeBoth()
		return
	}
	sink := r.sink(what, true)
	var got atomic.Int64
	rcvDone := make(chan struct{})
	rseed := rng.Int63()
	go func() {
		defer close(rcvDone)
		defer r.recovered(what)
		rng := rand.New(rand.NewSource(rseed))
		deadline := time.Now().Add(6 * time.Second)
		for {
			d := time.Duration(20+rng.Intn(1500)) * time.Microsecond
			ctx, cancel := context.WithTimeout(context.Background(), d)
			var msg zmq4.Message
			var err error
			r.op("Recv "+what, func() { msg, err = rcv.Recv(ctx) })
			cancel()
			switch {
			case err == nil:
				sink.got(msg, nil)
				got.Add(1)
			case errors.Is(err, zmq4.ErrClosed):
				return
			case errors.Is(err, context.DeadlineExceeded):
				if end == 0 && (int(got.Load()) >= n || time.Now().After(deadline)) {
					// Recv may have seen the peer leave: close right away.
					r.closeSock(what+" rcv", rcv)
					return
				}
			default:
				r.fail("RECV-ERR", "%s: Recv = %v", what, err)
				return
			}
		}
	}()
	r.wired.Add(1)
	ok := r.pump(snd, st, n, rng, false, stressPlain)
	jitter := time.Duration(rng.Intn(300)) * time.Microsecond
	switch end {
	case 0:
		r.closeSock(what+" snd", snd)
		r.call("receiver "+what, 12*time.Second, func() { <-rcvDone })
	case 1:
		done := make(chan struct{})
		go func() {
			defer close(done)
			time.Sleep(jitter)
			r.closeSock(what+" rcv", rcv)
		}()
		time.Sleep(time.Duration(rng.Intn(300)) * time.Microsecond)
		r.closeSock(what+" snd", snd)
		<-done
	default:
		time.Sleep(jitter)
		r.closeSock(what+" rcv", rcv)
		r.closeSock(what+" snd", snd)
	}
	r.call("receiver "+what, 12*time.Second, func() { <-rcvDone })
	closeBoth() // idempotent
	if end == 0 && ok {
		r.checkLoss(sink, st, false)
	}
}

// stressReqRound: a few request/reply exchanges, then a request whose server goes
// away: Recv must end with the reply or io.EOF, and the client closes at once.
func stressReqRound(r *stressRun, rng *rand.Rand) {
	tcp := stressTCP(rng, 5)
	withRouter := rng.Intn(3) == 0
	reqBinds := rng.Intn(3) == 0
	n := rng.Intn(4)
	what := fmt.Sprintf("reqround(tcp=%v router=%v reqBinds=%v n=%d)", tcp, withRouter, reqBinds, n)
	name := r.name("q")
	req := zmq4.NewREQ(r.smallOpts(name+"/req", 8, false)...)
	var srv interface {
		stressSock
		stressSender
		stressReceiver
	}
	if withRouter {
		srv = zmq4.NewROUTER(r.smallOpts(name+"/srv", 8, false)...)
	} else {
		srv = zmq4.NewREP(r.smallOpts(name+"/srv", 8, false)...)
	}
	nw := &stressNet{r: r, tcp: tcp}
	addr, _ := nw.endpoint()
	binder, connector := stressSock(srv), stressSock(req)
	if reqBinds {
		binder, connector = req, srv
	}
	defer func() {
		r.closeSock(what+" req", req)
		r.closeSock(what+" srv", srv)
	}()
	if !r.bind(what, binder, addr) || !r.connect(what, connector, addr) {
		return
	}
	r.wired.Add(1)
	replyLast := rng.Intn(3) == 0
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		defer r.recovered(what)
		for i := 0; i <= n; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			msg, err := srv.Recv(ctx)
			cancel()
			if err != nil {
				if !errors.Is(err, zmq4.ErrClosed) {
					r.fail("RECV-ERR", "%s: server Recv = %v", what, err)
				}
				return
			}
			if msg == nil {
				r.fail("NILMSG", "%s: server Recv returned a nil message with a nil error", what)
				return
			}
			if i == n && !replyLast {
				break
			}
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			err = srv.Send(ctx, msg)
			cancel()
			if err != nil {
				if !errors.Is(err, zmq4.ErrClosed) {
					r.fail("SEND-ERR", "%s: server Send = %v", what, err)
				}
				return
			}
		}
		r.closeSock(what+" srv", srv)
	}()
	for i := 0; i <= n; i++ {
		payload := stressPayload(name, i)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := req.Send(ctx, zmq4.Message{payload})
		cancel()
		if err != nil {
			r.fail("SEND-ERR", "%s: REQ.Send #%d = %v", what, i, err)
			break
		}
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		var msg zmq4.Message
		r.op("REQ.Recv "+what, func() { msg, err = req.Recv(ctx) })
		cancel()
		last := i == n
		switch {
		case err == nil && msg == nil:
			r.fail("NILMSG", "%s: REQ.Recv returned a nil message with a nil error", what)
		case err == nil:
			if len(msg) != 1 || string(msg[0]) != string(payload) {
				r.fail("REQ-MISMATCH", "%s: request %q answered by %q", what, payload, msg)
			}
			if last && !replyLast {
				r.fail("REQ-MISMATCH", "%s: a reply %q to a request that was not answered", what, msg)
			}
		case errors.Is(err, io.EOF):
			// The server closes after its last Send, with linger 0: the last
			// reply may be discarded.
			if !last {
				r.fail("REQ-EOF", "%s: REQ.Recv #%d of %d = EOF while the server was still serving", what, i, n)
			}
		case errors.Is(err, context.DeadlineExceeded):
			r.fail("REQ-NOEOF", "%s: REQ.Recv #%d of %d still waiting 5s after the server answered or left", what, i, n)
		default:
			r.fail("RECV-ERR", "%s: REQ.Recv = %v", what, err)
		}
		if err != nil {
			break
		}
	}
	// Recv may just have learnt that the peer left: close at once.
	r.closeSock(what+" req", req)
	r.call("server "+what, 12*time.Second, func() { <-srvDone })
}
