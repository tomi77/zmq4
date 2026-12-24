package bench_test

// Scenarios beyond the four cross-library patterns. They use tomi77/zmq4
// directly, so they are not part of the comparison with other libraries.

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zmq4 "github.com/tomi77/zmq4"
)

var patternSizes = []int{64, 1024, 65536}

type msgSender interface {
	Send(context.Context, zmq4.Message) error
}

type msgReceiver interface {
	Recv(context.Context) (zmq4.Message, error)
}

type closer interface{ Close() error }

func must(b *testing.B, err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}

func closeAll(b *testing.B, socks ...closer) {
	b.Cleanup(func() {
		for _, s := range socks {
			_ = s.Close()
		}
	})
}

// drainAll receives until total messages have arrived over all receivers.
func drainAll(total int, receivers []msgReceiver) (wait func() error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	var got atomic.Int64
	var wg sync.WaitGroup
	for _, r := range receivers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if _, err := r.Recv(ctx); err != nil {
					return
				}
				if got.Add(1) == int64(total) {
					cancel()
				}
			}
		}()
	}
	return func() error {
		wg.Wait()
		cancel()
		if n := got.Load(); n < int64(total) {
			return fmt.Errorf("received %d of %d", n, total)
		}
		return nil
	}
}

// pipeline sends b.N messages spread over senders and waits for all of them.
func pipeline(b *testing.B, msg zmq4.Message, senders []msgSender, receivers []msgReceiver) {
	b.Helper()
	ctx := context.Background()
	size := 0
	for _, f := range msg {
		size += len(f)
	}
	b.SetBytes(int64(size))
	b.ReportAllocs()
	wait := drainAll(b.N, receivers)
	b.ResetTimer()
	var wg sync.WaitGroup
	for i, s := range senders {
		n := b.N / len(senders)
		if i < b.N%len(senders) {
			n++
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range n {
				if err := s.Send(ctx, msg); err != nil {
					b.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	err := wait()
	b.StopTimer()
	must(b, err)
}

func eachTransport(b *testing.B, sizes []int, fn func(b *testing.B, addr string, size int)) {
	for _, tr := range benchTransports {
		for _, sz := range sizes {
			b.Run(tr.name+"/"+humanSize(sz), func(b *testing.B) { fn(b, tr.addrFn(), sz) })
		}
	}
}

// PUSH to four PULLs.
func BenchmarkFanOut(b *testing.B) {
	eachTransport(b, patternSizes, func(b *testing.B, addr string, size int) {
		ctx := context.Background()
		push := zmq4.NewPUSH()
		must(b, push.Bind(ctx, addr))
		closeAll(b, push)
		var rs []msgReceiver
		for range 4 {
			pull := zmq4.NewPULL()
			must(b, pull.Connect(ctx, addr))
			closeAll(b, pull)
			rs = append(rs, pull)
		}
		time.Sleep(20 * time.Millisecond)
		pipeline(b, zmq4.NewMsg(make([]byte, size)), []msgSender{push}, rs)
	})
}

// Four PUSHes to one PULL.
func BenchmarkFanIn(b *testing.B) {
	eachTransport(b, patternSizes, func(b *testing.B, addr string, size int) {
		ctx := context.Background()
		pull := zmq4.NewPULL()
		must(b, pull.Bind(ctx, addr))
		closeAll(b, pull)
		var ss []msgSender
		for range 4 {
			push := zmq4.NewPUSH()
			must(b, push.Connect(ctx, addr))
			closeAll(b, push)
			ss = append(ss, push)
		}
		time.Sleep(20 * time.Millisecond)
		pipeline(b, zmq4.NewMsg(make([]byte, size)), ss, []msgReceiver{pull})
	})
}

// Eight goroutines sharing one PUSH.
func BenchmarkParallelSend(b *testing.B) {
	eachTransport(b, []int{64}, func(b *testing.B, addr string, size int) {
		ctx := context.Background()
		push, pull := zmq4.NewPUSH(), zmq4.NewPULL()
		must(b, push.Bind(ctx, addr))
		must(b, pull.Connect(ctx, addr))
		closeAll(b, push, pull)
		time.Sleep(10 * time.Millisecond)
		var ss []msgSender
		for range 8 {
			ss = append(ss, push)
		}
		pipeline(b, zmq4.NewMsg(make([]byte, size)), ss, []msgReceiver{pull})
	})
}

// Ten frames per message.
func BenchmarkMultipart(b *testing.B) {
	eachTransport(b, []int{64, 1024}, func(b *testing.B, addr string, size int) {
		ctx := context.Background()
		push, pull := zmq4.NewPUSH(), zmq4.NewPULL()
		must(b, push.Bind(ctx, addr))
		must(b, pull.Connect(ctx, addr))
		closeAll(b, push, pull)
		time.Sleep(10 * time.Millisecond)
		var msg zmq4.Message
		for range 10 {
			msg = append(msg, make([]byte, size))
		}
		pipeline(b, msg, []msgSender{push}, []msgReceiver{pull})
	})
}

// DEALER to ROUTER, one way.
func BenchmarkDealerRouter(b *testing.B) {
	eachTransport(b, patternSizes, func(b *testing.B, addr string, size int) {
		ctx := context.Background()
		router, dealer := zmq4.NewROUTER(), zmq4.NewDEALER()
		must(b, router.Bind(ctx, addr))
		must(b, dealer.Connect(ctx, addr))
		closeAll(b, router, dealer)
		time.Sleep(10 * time.Millisecond)
		pipeline(b, zmq4.NewMsg(make([]byte, size)), []msgSender{dealer}, []msgReceiver{router})
	})
}

// PUB with sixteen subscribers, and with one subscriber holding 1000 topics.
// The message matches, so delivery is what is measured; see delivered/msg.
func BenchmarkPubFanOut(b *testing.B) {
	for _, c := range []struct {
		name         string
		subs, topics int
	}{{"subs=16", 16, 1}, {"topics=1000", 1, 1000}} {
		b.Run(c.name, func(b *testing.B) {
			eachTransport(b, []int{64}, func(b *testing.B, addr string, size int) {
				ctx := context.Background()
				pub := zmq4.NewPUB()
				must(b, pub.Bind(ctx, addr))
				closeAll(b, pub)
				var subs []*zmq4.SUB
				for range c.subs {
					sub := zmq4.NewSUB()
					must(b, sub.Connect(ctx, addr))
					for i := range c.topics - 1 {
						must(b, sub.Subscribe(fmt.Sprintf("other-%d", i)))
					}
					must(b, sub.Subscribe("m"))
					closeAll(b, sub)
					subs = append(subs, sub)
				}
				time.Sleep(200 * time.Millisecond)
				msg := make([]byte, size)
				msg[0] = 'm'
				b.ReportAllocs()
				var got, last atomic.Int64
				rctx, cancel := context.WithCancel(ctx)
				var wg sync.WaitGroup
				for _, s := range subs {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							if _, err := s.Recv(rctx); err != nil {
								return
							}
							got.Add(1)
							last.Store(time.Now().UnixNano())
						}
					}()
				}
				start := time.Now()
				b.ResetTimer()
				for range b.N {
					must(b, pub.Send(ctx, zmq4.NewMsg(msg)))
				}
				b.StopTimer()
				for seen := int64(-1); got.Load() != seen; {
					seen = got.Load()
					time.Sleep(50 * time.Millisecond)
				}
				cancel()
				wg.Wait()
				if got.Load() > 0 {
					b.ReportMetric(float64(got.Load())/time.Duration(last.Load()-start.UnixNano()).Seconds(), "delivered/s")
				}
				b.ReportMetric(float64(got.Load())/float64(b.N)/float64(c.subs), "delivered/msg")
			})
		})
	}
}
