package bench_test

import (
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// ErrNotSupported zwraca adapter gdy dany transport jest nieobsługiwany.
var ErrNotSupported = errors.New("transport not supported")

// Socket — minimalny interfejs wspólny dla wszystkich wzorców.
type Socket interface {
	Send(msg []byte) error
	Recv() ([]byte, error)
	Close() error
}

// Adapter — każda implementacja dostarcza jeden egzemplarz.
type Adapter interface {
	Name() string
	// Każda metoda zwraca (bind_socket, connect_socket, cleanup, err).
	// Zwróć ErrNotSupported jeśli transport jest nieobsługiwany.
	PushPull(addr string) (Socket, Socket, func(), error)
	ReqRep(addr string) (Socket, Socket, func(), error)
	PubSub(addr string, topic []byte) (Socket, Socket, func(), error)
	Pair(addr string) (Socket, Socket, func(), error)
}

var adapters []Adapter

func registerAdapter(a Adapter) { adapters = append(adapters, a) }

var inprocCounter atomic.Int64

func inprocAddr() string {
	return fmt.Sprintf("inproc://bench-%d", inprocCounter.Add(1))
}

func tcpAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "tcp://" + addr
}

var benchTransports = []struct {
	name   string
	addrFn func() string
}{
	{"inproc", inprocAddr},
	{"tcp", tcpAddr},
}

var benchSizes = []int{64, 1024, 65536, 1 << 20}

func humanSize(n int) string {
	switch {
	case n >= 1<<20:
		return "1MiB"
	case n >= 1<<16:
		return "64KiB"
	case n >= 1<<10:
		return "1KiB"
	default:
		return "64B"
	}
}

// benchThroughput mierzy przepustowość: sender wysyła b.N wiadomości,
// receiver czyta w goroutine.
func benchThroughput(b *testing.B, sender, receiver Socket, msgSize int) {
	b.Helper()
	msg := make([]byte, msgSize)
	for i := range msg {
		msg[i] = 0x42
	}
	b.SetBytes(int64(msgSize))
	b.ReportAllocs()

	errCh := make(chan error, 1)
	go func() {
		for i := 0; i < b.N; i++ {
			if _, err := receiver.Recv(); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- nil
	}()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sender.Send(msg); err != nil {
			b.Fatal(err)
		}
	}
	// The clock runs until the last message has arrived: without this the
	// messages still queued when Send returns would be free.
	err := <-errCh
	b.StopTimer()
	if err != nil {
		b.Fatal(err)
	}
}

// benchPubSubThroughput is like benchThroughput but tolerates dropped messages:
// PUB drops on a full send queue. ns/op and MB/s describe the Send side only,
// so the delivery side is reported separately, as delivered/s and drop%.
func benchPubSubThroughput(b *testing.B, pub, sub Socket, msgSize int) {
	b.Helper()
	msg := make([]byte, msgSize)
	for i := range msg {
		msg[i] = 0x42
	}
	b.SetBytes(int64(msgSize))
	b.ReportAllocs()

	var received, last atomic.Int64
	var stop atomic.Bool
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		for {
			if _, err := sub.Recv(); err != nil || stop.Load() {
				return
			}
			received.Add(1)
			last.Store(time.Now().UnixNano())
		}
	}()

	start := time.Now()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := pub.Send(msg); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()

	// Wait for the queues to drain: done when nothing has arrived for 50 ms.
	for seen := int64(-1); received.Load() != seen; {
		seen = received.Load()
		time.Sleep(50 * time.Millisecond)
	}
	n := received.Load()
	if n > 0 {
		b.ReportMetric(float64(n)/time.Duration(last.Load()-start.UnixNano()).Seconds(), "delivered/s")
	}
	b.ReportMetric(100*float64(int64(b.N)-n)/float64(b.N), "drop%")

	// Wake the receiver with more messages and let it leave on its own: not
	// every library allows a Close under a running Recv.
	stop.Store(true)
	for timeout := time.After(2 * time.Second); ; {
		if err := pub.Send(msg); err != nil {
			b.Fatal(err)
		}
		select {
		case <-doneCh:
			return
		case <-timeout:
			b.Log("the receiver did not stop")
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// benchRoundTrip mierzy latencję round-trip: req wysyła + czeka na odpowiedź,
// rep echo-pętla w goroutine.
func benchRoundTrip(b *testing.B, req, rep Socket, msgSize int) {
	b.Helper()
	msg := make([]byte, msgSize)
	for i := range msg {
		msg[i] = 0x42
	}
	b.SetBytes(int64(msgSize * 2))
	b.ReportAllocs()

	// Rep echo-goroutine
	var stop atomic.Bool
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		for {
			data, err := rep.Recv()
			if err != nil {
				return
			}
			// Read before replying: stop is set only after the reply to the
			// last timed request has arrived.
			last := stop.Load()
			if err := rep.Send(data); err != nil || last {
				return
			}
		}
	}()

	roundTrip := func() {
		if err := req.Send(msg); err != nil {
			b.Fatal(err)
		}
		if _, err := req.Recv(); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		roundTrip()
	}
	b.StopTimer()

	// One more round trip lets the echo goroutine leave Recv before cleanup:
	// libzmq aborts when a socket is closed under a running Recv.
	stop.Store(true)
	roundTrip()
	<-doneCh
}

// waitReady daje czas na propagację połączenia/subskrypcji.
func waitReady(d time.Duration) { time.Sleep(d) }

// skipIfNotSupported pomija benchmark gdy adapter nie obsługuje transportu.
func skipIfNotSupported(b *testing.B, err error) bool {
	b.Helper()
	if errors.Is(err, ErrNotSupported) {
		b.Skipf("adapter does not support this transport")
		return true
	}
	return false
}
