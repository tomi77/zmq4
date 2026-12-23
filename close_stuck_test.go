package zmq4_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/zap"
)

type closer interface{ Close() error }

func closesQuickly(t *testing.T, s closer) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		s.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not return within a second")
	}
}

func TestCloseDoesNotWaitForSilentClient(t *testing.T) {
	for name, opts := range map[string][]zmq4.Option{
		"no linger": nil,
		"linger":    {zmq4.WithLinger(3 * time.Second)},
	} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			s := zmq4.NewREP(opts...)
			bindAt(t, s, ep)
			c, err := net.Dial("tcp", strings.TrimPrefix(ep, "tcp://"))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			time.Sleep(100 * time.Millisecond)
			closesQuickly(t, s)
		})
	}
}

func TestCloseDoesNotWaitForStuckZAPHandler(t *testing.T) {
	release := make(chan struct{})
	asked := make(chan struct{}, 1)
	router := zap.NewRouter(zap.HandlerFunc(func(zap.Request) (zap.Reply, error) {
		asked <- struct{}{}
		<-release
		return zap.Reply{StatusCode: zap.StatusOK}, nil
	}))
	t.Cleanup(func() {
		close(release)
		router.Close()
	})

	ep := freeEndpoint(t)
	rep := zmq4.NewREP(zmq4.WithZAPDomain(router, "d"))
	bindAt(t, rep, ep)
	req := zmq4.NewREQ()
	t.Cleanup(func() { req.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go req.Connect(ctx, ep)

	select {
	case <-asked:
	case <-time.After(time.Second):
		t.Fatal("ZAP was not asked")
	}
	closesQuickly(t, rep)
}

func TestCloseDoesNotWaitForSilentServerOnReconnect(t *testing.T) {
	for name, linger := range map[string]time.Duration{"no linger": 0, "linger": 3 * time.Second} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			addr := strings.TrimPrefix(ep, "tcp://")
			pull := zmq4.NewPULL()
			bindAt(t, pull, ep)
			push := zmq4.NewPUSH(zmq4.WithLinger(linger), fastReconnect)
			connectTo(t, push, ep)
			pull.Close()

			ln, err := net.Listen("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			c, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			time.Sleep(50 * time.Millisecond)
			closesQuickly(t, push)
		})
	}
}
