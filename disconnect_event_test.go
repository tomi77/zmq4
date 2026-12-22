package zmq4_test

import (
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func TestEventClosedOnPublishers(t *testing.T) {
	for name, newSocket := range map[string]func(chan zmq4.SocketEvent) socket{
		"PUB":  func(c chan zmq4.SocketEvent) socket { return zmq4.NewPUB(zmq4.WithMonitor(c)) },
		"XPUB": func(c chan zmq4.SocketEvent) socket { return zmq4.NewXPUB(zmq4.WithMonitor(c)) },
	} {
		t.Run(name, func(t *testing.T) {
			events := make(chan zmq4.SocketEvent, 32)
			s := newSocket(events)
			bindConnect(t, "tcp", s, zmq4.NewSUB())
			s.Close()
			for ev := range events {
				if ev.Type == zmq4.EventClosed {
					return
				}
			}
			t.Fatal("no EventClosed")
		})
	}
}

func TestEventDisconnectedOnEverySocketType(t *testing.T) {
	type newFunc = func(...zmq4.Option) socket
	req := func(o ...zmq4.Option) socket { return zmq4.NewREQ(o...) }
	rep := func(o ...zmq4.Option) socket { return zmq4.NewREP(o...) }
	dealer := func(o ...zmq4.Option) socket { return zmq4.NewDEALER(o...) }
	router := func(o ...zmq4.Option) socket { return zmq4.NewROUTER(o...) }
	pub := func(o ...zmq4.Option) socket { return zmq4.NewPUB(o...) }
	sub := func(o ...zmq4.Option) socket { return zmq4.NewSUB(o...) }
	xpub := func(o ...zmq4.Option) socket { return zmq4.NewXPUB(o...) }
	xsub := func(o ...zmq4.Option) socket { return zmq4.NewXSUB(o...) }
	push := func(o ...zmq4.Option) socket { return zmq4.NewPUSH(o...) }
	pull := func(o ...zmq4.Option) socket { return zmq4.NewPULL(o...) }
	pair := func(o ...zmq4.Option) socket { return zmq4.NewPAIR(o...) }

	for _, tc := range []struct {
		name       string
		sock, peer newFunc
	}{
		{"REQ", req, rep}, {"REP", rep, req},
		{"DEALER", dealer, router}, {"ROUTER", router, dealer},
		{"PUB", pub, sub}, {"SUB", sub, pub},
		{"XPUB", xpub, xsub}, {"XSUB", xsub, xpub},
		{"PUSH", push, pull}, {"PULL", pull, push},
		{"PAIR", pair, pair},
	} {
		for _, transport := range []string{"tcp", "inproc"} {
			t.Run(tc.name+"/"+transport, func(t *testing.T) {
				events := make(chan zmq4.SocketEvent, 32)
				s := tc.sock(zmq4.WithMonitor(events))
				peer := tc.peer()
				bindConnect(t, transport, s, peer)
				peer.Close()

				deadline := time.After(time.Second)
				for {
					select {
					case ev := <-events:
						if ev.Type == zmq4.EventDisconnected {
							return
						}
					case <-deadline:
						t.Fatal("no EventDisconnected")
					}
				}
			})
		}
	}
}
