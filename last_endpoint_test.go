package zmq4_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tomi77/zmq4"
)

type boundSocket interface {
	Bind(context.Context, string) error
	Close() error
	LastEndpoint() string
}

func recvFirst(t *testing.T, s *zmq4.PULL) string {
	t.Helper()
	msg, err := s.Recv(psCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	return string(msg[0])
}

func TestLastEndpointOfEverySocketType(t *testing.T) {
	for name, s := range map[string]boundSocket{
		"DEALER": zmq4.NewDEALER(), "PAIR": zmq4.NewPAIR(), "PUB": zmq4.NewPUB(),
		"PULL": zmq4.NewPULL(), "PUSH": zmq4.NewPUSH(), "REP": zmq4.NewREP(),
		"REQ": zmq4.NewREQ(), "ROUTER": zmq4.NewROUTER(), "SUB": zmq4.NewSUB(),
		"XPUB": zmq4.NewXPUB(), "XSUB": zmq4.NewXSUB(),
	} {
		if got := s.LastEndpoint(); got != "" {
			t.Errorf("%s: before Bind: %q", name, got)
		}
		if err := s.Bind(psCtx(t), "tcp://127.0.0.1:*"); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := s.LastEndpoint()
		if !strings.HasPrefix(got, "tcp://127.0.0.1:") || strings.HasSuffix(got, "*") || strings.HasSuffix(got, ":0") {
			t.Errorf("%s: %q", name, got)
		}
		s.Close()
		if after := s.LastEndpoint(); after != got {
			t.Errorf("%s: after Close: %q, want %q", name, after, got)
		}
	}
}

func TestLastEndpointCanBeConnectedTo(t *testing.T) {
	events := make(chan zmq4.SocketEvent, 16)
	pull := zmq4.NewPULL(zmq4.WithMonitor(events))
	defer pull.Close()
	bindAt(t, pull, "tcp://127.0.0.1:*")
	// A monitor can ask as soon as it hears of the listener, which reports the
	// endpoint as it was given.
	if ev := <-events; ev.Type != zmq4.EventListening || ev.Endpoint != "tcp://127.0.0.1:*" || pull.LastEndpoint() == "" {
		t.Errorf("event %v %q, LastEndpoint %q", ev.Type, ev.Endpoint, pull.LastEndpoint())
	}
	push := zmq4.NewPUSH()
	defer push.Close()
	connectTo(t, push, pull.LastEndpoint())
	sendNumbered(t, push, 1)
	if got := recvFirst(t, pull); got != "0" {
		t.Errorf("got %q", got)
	}
	// Connect does not change it.
	if got := push.LastEndpoint(); got != "" {
		t.Errorf("after Connect: %q", got)
	}
}

func TestLastEndpointIsTheLastSuccessfulBind(t *testing.T) {
	dir, err := os.MkdirTemp("", "z")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	s := zmq4.NewPULL()
	defer s.Close()
	for _, ep := range []string{"inproc://last-endpoint", "ipc://" + filepath.Join(dir, "s")} {
		bindAt(t, s, ep)
		if got := s.LastEndpoint(); got != ep {
			t.Errorf("got %q, want %q", got, ep)
		}
	}
	last := s.LastEndpoint()
	if err := s.Bind(psCtx(t), "tcp://127.0.0.1"); err == nil {
		t.Fatal("Bind without a port succeeded")
	}
	if got := s.LastEndpoint(); got != last {
		t.Errorf("after a failed Bind: %q, want %q", got, last)
	}
}
