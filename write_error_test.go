package zmq4_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

// A failed write says nothing about what the peer sent before it left.
func TestFailedWriteKeepsUnreadMessages(t *testing.T) {
	for _, tc := range []struct {
		name, peerType string
		newSocket      func(...zmq4.Option) interface {
			socket
			Send(context.Context, zmq4.Message) error
			Recv(context.Context) (zmq4.Message, error)
		}
	}{
		{"PAIR", "PAIR", func(o ...zmq4.Option) interface {
			socket
			Send(context.Context, zmq4.Message) error
			Recv(context.Context) (zmq4.Message, error)
		} {
			return zmq4.NewPAIR(o...)
		}},
		{"DEALER", "DEALER", func(o ...zmq4.Option) interface {
			socket
			Send(context.Context, zmq4.Message) error
			Recv(context.Context) (zmq4.Message, error)
		} {
			return zmq4.NewDEALER(o...)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Unix socket paths are limited to about 100 bytes.
			dir, err := os.MkdirTemp("", "zmq")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.RemoveAll(dir) })
			endpoint := "ipc://" + filepath.Join(dir, "s")

			s := tc.newSocket(zmq4.WithRcvHWM(1))
			t.Cleanup(func() { s.Close() })
			if err := s.Bind(psCtx(t), endpoint); err != nil {
				t.Fatal(err)
			}

			raw, err := net.Dial("unix", strings.TrimPrefix(endpoint, "ipc://"))
			if err != nil {
				t.Fatal(err)
			}
			if err := raw.(*net.UnixConn).SetWriteBuffer(1 << 20); err != nil {
				t.Fatal(err)
			}
			mech := null.New(wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte(tc.peerType)}})
			c, err := conn.ClientHandshake(psCtx(t), raw, mech)
			if err != nil {
				t.Fatal(err)
			}
			const n = 200 // more than one read buffer, well within a socket buffer
			raw.SetWriteDeadline(time.Now().Add(time.Second))
			for range n {
				if err := c.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: make([]byte, 64)}); err != nil {
					t.Fatal(err)
				}
			}
			c.Close()
			time.Sleep(50 * time.Millisecond)

			if err := s.Send(psCtx(t), zmq4.NewStringMsg("too late")); err != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)

			poller := zmq4.NewPoller()
			if err := poller.Add(s, zmq4.POLLIN|zmq4.POLLOUT); err != nil {
				t.Fatal(err)
			}
			events, err := poller.Poll(0)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 1 || events[0].Events != zmq4.POLLIN {
				t.Fatalf("Poll = %v, want only POLLIN", events)
			}

			recvN(t, s.Recv, n)
		})
	}
}
