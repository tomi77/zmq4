package zmq4_test

import (
	"context"
	"errors"
	"testing"

	"github.com/tomi77/zmq4"
)

func TestOperationsAfterCloseReturnErrClosed(t *testing.T) {
	ctx := context.Background()
	msg := zmq4.Message{[]byte("x")}
	send := func(f func(context.Context, zmq4.Message) error, m zmq4.Message) func() error {
		return func() error { return f(ctx, m) }
	}
	recv := func(f func(context.Context) (zmq4.Message, error)) func() error {
		return func() error { _, err := f(ctx); return err }
	}
	req, rep, dealer, router := zmq4.NewREQ(), zmq4.NewREP(), zmq4.NewDEALER(), zmq4.NewROUTER()
	pub, sub, xpub, xsub := zmq4.NewPUB(), zmq4.NewSUB(), zmq4.NewXPUB(), zmq4.NewXSUB()
	push, pull, pair := zmq4.NewPUSH(), zmq4.NewPULL(), zmq4.NewPAIR()
	for _, s := range []closer{req, rep, dealer, router, pub, sub, xpub, xsub, push, pull, pair} {
		s.Close()
	}
	ops := []struct {
		name string
		op   func() error
	}{
		{"REQ.Send", send(req.Send, msg)},
		{"REQ.Recv", recv(req.Recv)},
		{"REP.Send", send(rep.Send, msg)},
		{"REP.Recv", recv(rep.Recv)},
		{"DEALER.Send", send(dealer.Send, msg)},
		{"DEALER.Recv", recv(dealer.Recv)},
		{"ROUTER.Send", send(router.Send, zmq4.Message{[]byte("id"), []byte("x")})},
		{"ROUTER.Send without identity", send(router.Send, nil)},
		{"ROUTER.Recv", recv(router.Recv)},
		{"PUB.Send", send(pub.Send, msg)},
		{"PUB.Send without topic", send(pub.Send, nil)},
		{"SUB.Recv", recv(sub.Recv)},
		{"SUB.Subscribe", func() error { return sub.Subscribe("a") }},
		{"SUB.Unsubscribe", func() error { return sub.Unsubscribe("a") }},
		{"XPUB.Send", send(xpub.Send, msg)},
		{"XPUB.Recv", recv(xpub.Recv)},
		{"XSUB.Send", send(xsub.Send, zmq4.Message{{1, 'a'}})},
		{"XSUB.Send empty", send(xsub.Send, nil)},
		{"XSUB.Recv", recv(xsub.Recv)},
		{"XSUB.Subscribe", func() error { return xsub.Subscribe("a") }},
		{"XSUB.Unsubscribe", func() error { return xsub.Unsubscribe("a") }},
		{"PUSH.Send", send(push.Send, msg)},
		{"PULL.Recv", recv(pull.Recv)},
		{"PAIR.Send", send(pair.Send, msg)},
		{"PAIR.Recv", recv(pair.Recv)},
	}
	for _, o := range ops {
		if err := o.op(); !errors.Is(err, zmq4.ErrClosed) {
			t.Errorf("%s after Close = %v; want ErrClosed", o.name, err)
		}
	}
}
