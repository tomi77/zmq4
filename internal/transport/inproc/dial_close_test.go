package inproc

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// A Dial that races with Close must not end up in the queue of a listener that
// is no longer accepting: nobody would ever answer or close it.
func TestDialRacingClose(t *testing.T) {
	const name = "dial-racing-close"
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		l, err := Listen(context.Background(), name)
		if err != nil {
			t.Fatal(err)
		}
		accepted := make(chan struct{})
		go func() {
			defer close(accepted)
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				c.Close()
			}
		}()
		go l.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
		c, err := Dial(ctx, name)
		cancel()
		<-accepted
		if err != nil {
			continue // came after Close, and nobody bound the name again
		}
		c.SetReadDeadline(time.Now().Add(time.Second)) //nolint:errcheck // fails if the peer has closed it
		if _, err := c.Read(make([]byte, 1)); errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("connected to a listener that had stopped accepting")
		}
		c.Close()
	}
}

// Such a Dial waits for the next Listen, like any other to an unbound name.
func TestDialRacingCloseAndRebind(t *testing.T) {
	const name = "dial-racing-rebind"
	for range 2000 {
		l, err := Listen(context.Background(), name)
		if err != nil {
			t.Fatal(err)
		}
		serve := func() <-chan struct{} {
			l := l
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					c, err := l.Accept()
					if err != nil {
						return
					}
					go func() { c.Write([]byte("x")); c.Close() }()
				}
			}()
			return done
		}
		first := serve()
		dialed := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, err := Dial(ctx, name)
			if err == nil {
				c.SetReadDeadline(time.Now().Add(time.Second)) //nolint:errcheck
				_, err = c.Read(make([]byte, 1))
				c.Close()
			}
			dialed <- err
		}()
		l.Close()
		<-first
		if l, err = Listen(context.Background(), name); err != nil {
			t.Fatal(err)
		}
		second := serve()
		if err := <-dialed; err != nil {
			t.Fatalf("Dial: %v", err)
		}
		l.Close()
		<-second
	}
}
