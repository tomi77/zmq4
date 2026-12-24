//go:build !windows

package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"time"

	"github.com/tomi77/zmq4/internal/transport/internal/sentinels"
)

// Listen opens a Unix domain socket listener at path, replacing a socket file
// that nobody listens on. After bind the
// socket file is chmod'd to 0600. SetUnlinkOnClose(true) is enabled so
// Close removes the file. ctx is currently unused (Unix bind does not
// resolve names).
func Listen(_ context.Context, path string) (*net.UnixListener, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty ipc path", sentinels.ErrEndpointMalformed)
	}
	addr := &net.UnixAddr{Name: path, Net: "unix"}
	lis, err := net.ListenUnix("unix", addr)
	if errors.Is(err, syscall.EADDRINUSE) && stale(path) && os.Remove(path) == nil {
		lis, err = net.ListenUnix("unix", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("transport/ipc: listen %q: %w", path, err)
	}
	lis.SetUnlinkOnClose(true)
	if err := os.Chmod(path, 0o600); err != nil {
		_ = lis.Close()
		return nil, fmt.Errorf("transport/ipc: chmod %q: %w", path, err)
	}
	return lis, nil
}

// stale reports whether path is a socket that nobody listens on. A listener
// with a full backlog may refuse a connection too, so it is asked twice.
func stale(path string) bool {
	if fi, err := os.Lstat(path); err != nil || fi.Mode()&os.ModeSocket == 0 {
		return false
	}
	for i := range 2 {
		if i > 0 {
			time.Sleep(staleRecheck)
		}
		c, err := net.Dial("unix", path)
		if err == nil {
			c.Close()
			return false
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			return false
		}
	}
	return true
}

const staleRecheck = 100 * time.Millisecond

// CheckDial reports what is wrong with path as an address to dial.
func CheckDial(path string) error {
	if path == "" {
		return fmt.Errorf("%w: empty ipc path", sentinels.ErrEndpointMalformed)
	}
	// As the net package does: the last byte is for the NUL, which an abstract
	// name (@) does without.
	limit := len(syscall.RawSockaddrUnix{}.Path)
	if len(path) > limit || len(path) == limit && path[0] != '@' {
		return fmt.Errorf("%w: ipc path longer than %d bytes", sentinels.ErrEndpointMalformed, limit-1)
	}
	return nil
}

// Dial opens a Unix domain connection to path. ctx bounds the connect.
func Dial(ctx context.Context, path string) (*net.UnixConn, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty ipc path", sentinels.ErrEndpointMalformed)
	}
	d := net.Dialer{}
	c, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("transport/ipc: dial %q: %w", path, err)
	}
	return c.(*net.UnixConn), nil
}
