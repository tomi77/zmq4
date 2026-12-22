package zmq4_test

import (
	"net"
	"testing"
)

// freeEndpoint returns a tcp endpoint on a port that was free a moment ago.
func freeEndpoint(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	return "tcp://" + ln.Addr().String()
}
