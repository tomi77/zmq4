package zap

// Status codes defined by RFC 27 §7.
const (
	StatusOK          = "200"
	StatusTemporary   = "300"
	StatusDenied      = "400"
	StatusInternalErr = "500"
)

// Handler decides whether to accept an incoming connection.
// Authenticate is called synchronously during the ZMTP handshake;
// it must not block indefinitely.
type Handler interface {
	Authenticate(r Request) (Reply, error)
}

// Request is the ZAP authentication request (RFC 27 §7).
type Request struct {
	Version     string   // always "1.0"
	RequestID   []byte   // 8 random bytes; opaque to the handler
	Domain      string   // security domain configured on the socket
	Address     string   // peer network address, e.g. "192.0.2.1:40000"
	Identity    []byte   // always empty in this implementation
	Mechanism   string   // "NULL", "PLAIN", or "CURVE"
	Credentials [][]byte // NULL: nil; PLAIN: [username, password]; CURVE: [clientPublicKey]
}

// Reply is the ZAP handler's response (RFC 27 §7).
type Reply struct {
	StatusCode string // "200", "300", "400", or "500"
	StatusText string // human-readable status description
	// UserID identifies the user to the application (may be empty). The server
	// socket reports it on EventHandshakeSucceeded, see WithMonitor.
	UserID string
	// Metadata is added to what the peer announced about itself. A property
	// here replaces the peer's one of the same name (in any letter case), so
	// Identity sets the peer's routing id in ROUTER. Socket-Type is ignored.
	Metadata map[string]string
}

// HandlerFunc adapts a function to the Handler interface.
type HandlerFunc func(r Request) (Reply, error)

func (f HandlerFunc) Authenticate(r Request) (Reply, error) { return f(r) }
