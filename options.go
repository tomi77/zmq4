package zmq4

import (
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/tomi77/zmq4/curve"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security"
	seccurve "github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/security/plain"
	"github.com/tomi77/zmq4/internal/wire"
	zmqzap "github.com/tomi77/zmq4/zap"
)

// OverflowPolicy specifies what happens when a pipe's send queue (SNDHWM) is full.
// PUSH, DEALER, PAIR and REQ choose among their peers and pass over those with a
// full queue, so for them it applies when every queue is full.
type OverflowPolicy int

const (
	// Block causes the sender to wait until space is available, the context of
	// Send is done or the socket closes.
	Block OverflowPolicy = iota
	// Drop silently discards the message without blocking.
	Drop
)

const defaultHandshakeTimeout = 5 * time.Second

// errNoAuthCallback rejects the clients of a server given no way to accept them.
var errNoAuthCallback = errors.New("zmq4: server has no authentication callback")

// socketConfig holds per-socket configuration built from Option functions.
type socketConfig struct {
	// clientMechFactory builds a fresh ClientMechanism for Connect paths.
	clientMechFactory func(socketType string) (security.ClientMechanism, error)
	// serverMechFactory builds a fresh Mechanism for Bind/Accept paths.
	serverMechFactory func(socketType string) (security.Mechanism, error)
	// identity is the local Identity metadata value; nil = omit.
	identity         []byte
	handshakeTimeout time.Duration
	sndHWM           int                // outbound pipe queue capacity; default 1000
	rcvHWM           int                // inbound pipe queue capacity; default 1000
	sndOverflow      OverflowPolicy     // behaviour when sndHWM is reached; default Block
	zapCaller        security.ZAPCaller // non-nil when WithZAPDomain is used
	zapDomain        string
	monitorCh        chan<- SocketEvent // non-nil when WithMonitor is used
	linger           time.Duration      // how long Close flushes send queues; default 0
	maxFrameSize     int64              // body limit of a received frame; default wire.MaxFrameBodySize
	maxMessageSize   int64              // zero means no limit
	routerHandover   bool               // ROUTER: a new peer takes over a taken identity

	heartbeatInterval time.Duration // how often a PING is sent; 0 = never
	heartbeatTimeout  time.Duration

	reconnectMin time.Duration // first delay before dialling again; 0 = never
	immediate    bool
	connectRetry bool
	reconnectMax time.Duration
}

// checkServer reports options that no server can work with.
func (cfg *socketConfig) checkServer(socketType string) error {
	mech, err := cfg.serverMechFactory(socketType)
	if err != nil {
		return err
	}
	security.Wipe(mech)
	return nil
}

// localMeta returns the metadata this socket advertises in handshake as
// a map[string]string. Always includes Socket-Type; includes Identity
// only if set.
func (cfg *socketConfig) localMeta(socketType string) map[string]string {
	m := map[string]string{"Socket-Type": socketType}
	if len(cfg.identity) > 0 {
		m["Identity"] = string(cfg.identity)
	}
	return m
}

// toWireMetadata converts a map[string]string to wire.Metadata, placing
// Socket-Type first (as required by ZMTP) and then remaining keys sorted
// alphabetically to ensure deterministic ordering.
func toWireMetadata(m map[string]string) wire.Metadata {
	md := make(wire.Metadata, 0, len(m))
	// Socket-Type first per convention.
	if v, ok := m["Socket-Type"]; ok {
		md = append(md, wire.MetadataProperty{
			Name:  []byte("Socket-Type"),
			Value: []byte(v),
		})
	}
	// Collect remaining keys and sort them for deterministic output.
	rest := make([]wire.MetadataProperty, 0, len(m)-1)
	for k, v := range m {
		if k == "Socket-Type" {
			continue
		}
		rest = append(rest, wire.MetadataProperty{
			Name:  []byte(k),
			Value: []byte(v),
		})
	}
	slices.SortFunc(rest, func(a, b wire.MetadataProperty) int {
		switch {
		case string(a.Name) < string(b.Name):
			return -1
		case string(a.Name) > string(b.Name):
			return 1
		default:
			return 0
		}
	})
	return append(md, rest...)
}

// Option configures a socket at construction time.
type Option func(*socketConfig)

func newSocketConfig(opts []Option) *socketConfig {
	cfg := &socketConfig{
		handshakeTimeout: defaultHandshakeTimeout,
		sndHWM:           1000,
		rcvHWM:           1000,
		sndOverflow:      Block,
		maxFrameSize:     wire.MaxFrameBodySize,
		reconnectMin:     defaultReconnectMin,
		reconnectMax:     defaultReconnectMax,
	}
	// Default: NULL mechanism. Factory closures capture cfg pointer so
	// WithIdentity applied later is picked up at connection time.
	cfg.clientMechFactory = func(socketType string) (security.ClientMechanism, error) {
		return null.New(toWireMetadata(cfg.localMeta(socketType))), nil
	}
	cfg.serverMechFactory = func(socketType string) (security.Mechanism, error) {
		return null.New(toWireMetadata(cfg.localMeta(socketType))), nil
	}
	for _, o := range opts {
		o(cfg)
	}
	return cfg
}

// WithNULL selects the NULL security mechanism (default if no security
// option is provided).
func WithNULL() Option {
	return func(cfg *socketConfig) {
		cfg.clientMechFactory = func(socketType string) (security.ClientMechanism, error) {
			return null.New(toWireMetadata(cfg.localMeta(socketType))), nil
		}
		cfg.serverMechFactory = func(socketType string) (security.Mechanism, error) {
			return null.New(toWireMetadata(cfg.localMeta(socketType))), nil
		}
	}
}

// WithPLAIN configures PLAIN client-side credentials (Connect side). Bind then
// fails with [ErrSecurityMismatch].
func WithPLAIN(username, password string) Option {
	return func(cfg *socketConfig) {
		cfg.clientMechFactory = func(socketType string) (security.ClientMechanism, error) {
			return plain.NewClient([]byte(username), []byte(password), toWireMetadata(cfg.localMeta(socketType)))
		}
		cfg.serverMechFactory = func(socketType string) (security.Mechanism, error) {
			return nil, ErrSecurityMismatch
		}
	}
}

// WithPLAINServer configures PLAIN server-side authentication (Bind side).
// With a nil auth every client is rejected, unless [WithZAPDomain] decides. A
// rejected client is not told the error that auth returned; it is in the
// [EventHandshakeFailed] of the server.
func WithPLAINServer(auth plain.Authenticator) Option {
	if auth == nil {
		auth = func(_, _ []byte) error { return errNoAuthCallback }
	}
	return func(cfg *socketConfig) {
		cfg.serverMechFactory = func(socketType string) (security.Mechanism, error) {
			return plain.NewServer(auth, toWireMetadata(cfg.localMeta(socketType))), nil
		}
		cfg.clientMechFactory = func(socketType string) (security.ClientMechanism, error) {
			return nil, ErrSecurityMismatch
		}
	}
}

// WithCURVE configures CURVE client-side keys (Connect side). Bind then fails
// with [ErrSecurityMismatch].
//
// The secret key is referenced, not copied, and used at each handshake, also on
// reconnecting: zero it only after the sockets that use it are closed. A non-nil
// Rand is read under a lock belonging to this option, so a reader that is not
// safe for concurrent use must not be shared between options.
func WithCURVE(opts curve.ClientOptions) Option {
	opts.Rand = lockedRand(opts.Rand)
	return func(cfg *socketConfig) {
		cfg.clientMechFactory = func(socketType string) (security.ClientMechanism, error) {
			return seccurve.NewClient(seccurve.ClientOptions{
				ServerKey:     opts.ServerKey,
				OurPublicKey:  opts.OurPublicKey,
				OurSecretKey:  opts.OurSecretKey,
				LocalMetadata: toWireMetadata(cfg.localMeta(socketType)),
				Rand:          opts.Rand,
			})
		}
		cfg.serverMechFactory = func(socketType string) (security.Mechanism, error) {
			return nil, ErrSecurityMismatch
		}
	}
}

// WithCURVEServer configures CURVE server-side keys (Bind side). Without an
// Authorizer every client is rejected, unless [WithZAPDomain] decides. A
// rejected client is not told the error that the Authorizer returned; it is in
// the [EventHandshakeFailed] of the server. Bind fails if a key is missing.
// The secret key and Rand are used as described at [WithCURVE].
func WithCURVEServer(opts curve.ServerOptions) Option {
	if opts.Authorizer == nil {
		opts.Authorizer = func(curve.PublicKey, wire.Metadata) error { return errNoAuthCallback }
	}
	opts.Rand = lockedRand(opts.Rand)
	return func(cfg *socketConfig) {
		cfg.serverMechFactory = func(socketType string) (security.Mechanism, error) {
			return seccurve.NewServer(seccurve.ServerOptions{
				OurPublicKey:  opts.OurPublicKey,
				OurSecretKey:  opts.OurSecretKey,
				LocalMetadata: toWireMetadata(cfg.localMeta(socketType)),
				Authorizer:    opts.Authorizer,
				Rand:          opts.Rand,
			})
		}
		cfg.clientMechFactory = func(socketType string) (security.ClientMechanism, error) {
			return nil, ErrSecurityMismatch
		}
	}
}

// WithIdentity sets the local socket identity (Identity metadata property).
// Panics if len(id) == 0 or len(id) > 255.
func WithIdentity(id []byte) Option {
	if len(id) == 0 || len(id) > 255 {
		panic("zmq4: WithIdentity: id must be 1..255 bytes")
	}
	idCopy := append([]byte(nil), id...)
	return func(cfg *socketConfig) {
		cfg.identity = idCopy
	}
}

// WithHandshakeTimeout sets the per-connection handshake deadline.
// Default: 5 s. Panics if d <= 0.
func WithHandshakeTimeout(d time.Duration) Option {
	if d <= 0 {
		panic("zmq4: WithHandshakeTimeout: duration must be > 0")
	}
	return func(cfg *socketConfig) {
		cfg.handshakeTimeout = d
	}
}

// WithLinger sets how long Close waits for messages already accepted by Send to
// be written out. The default, 0, discards them; a negative duration waits
// without limit, so Close hangs if a peer stops reading, or if a lost server
// with messages queued for it never returns (or, with [WithConnectRetry], never
// appears). "Written out" means
// handed to the transport (the peer's receive queue for inproc), not received by
// the application on the other side.
func WithLinger(d time.Duration) Option {
	return func(cfg *socketConfig) { cfg.linger = d }
}

// WithRouterHandover lets a new peer take over the identity of another one:
// ROUTER disconnects the old peer and routes to the new one. It lets a client
// that restarts come back at once, before the loss of its old connection is
// noticed. It also lets anyone who knows an identity evict its holder, and two
// live peers with one identity go on evicting each other as they reconnect.
//
// Without it the peer that holds an identity keeps it: ROUTER closes the
// connection of a second one. That peer's Connect has already succeeded; it gets
// in if it dials again after the first is gone, as reconnecting does (see
// [WithReconnect]; inproc is not redialled). What it had written by then is
// lost. Use [WithHeartbeat] to have dead connections noticed. Other socket
// types ignore this option.
func WithRouterHandover() Option {
	return func(cfg *socketConfig) { cfg.routerHandover = true }
}

// WithMaxFrameSize limits the body of each received frame, in bytes; the
// default is 32 MiB. A peer that sends a larger frame is disconnected. It is not
// a limit on a whole multipart message, and it does not apply where messages
// pass between two inproc sockets without being framed. A frame takes memory as
// it arrives, up to this limit for each peer, so raise it with care.
// The limit is for message frames: the commands of the connection itself, such
// as PING and PONG, may be up to 64 bytes even if n is lower.
// Panics if n <= 0.
func WithMaxFrameSize(n int64) Option {
	if n <= 0 {
		panic("zmq4: WithMaxFrameSize: n must be > 0")
	}
	return func(cfg *socketConfig) { cfg.maxFrameSize = n }
}

// WithMaxMessageSize limits each received message: the bytes of all its frames
// plus 64 for every frame, so that empty frames count too. A peer that exceeds it
// is disconnected. There is no limit by default. It does not apply where messages
// pass between two inproc sockets without being framed.
// Panics if n <= 0.
func WithMaxMessageSize(n int64) Option {
	if n <= 0 {
		panic("zmq4: WithMaxMessageSize: n must be > 0")
	}
	return func(cfg *socketConfig) { cfg.maxMessageSize = n }
}

// WithHeartbeat sends a PING to every peer each interval, and drops a
// connection on which nothing arrives within timeout of one. It finds peers
// that vanished without closing the connection. Off by default; not used on
// inproc. Panics unless both durations are positive.
//
// A socket whose application is not reading cannot answer the peer's PINGs.
// It keeps the connection only if it sends heartbeats itself.
func WithHeartbeat(interval, timeout time.Duration) Option {
	if interval <= 0 || timeout <= 0 {
		panic("zmq4: WithHeartbeat: interval and timeout must be > 0")
	}
	return func(cfg *socketConfig) { cfg.heartbeatInterval, cfg.heartbeatTimeout = interval, timeout }
}

// WithReconnect sets how a lost connection made with Connect is re-established:
// the first retry comes after min, and the delay doubles up to max. The default
// is 100ms and 30s; WithReconnect(0, 0) turns reconnecting off. It applies to
// tcp and ipc, not inproc. Panics unless 0 < min <= max or both are 0.
//
// Connect itself still fails if the first attempt does, unless the socket has
// [WithConnectRetry]. While there is no connection, PUSH, DEALER, PAIR, ROUTER, PUB and XPUB keep their send queue
// for the next one, up to the send high-water mark. PUSH, DEALER and PAIR queue
// for it only when no other peer is connected; ROUTER, PUB and XPUB queue for
// the peer a message is meant for, whoever else is connected. ROUTER keeps
// none for a REQ peer, which would not expect it on a new connection. REQ, REP,
// SUB and XSUB discard theirs, and SUB and XSUB subscribe again. Data already
// written
// can be lost.
//
// PUB and XPUB go on filtering by what a lost peer had subscribed to, also on the
// next connection until the handshake timeout has passed since its handshake, so
// that nothing is missed while the peer subscribes again. What it no longer
// wants may be sent to it until then; SUB filters that out, XSUB does not. It
// does not pile up: a connection that has subscribed to anything leaves only its
// own subscriptions for the one after it. So if a connection breaks before the
// peer has repeated all of them, the rest are not covered on the next.
//
// [WithImmediate] changes what happens to the send queue.
//
// A lost connection can take many messages with it: all that was written to it
// and had not reached the peer, however long ago Send returned. Only what had
// not been written yet is sent over the next connection.
//
// No order is promised across a reconnect: a peer may hand over messages of the
// old and of the new connection interleaved. The socket reconnects by itself, so
// code that also calls Connect again after a loss ends up with duplicate
// connections and duplicate messages.
//
// A peer that answers the handshake of a reconnect with an ERROR has refused the
// socket (its [EventHandshakeFailed] matches [ErrPeerRefused]), which then stops reconnecting to that endpoint and drops what it had
// queued for it, until Connect is called again. A ZAP refusal is such an answer,
// including a 500 for a handler that failed only for the moment. A ZAP status
// 300 and a connection closed without ERROR are retried.
//
// A ROUTER or PAIR server can turn a new connection away, for example while it
// still holds the old one. So after reconnecting to one, the queue is sent only
// once the server has answered a PING, or after the handshake timeout for a
// server that does not answer. Not covered: a libzmq server that is already
// taken (a PAIR with a peer, a ROUTER with that identity) keeps the new
// connection and answers PING on it, but ignores what it receives; and what is
// sent on the first connection of a Connect is not held back (with
// [WithConnectRetry] it is).
//
// A connection counts as lost once what it delivered has been taken in, so an
// application that does not read a full queue delays the reconnect.
func WithReconnect(min, max time.Duration) Option {
	if (min != 0 || max != 0) && (min <= 0 || max < min) {
		panic("zmq4: WithReconnect: need 0 < min <= max, or both 0")
	}
	return func(cfg *socketConfig) { cfg.reconnectMin, cfg.reconnectMax = min, max }
}

// WithImmediate keeps messages from waiting for a connection that is not there,
// as ZMQ_IMMEDIATE does in libzmq: a message that cannot go out now is not to go
// out later. The socket still reconnects, see [WithReconnect]. It matters to
// connections made with Connect over tcp and ipc. It does not make Connect
// return before there is a connection; [WithConnectRetry] does.
//
// Once the loss of a connection is known, what was queued for it and not yet
// written is dropped, and nothing more is queued until there is a connection
// again. Meanwhile Send on DEALER, PUSH, PAIR and REQ uses another peer, or
// waits for one until its ctx ends; a Send waiting when the connection is lost
// does the same. ROUTER.Send returns [ErrNoRoute] for the peer, and PUB and
// XPUB drop what that subscriber would have got, and forget its subscriptions
// until it repeats them.
//
// A ROUTER or PAIR server can turn a new connection away after the handshake,
// so a connection re-established to one takes messages only once the server has
// answered a PING, or after the handshake timeout (see [WithHandshakeTimeout])
// for a server that does not answer. The exceptions listed at [WithReconnect]
// apply: a libzmq server that is already taken answers and ignores.
//
// This is not a delivery guarantee. Until a loss is noticed, Send goes on
// accepting messages, which are then gone: a host that disappears without
// closing the connection is noticed only when TCP gives up, or sooner with
// [WithHeartbeat]. A connection whose messages are not being read with Recv
// counts as lost only once they have been taken in. And what had been written
// to a connection when it broke may not have arrived, while Send had returned
// nil.
func WithImmediate() Option {
	return func(cfg *socketConfig) { cfg.immediate = true }
}

// WithConnectRetry makes Connect over tcp and ipc return without waiting for the
// peer, as in libzmq: the socket dials in the background, with the delays of
// [WithReconnect], until it gets through, and reconnects as usual from then on.
//
// Connect still returns what trying again cannot mend: a malformed address,
// security options that do not work, [ErrClosed], or an error of a ctx that has
// already ended. ctx has no say in the attempts that follow; Close ends them,
// after lingering (see [WithLinger]) if something is queued. Each failed attempt
// is reported as at any other time, see [WithMonitor]. A peer that answers with
// an ERROR ends the attempts, and what was queued for it is dropped; the
// [EventHandshakeFailed] matches [ErrPeerRefused]. Other failures, a peer of an
// incompatible type or a name that does not resolve among them, are retried.
//
// Until the first connection, Send on DEALER, PUSH and PAIR queues messages for
// it, as while reconnecting, up to [WithSndHWM]; with [WithImmediate] it queues
// none and waits for the connection instead. REQ.Send waits either way,
// ROUTER.Send returns [ErrNoRoute], PUB and XPUB have no subscriber to send to,
// and SUB and XSUB send their subscriptions once connected. DEALER and PUSH with
// several peers that are all absent spread what is sent over their queues, and
// what was queued for a peer that never appears stays there. A PAIR is taken by
// the peer it is dialling: another Connect returns [ErrPairAlreadyConnected].
//
// The first connection made this way is treated as a re-established one: it
// takes messages from a ROUTER's or a PAIR's queue, and with [WithImmediate]
// any at all, only once such a server has confirmed it (see [WithReconnect]).
//
// The option has no effect with WithReconnect(0, 0), which leaves nothing to
// retry with, or on inproc, where Connect goes on waiting for the Bind.
func WithConnectRetry() Option {
	return func(cfg *socketConfig) { cfg.connectRetry = true }
}

// connOptions returns the settings of each connection.
func (cfg *socketConfig) connOptions() []conn.Option {
	opts := []conn.Option{conn.WithMaxFrameBodySize(cfg.maxFrameSize)}
	if cfg.maxMessageSize > 0 {
		opts = append(opts, conn.WithMaxMessageSize(cfg.maxMessageSize))
	}
	if cfg.heartbeatInterval > 0 {
		opts = append(opts, conn.WithHeartbeat(cfg.heartbeatInterval, cfg.heartbeatTimeout))
	}
	return opts
}

// WithSndHWM sets the outbound pipe queue capacity. Panics if n <= 0.
//
// The writer of a connection takes several queued messages at once, at most 64,
// 64 KiB and an eighth of n. Those no longer count against the limit.
func WithSndHWM(n int) Option {
	if n <= 0 {
		panic("zmq4: WithSndHWM: n must be > 0")
	}
	return func(cfg *socketConfig) { cfg.sndHWM = n }
}

// WithRcvHWM sets the inbound pipe queue capacity. Panics if n <= 0.
func WithRcvHWM(n int) Option {
	if n <= 0 {
		panic("zmq4: WithRcvHWM: n must be > 0")
	}
	return func(cfg *socketConfig) { cfg.rcvHWM = n }
}

// WithSndHWMPolicy overrides the default overflow policy for this socket type.
// PUB and XPUB always drop, and REQ always waits. So do SUB and XSUB, with
// XSUB.Send: what they send upstream is never dropped for a full queue.
func WithSndHWMPolicy(p OverflowPolicy) Option {
	return func(cfg *socketConfig) { cfg.sndOverflow = p }
}

// withSndOverflow is an internal option used by socket-type constructors
// (e.g. NewPUB) to set a type-appropriate default before user opts are applied.
func withSndOverflow(p OverflowPolicy) Option {
	return func(cfg *socketConfig) { cfg.sndOverflow = p }
}

// WithZAPDomain configures ZAP authentication for this socket's server side.
// r must be started (via zap.NewRouter) before passing it here, and must
// outlive the socket. domain is a string identifying the security domain
// sent to the ZAP handler; use "" for the default domain.
//
// WithZAPDomain is additive: it may be combined with WithPLAINServer,
// WithCURVEServer, or WithNULL (the default). When ZAP is configured, it
// takes precedence over any local Authenticator / Authorizer callback.
func WithZAPDomain(r *zmqzap.Router, domain string) Option {
	return func(cfg *socketConfig) {
		cfg.zapCaller = zmqzap.NewClient(r)
		cfg.zapDomain = domain
	}
}

// WithMonitor wires ch as the monitoring channel for this socket. The socket
// emits a SocketEvent for each lifecycle transition (bind, connect, handshake,
// disconnect, close). When the socket closes it emits EventMonitorStopped and
// then closes ch, so consumers may use:
//
//	for ev := range ch { … }
//
// Endpoint is the address given to Bind or Connect in the events of binding and
// of dialling, and the address of the peer or of the connection in the events of
// an accepted connection, EventDisconnected and EventClosed. The address of a
// peer or of a connection has no scheme such as tcp://, and for an accepted ipc
// connection it does not tell peers apart. EventAcceptFailed has the address of
// the listener, also without a scheme.
//
// Give each socket a channel of its own. Of sockets that share one, the first to
// be closed closes it, and the others report nothing from then on. Do not pass a channel
// that a socket has closed to another one.
//
// The caller owns ch and must not close it. Events are dropped without blocking
// when ch is full; use a buffered channel sized to the expected burst. A nil ch
// is a no-op.
func WithMonitor(ch chan<- SocketEvent) Option {
	return func(cfg *socketConfig) { cfg.monitorCh = ch }
}

// lockedRand makes r safe for the handshakes of one option, which run
// concurrently. A nil r, which stands for crypto/rand, stays nil.
func lockedRand(r io.Reader) io.Reader {
	if r == nil {
		return nil
	}
	return &lockedReader{r: r}
}

type lockedReader struct {
	mu sync.Mutex
	r  io.Reader
}

func (l *lockedReader) Read(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.r.Read(p)
}
