# zmq4

[![CI](https://github.com/tomi77/zmq4/actions/workflows/ci.yml/badge.svg)](https://github.com/tomi77/zmq4/actions/workflows/ci.yml)

Pure-Go [ZeroMQ](https://zeromq.org/) speaking [ZMTP 3.1](https://rfc.zeromq.org/spec/37/). No `cgo`. No `libzmq`.

Peers have to speak ZMTP 3.1: with `libzmq` that means 4.3.3 or newer.

A connection made with `Connect` over `tcp` or `ipc` is re-established when it
is lost; `WithReconnect(min, max)` sets the delays, and `WithReconnect(0, 0)`
turns it off. Code that calls `Connect` again after a loss has to stop doing so
(or turn reconnecting off), or it gets duplicate connections and messages. No
order is promised across a reconnect.

By default what is queued waits for the next connection, and `Send` goes on
taking messages meanwhile. Where a late message is worse than none, such as a
command to a device, `WithImmediate()` (libzmq's `ZMQ_IMMEDIATE`) drops the
queue with the connection and lets `Send` wait, or use another peer, until
there is a connection again. It is not a delivery guarantee: add
`WithHeartbeat` to notice a host that vanished without closing the connection.

Losing a connection can lose many messages, not only the one being sent: all
that the operating system had accepted and not yet delivered. Only what had not
been written is sent over the next connection, so use your own acknowledgements
where every message matters.

After a peer answers the handshake of a reconnect with an `ERROR`, reported as an
`EventHandshakeFailed` matching `ErrPeerRefused`, the socket
stops reconnecting to that endpoint and drops what it had queued for it, until
`Connect` is called again. A ZAP status `300` and a connection closed without
`ERROR` are retried, but a `500`, also for a passing failure of the handler,
stops the clients it refuses.

`Connect` waits for the peer and fails if nobody listens. With
`WithConnectRetry()` it returns at once over `tcp` and `ipc` and dials in the
background with the same delays; what is sent meanwhile is queued, unless the
socket has `WithImmediate()`.

`LastEndpoint()` returns the endpoint of the last `Bind`, with the port that
`tcp://127.0.0.1:*` was given.

`Send` with a context that is already done does not wait: it queues the message
if there is room and returns `ctx.Err()` if not. `Recv` with one may return
`ctx.Err()` although a message is queued; to receive without waiting, use a
`Poller` with a timeout of 0 first.

`Bind` on an `ipc` path replaces a socket file that nobody listens on.

`WithHeartbeat(interval, timeout)` sends `PING` and drops a peer that has gone
silent; it is off by default.

## Installation

```sh
go get github.com/tomi77/zmq4@latest
```

## Quick start

```go
ctx := context.Background()

rep := zmq4.NewREP(zmq4.WithNULL())
_ = rep.Bind(ctx, "tcp://127.0.0.1:5555")
defer rep.Close()

req := zmq4.NewREQ(zmq4.WithNULL())
_ = req.Connect(ctx, "tcp://127.0.0.1:5555")
defer req.Close()

_ = req.Send(ctx, zmq4.NewStringMsg("Hello"))
msg, _ := rep.Recv(ctx)   // msg.String() == "Hello"
_ = rep.Send(ctx, zmq4.NewStringMsg("World"))
reply, _ := req.Recv(ctx) // reply.String() == "World"
```

## Socket patterns

### Request-Reply ([RFC 28](https://rfc.zeromq.org/spec/28/))

`REQ` → `REP`: strict alternating send/receive.
`DEALER` → `ROUTER`: async, no alternation constraint.

```go
rep := zmq4.NewREP()
req := zmq4.NewREQ()
```

See [`examples/hello-world/`](./examples/hello-world/) and [`examples/router-dealer/`](./examples/router-dealer/).

### Publish-Subscribe ([RFC 29](https://rfc.zeromq.org/spec/29/))

```go
pub := zmq4.NewPUB()
sub := zmq4.NewSUB()
_ = sub.Subscribe("prices") // subscribe to topic prefix
```

`XPUB`/`XSUB` extend the pattern: `XPUB` can inspect subscription frames; `XSUB` can send them manually — enabling forwarding proxies.

See [`examples/pubsub/`](./examples/pubsub/) and [`examples/xpubxsub-proxy/`](./examples/xpubxsub-proxy/).

### Pipeline ([RFC 30](https://rfc.zeromq.org/spec/30/))

```go
push := zmq4.NewPUSH()
pull := zmq4.NewPULL()
```

`PUSH` distributes tasks round-robin across all connected `PULL` workers.

See [`examples/pipeline/`](./examples/pipeline/).

### Exclusive Pair ([RFC 31](https://rfc.zeromq.org/spec/31/))

```go
a := zmq4.NewPAIR()
b := zmq4.NewPAIR()
```

Exactly one peer; bidirectional.

See [`examples/pair/`](./examples/pair/).

## Closing

`Close` discards messages that `Send` accepted but that have not been written out
yet. To wait for them, set a linger period (negative means no limit):

```go
push := zmq4.NewPUSH(zmq4.WithLinger(time.Second))
```

Messages already received from a peer stay readable after it disconnects.

## Queues and high-water marks

Each peer has a send queue and a receive queue, 1000 messages each by default
(`WithSndHWM`, `WithRcvHWM`). The limits count messages, not bytes. To bound
what a peer can make you hold, `WithMaxFrameSize` limits each frame (32 MiB by
default) and `WithMaxMessageSize` a whole message (unlimited by default).

A peer's writer takes several queued messages at once and writes them together:
at most 64, 64 KiB, and an eighth of the send queue, and it never waits for more.
Those it has taken no longer count against the limit, so up to that many more
than `WithSndHWM` can be on their way to one peer; queues shorter than 16 are
written one message at a time. If the connection breaks, the messages of which
nothing was written stay queued where the queue itself does.

`PUSH`, `DEALER` and `REQ` pass over a peer whose send queue is full, so one that
stops reading does not hold up the others; what follows applies to them once
every queue is full. When a send queue is full, `PUB` and `XPUB` drop the message
for that peer. The other sending sockets make `Send` wait until there is room, the context is done
or the socket closes; `WithSndHWMPolicy(zmq4.Drop)` makes them drop instead.
`PUB` and `XPUB` always drop and `REQ` always waits, whatever the policy. `SUB`
and `XSUB` (`XSUB.Send` included) always wait too: what they send upstream is
never dropped for a full queue. `XSUB.Send` queues its message for every peer or
for none, so one full queue delays it for all of them. A subscription or cancel
given to it has to be a single frame (`ErrSubscriptionFrames`); other messages
are passed on with all their frames. Unlike
`libzmq`, `ROUTER` waits by default, so one slow peer can hold up its sender.

A full receive queue stops reading from that peer, which pushes back on the
sender. The exception is `XPUB`: it keeps up to `RcvHWM` subscription
notifications for `Recv` and drops further ones until there is room, so raise the
limit if many subscriptions can arrive faster than you read them. A peer is
reported once per topic, and its topics are cancelled when it disconnects.

## Monitoring

`WithMonitor` reports lifecycle events on a channel you supply:

```go
events := make(chan zmq4.SocketEvent, 64)
rep := zmq4.NewREP(zmq4.WithMonitor(events))
go func() {
	for ev := range events { // ends when rep is closed
		if ev.Type == zmq4.EventHandshakeFailed {
			log.Printf("%s: %v", ev.Endpoint, ev.Err)
		}
	}
}()
```

A server reports a peer it turns away after the handshake, such as a duplicate
identity, as `EventDisconnected` with `Err` set.

The socket never blocks on the channel: events are dropped while it is full. The
socket closes the channel, so do not close it or share it between sockets.

## Polling

A `Poller` waits for several sockets at once:

```go
poller := zmq4.NewPoller()
_ = poller.Add(pull, zmq4.POLLIN)
_ = poller.Add(sub, zmq4.POLLIN)

ready, err := poller.Poll(time.Second) // negative waits forever, 0 only checks
for _, ev := range ready {
	switch ev.Socket {
	case pull:
		msg, err := pull.Recv(ctx)
		// ...
	case sub:
		msg, err := sub.Recv(ctx)
		// ...
	}
}
```

A `Poller` belongs to one goroutine. `POLLOUT` means that some peer has room in
its queue, whatever the `REQ`/`REP` turn is. `PUB` and `XPUB` are always ready
for `POLLOUT`; `XPUB` is ready for `POLLIN` while subscriptions wait for `Recv`.
`SUB` is not ready for messages of a topic it has unsubscribed from, nor while
another goroutine is in its `Recv`.
`REQ` is ready for `POLLIN` only for the reply it is waiting for, or when the
peer it asked is gone. `REP` is not ready for `POLLIN` while it owes a reply.

## Security

Select a mechanism via constructor options:

```go
// No authentication (default).
zmq4.NewREP(zmq4.WithNULL())

// PLAIN — username/password (RFC 24).
zmq4.NewREQ(zmq4.WithPLAIN("alice", "s3cr3t"))          // client
zmq4.NewREP(zmq4.WithPLAINServer(myAuthenticator))       // server

// CURVE — public-key encryption (RFC 25/26).
zmq4.NewREQ(zmq4.WithCURVE(clientOptions))               // client
zmq4.NewREP(zmq4.WithCURVEServer(serverOptions))         // server
```

Keys and options come from the [`curve`](./curve/) package:

```go
serverPub, serverSec, err := curve.GenerateKeyPair(nil)
serverOptions := curve.ServerOptions{
	OurPublicKey: serverPub,
	OurSecretKey: &serverSec,
	Authorizer:   func(curve.PublicKey, curve.Metadata) error { return nil }, // accept all
}

clientPub, clientSec, err := curve.GenerateKeyPair(nil)
clientOptions := curve.ClientOptions{
	ServerKey:    serverPub,
	OurPublicKey: clientPub,
	OurSecretKey: &clientSec,
}
```

A client that the callback refuses is told only `400`, the ZAP code for a failed
authentication; the error of the callback is in the server's
`EventHandshakeFailed`. `Bind` returns an error for options that cannot work on a
server: `ErrSecurityMismatch` for `WithPLAIN` and `WithCURVE`, and another one for
`WithCURVEServer` without keys.

See [`examples/curve-security/`](./examples/curve-security/) for a self-contained CURVE example.

### ZAP

The [`zap`](./zap/) package moves the accept decision of a server into one
handler ([RFC 27](https://rfc.zeromq.org/spec/27/)), which can serve several
sockets. It runs in the same process.

```go
router := zap.NewRouter(zap.HandlerFunc(func(r zap.Request) (zap.Reply, error) {
	if r.Mechanism == "PLAIN" && check(r.Credentials[0], r.Credentials[1]) {
		return zap.Reply{StatusCode: zap.StatusOK}, nil
	}
	return zap.Reply{StatusCode: zap.StatusDenied}, nil
}))
defer router.Close() // after the sockets that use it

rep := zmq4.NewREP(
	zmq4.WithPLAINServer(nil), // ZAP decides
	zmq4.WithZAPDomain(router, "global"),
)
```

Always check `r.Mechanism`. The credentials are empty for `NULL`, the username
and password for `PLAIN`, and the client public key for `CURVE`. Requests are
handled one at a time, so a slow handler delays every handshake. A request
whose handshake has timed out is not handed to it, but the server does not
notice a client leaving before then: a burst of connections can delay the others
for up to the handshake timeout, and a lasting flood keeps them out.

`Reply.Metadata` replaces what the peer announced under the same name, so a
handler can set `Identity` to choose the routing id that `ROUTER` uses.
`Reply.UserID` appears on the server's `EventHandshakeSucceeded`.

An identity belongs to one peer at a time: `ROUTER` disconnects a second peer
that announces it, unless `WithRouterHandover` lets the newcomer take over.

> CURVE was made compatible with `libzmq` after `v1.0.0` and does not
> interoperate with that release: upgrade both ends together. A `v1.0.0` peer
> also does not know `PING`: it hands it to the application as a message. So do
> not use `WithHeartbeat` towards one, and expect one such message when a client
> reconnects to its `ROUTER` or `PAIR`.

## Benchmarks

Measured on Apple M1 (darwin/arm64), Go 1.27.
Compared against [go-zeromq/zmq4](https://github.com/go-zeromq/zmq4) v0.17.0 and [pebbe/zmq4](https://github.com/pebbe/zmq4) v1.4.0 (cgo wrapper over libzmq 4.3.5).
`go-zeromq` and `pebbe` support TCP only (inproc skipped).

Each pattern and message size runs in its own process (`-benchtime=3s -count=3`) so
accumulated GC pressure from earlier runs cannot skew later results. Numbers are medians
across the 3 runs; the `pebbe` column comes from a separate run on the same machine.
PAIR and PUSH/PULL stop the clock only after the receiver has every message.
Use `benchmarks/scripts/bench.sh` to reproduce.

```
cd benchmarks && ./scripts/bench.sh           # tomi77 + go-zeromq
cd benchmarks && ./scripts/bench.sh -tags libzmq  # include pebbe (requires libzmq)
```

### PAIR · one-way throughput (MB/s)

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   | 239 | 213 | 8.2 | 184 |
| 1 KiB  | 3 772 | 1 526 | 126 | 1 406 |
| 64 KiB | 243 000 | 4 468 | 3 633 | 3 162 |
| 1 MiB  | 3 991 000 † | 6 968 | 7 298 | 4 546 |

### PUSH/PULL · one-way throughput (MB/s)

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   | 219 | 195 | 7.2 | 182 |
| 1 KiB  | 3 519 | 1 447 | 112 | 1 399 |
| 64 KiB | 226 000 | 4 320 | 3 298 | 3 140 |
| 1 MiB  | 3 402 000 † | 6 097 | 6 479 | 4 513 |

### PUB/SUB · send-side throughput (MB/s) ‡

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   | 431 | 359 | 90 | 412 |
| 1 KiB  | 1 821 | 1 767 | 881 | 3 546 |
| 64 KiB | 6 222 | 5 484 | 3 027 | 5 448 |
| 1 MiB  | 10 749 | 10 614 | 4 329 | 6 225 |

### PUB/SUB · messages delivered per second (share dropped)

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   | 2.11 M (69%) | 2.55 M (56%) | 177 k (0%) | 333 k (95%) |
| 1 KiB  | 622 k (65%) | 750 k (57%) | 146 k (0%) | 333 k (90%) |
| 64 KiB | 81 k (15%) | 46 k (45%) | 21 k (0%) | 40 k (52%) |
| 1 MiB  | 5.9 k (40%) | 3.3 k (66%) | 1.8 k (0%) | 3.8 k (34%) |

† Inproc messages are delivered as Go channel values without copying bytes through
the wire — the reported MB/s reflects message-rate × size and is not bounded by memory
bandwidth.  
‡ `tomi77` and `pebbe` drop messages when a subscriber's queue is full, so the send-side
rate says how fast `Send` returns, not how much arrives; compare the delivered table.
`go-zeromq` dropped nothing in these runs.
PUB/SUB rates can vary between runs by almost 2×, so treat single cells with care.

### REQ/REP · round-trip latency (µs/op)

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   | 1.57 | 32.7 | 45.8 | 91.7 |
| 1 KiB  | 1.56 | 33.6 | 47.2 | 91.2 |
| 64 KiB | 1.56 | 65.6 | 74.1 | 146 |
| 1 MiB  | 1.58 | 340 | 341 | 533 |

### Heap allocations per operation (tcp)

| Pattern   | tomi77 | go-zeromq | pebbe |
|---|--:|--:|--:|
| PAIR      | 3 | 26 | 2 |
| PUSH/PULL | 3 | 26 | 2 |
| PUB/SUB   | 4–5 | 10–12 | 2–3 |
| REQ/REP   | 6–7 | 32 | 4 |

## Non-goals (for now)

- Backwards compatibility with ZMTP 3.0 / 2.0 / 1.0.
- Draft socket types (`CLIENT`/`SERVER`, `RADIO`/`DISH`, `SCATTER`/`GATHER`, `STREAM`).
- Higher-level patterns (Majordomo, Clone, Freelance, Zyre) — those may live in separate modules later.

## Documentation

Full API reference: [pkg.go.dev/github.com/tomi77/zmq4](https://pkg.go.dev/github.com/tomi77/zmq4)

Design documents: [`docs/specs/`](./docs/specs/)

## License

[MIT](./LICENSE)
