# zmq4

[![CI](https://github.com/tomi77/zmq4/actions/workflows/ci.yml/badge.svg)](https://github.com/tomi77/zmq4/actions/workflows/ci.yml)

Pure-Go [ZeroMQ](https://zeromq.org/) speaking [ZMTP 3.1](https://rfc.zeromq.org/spec/37/). No `cgo`. No `libzmq`.

Peers have to speak ZMTP 3.1: with `libzmq` that means 4.3.3 or newer.

A connection made with `Connect` over `tcp` or `ipc` is re-established when it
is lost; `WithReconnect(min, max)` sets the delays, and `WithReconnect(0, 0)`
turns it off. Code that calls `Connect` again after a loss has to stop doing so
(or turn reconnecting off), or it gets duplicate connections and messages. No
order is promised across a reconnect.

After a peer answers the handshake of a reconnect with an `ERROR`, the socket
stops reconnecting to that endpoint and drops what it had queued for it, until
`Connect` is called again. A ZAP status `300` and a connection closed without
`ERROR` are retried, but a `500`, also for a passing failure of the handler,
stops the clients it refuses.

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

Measured on Apple M1 (darwin/arm64), Go 1.24.
Compared against [go-zeromq/zmq4](https://github.com/go-zeromq/zmq4) v0.17.0 and [pebbe/zmq4](https://github.com/pebbe/zmq4) v1.4.0 (cgo wrapper over libzmq 4.3.5).
`go-zeromq` and `pebbe` support TCP only (inproc skipped).

Each benchmark pattern runs in its own process (`-benchtime=3s -count=5`) so accumulated
GC pressure from earlier runs cannot skew later results. Numbers are medians across the 5
runs. Use `benchmarks/scripts/bench.sh` to reproduce.

```
cd benchmarks && ./scripts/bench.sh           # tomi77 + go-zeromq
cd benchmarks && ./scripts/bench.sh -tags libzmq  # include pebbe (requires libzmq)
```

### PAIR · one-way throughput (MB/s)

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   |         197 |    26.5 |     8.8 |   174   |
| 1 KiB  |       3 119 |   406   |   134   | 1 434   |
| 64 KiB |     203 000 | 5 540   | 3 923   | 3 445   |
| 1 MiB  | 3 252 000 † | 8 009   | 5 888   | 4 844   |

### PUSH/PULL · one-way throughput (MB/s)

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   |         189 |    23.7 |     8.9 |   175   |
| 1 KiB  |       3 087 |   372   |   134   | 1 367   |
| 64 KiB |     194 000 | 5 182   | 3 442   | 3 326   |
| 1 MiB  | 3 089 000 † | 6 528   | 7 022   | 4 849   |

### PUB/SUB · send-side throughput (MB/s) ‡

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   |   598   |   340   |    95   |   402   |
| 1 KiB  | 2 618   | 1 133   |   980   | 3 496   |
| 64 KiB | 7 308   | 5 570   | 1 934   | 5 204   |
| 1 MiB  | 6 293   | 9 600   | 1 916   | 4 593   |

† Inproc messages are delivered as Go channel values without copying bytes through
the wire — the reported MB/s reflects message-rate × size and is not bounded by memory
bandwidth.  
‡ PUB drops messages when the outbound queue is full; numbers reflect send-side rate and
have high run-to-run variance (±2×) due to the interaction between drop policy and
goroutine scheduling.

### REQ/REP · round-trip latency (µs/op)

| Message size | tomi77 inproc | tomi77 tcp | go-zeromq tcp | pebbe tcp |
|---|--:|--:|--:|--:|
| 64 B   |  1.37 |  27.5 |  36.7 |   84.8 |
| 1 KiB  |  1.35 |  28.1 |  40.2 |   88.7 |
| 64 KiB |  1.33 |  53.4 |  66.4 |  132.4 |
| 1 MiB  |  1.33 | 293   | 276   |  510   |

### Heap allocations per operation (tcp)

| Pattern   | tomi77 | go-zeromq | pebbe |
|---|--:|--:|--:|
| PAIR      |  3 | 26 | 1 |
| PUSH/PULL |  3 | 26 | 1 |
| PUB/SUB   | 4–5 | 10–17 | 2–3 |
| REQ/REP   |  8 | 32 | 4 |

## Non-goals (for now)

- Backwards compatibility with ZMTP 3.0 / 2.0 / 1.0.
- Draft socket types (`CLIENT`/`SERVER`, `RADIO`/`DISH`, `SCATTER`/`GATHER`, `STREAM`).
- Higher-level patterns (Majordomo, Clone, Freelance, Zyre) — those may live in separate modules later.

## Documentation

Full API reference: [pkg.go.dev/github.com/tomi77/zmq4](https://pkg.go.dev/github.com/tomi77/zmq4)

Design documents: [`docs/specs/`](./docs/specs/)

## License

[MIT](./LICENSE)
