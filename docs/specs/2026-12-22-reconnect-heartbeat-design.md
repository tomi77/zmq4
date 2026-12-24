# Frame limit, heartbeat and reconnect

Date: 2026-12-22. Status: approved. ZMTP 3.1 stays the only version.

Each stage is its own pull request: frame limit, heartbeat, reconnect, README.

## 1. `WithMaxFrameSize(n int64)`

- Caps the body of one received frame. Default `wire.MaxFrameBodySize`
  (32 MiB). Panics if `n <= 0`.
- A larger frame drops the connection. It is not a limit on a whole multipart
  message.
- Under CURVE the reader allows the MESSAGE overhead on top of `n`.
- The `inproc` fast path does not frame messages, so the limit does not apply.
- The buffer is allocated from the size the peer declares.

**Amendment (2026-12-24).** The buffer grows as the body arrives. The limit is
for message frames; commands may be up to 64 bytes even if `n` is lower.

## 2. `WithHeartbeat(interval, timeout)`

- Off by default. Lives in `internal/conn`, so it covers every socket type.
- A goroutine per connection writes `PING` every `interval`, with
  `interval + timeout` as its TTL: `libzmq` drops a peer it has not heard from
  within the TTL, so a shorter one would break idle connections. Write errors are ignored: the reader notices a dead connection, and
  unread data is not discarded.
- The connection is dropped if nothing arrives within `timeout` of a `PING`,
  that is, if a read waits `interval + timeout`. The deadline is set before each
  read from the network, so time spent blocked on a full receive queue does not
  count, and a slow large frame counts as activity.
- The TTL in a peer's `PING` (tenths of a second) is honoured the same way.
- Not used on `inproc`.
- Limit: a socket whose application does not read cannot answer the peer's
  `PING`, so the peer may drop it. Its own heartbeat keeps the connection alive
  only if it is enabled too.

## 3. Reconnect

- The connecting side reconnects. The first `Connect` still blocks and returns
  its error; reconnecting starts after a successful connection is lost.
- `WithReconnect(min, max)`: delay starts at 100 ms and doubles up to 30 s;
  `WithReconnect(0, 0)` disables it. The delay is reset only after a connection
  has lasted a while, so a peer that drops us right after the handshake is not
  retried every 100 ms. Handshake failures are retried too.
- Attempts use a context tied to the socket, not the one given to `Connect`.
- Not used on `inproc`: a dial to an unbound name waits, and could pair with an
  unrelated later `Bind`.

### Queue

The send queue belongs to the endpoint and is handed from one connection to the
next. `Send` prefers connected peers; it queues for a disconnected endpoint only
when there is no connected one, up to the send high-water mark. `POLLOUT`
follows the same rule. Data already handed to the kernel can be lost.

| Socket | On a lost connection |
|---|---|
| `REQ` | `Recv` returns `io.EOF`; the queue is discarded |
| `REP` | the queue is discarded: the new connection does not expect those replies |
| `SUB`, `XSUB` | the queue is discarded and subscriptions are replayed. Subscriptions sent with `XSUB.Send` are recorded for this |
| `ROUTER` | a peer without an identity keeps the generated one. If it returns with a different explicit identity, the queue is discarded |
| `PUSH`, `DEALER`, `PAIR` | the queue is kept |
| `PUB`, `XPUB` | the queue is kept, and the old filter keeps queueing during the outage. The new connection filters by it in addition to the peer's own subscriptions, which alone are handed on to the one after, if there are any (amended 2026-12-23; it used to start empty, which lost messages until the peer had subscribed again). `XPUB` reports the subscriptions of each connection anew |

`SUB` also filters what it receives, as `libzmq` does: a publisher's retained
queue may hold messages for topics the restarted subscriber no longer wants.
Recorded `XSUB.Send` subscriptions are reference-counted, so a cancel is
forwarded only when it has matched every subscribe. A full queue under the
`Drop` policy drops the message without an error.

### Close

Reconnect goroutines are not part of the wait that precedes lingering. While
lingering they keep trying only as long as something is queued.

**Amendment (2026-12-23).** A `ROUTER` or `PAIR` server can turn a connection
away after the handshake, which the client cannot see at once. A reconnected
pipe whose peer is one of them therefore sends `PING` first, and starts on its
queue when the peer sends anything but `ERROR`: only a connection that was
taken is read. The wait also ends when the connection does, leaving the queue
for the next one, and after the handshake timeout, for peers that do not answer
`PING`. A closing socket waits for this within its linger period. `v1.0.0` of
this library hands a `PING` to the application as a message.

Over `inproc`, the two ends of a connection share one record of whether they
link their pipes. An end that fails or gives up declines by closing, so the
other one never waits for it.

**Amendment (2026-12-24).** Not every handshake failure is retried. After a peer
answers a reconnect's handshake with `ERROR`, the endpoint is given up and what
was queued for it is dropped, until `Connect` is called again. ZAP 300 (no
`ERROR` is sent) and a connection closed without one are retried. A publisher's
inherited filter is emptied one handshake timeout after the new handshake.
