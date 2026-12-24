#!/usr/bin/env python3
"""F4/F5a libzmq interop bridge.

Reads one line of JSON from stdin describing the desired role,
endpoint, mechanism, socket_type, and scenario; opens a libzmq socket;
runs the scenario; exits 0 on success.

JSON config schema:
    {
        "role":        "dialer" | "listener",
        "endpoint":    "tcp://127.0.0.1:5555" | "ipc:///tmp/zmq.sock",
        "mechanism":   "NULL" | "PLAIN" | "CURVE",
        "socket_type": "PAIR" | "REQ" | "REP" | "DEALER" | "ROUTER" |
                       "PUB" | "SUB" | "XPUB" | "XSUB" | "PUSH" | "PULL",
        "scenario":    "handshake" | "single" | "multipart",
        "plain":     {"user": "...", "pass": "..."}            # PLAIN only
        "curve":     {"server_key": "<z85>",                   # CURVE only
                      "secret_key": "<z85>",
                      "public_key": "<z85>",
                      "is_server":  true|false}
    }

Output (newline-delimited):
    "READY <endpoint>"   — emitted to stdout once the socket is bound/connected.
                            For listeners with port=0, the bound port is interpolated.
    "OK"                 — emitted on scenario success, then exit(0).
    "ERR <message>"      — emitted on failure, then exit(1).
"""

import json
import sys
import time
import zmq
from zmq.auth.thread import ThreadAuthenticator
from zmq.utils.monitor import recv_monitor_message

# No single wait may take longer, so that a bridge whose peer never shows up
# ends with an error instead of running forever.
TIMEOUT_MS = 20_000

HANDSHAKE_FAILED = (zmq.EVENT_HANDSHAKE_FAILED_NO_DETAIL
                    | zmq.EVENT_HANDSHAKE_FAILED_PROTOCOL
                    | zmq.EVENT_HANDSHAKE_FAILED_AUTH)


SOCKET_TYPES = {
    "PAIR":   zmq.PAIR,
    "REQ":    zmq.REQ,
    "REP":    zmq.REP,
    "DEALER": zmq.DEALER,
    "ROUTER": zmq.ROUTER,
    "PUB":    zmq.PUB,
    "SUB":    zmq.SUB,
    "XPUB":   zmq.XPUB,
    "XSUB":   zmq.XSUB,
    "PUSH":   zmq.PUSH,
    "PULL":   zmq.PULL,
}


def configure_security(sock: zmq.Socket, mechanism: str, params: dict) -> None:
    if mechanism == "NULL":
        return
    if mechanism == "PLAIN":
        if params.get("is_server", False):
            sock.plain_server = True
        else:
            sock.plain_username = params["user"].encode()
            sock.plain_password = params["pass"].encode()
        return
    if mechanism == "CURVE":
        if params["is_server"]:
            sock.curve_server = True
            sock.curve_secretkey = params["secret_key"].encode()
            sock.curve_publickey = params["public_key"].encode()
        else:
            sock.curve_serverkey = params["server_key"].encode()
            sock.curve_secretkey = params["secret_key"].encode()
            sock.curve_publickey = params["public_key"].encode()
        return
    raise ValueError(f"unknown mechanism {mechanism!r}")


def wait_event(monitor: zmq.Socket, wanted: int) -> None:
    """Block until the socket reports wanted; fail on a failed handshake."""
    deadline = time.monotonic() + TIMEOUT_MS / 1000
    while True:
        left = int((deadline - time.monotonic()) * 1000)
        if left <= 0 or not monitor.poll(left):
            raise TimeoutError(f"no {zmq.Event(wanted)!r}")
        event = recv_monitor_message(monitor)["event"]
        if event & HANDSHAKE_FAILED:
            raise RuntimeError(f"handshake failed: {event!r}")
        if event == wanted:
            return


def publish_until_gone(sock: zmq.Socket, monitor: zmq.Socket, frames: list) -> None:
    """Publish until the subscriber leaves.

    PUB drops what it sends before the subscription arrives, and does not tell
    when that is. The subscriber leaves once it has received a message.
    """
    deadline = time.monotonic() + TIMEOUT_MS / 1000
    while time.monotonic() < deadline:
        sock.send_multipart(frames)
        while monitor.poll(50):
            event = recv_monitor_message(monitor)["event"]
            if event & HANDSHAKE_FAILED:
                raise RuntimeError(f"handshake failed: {event!r}")
            if event == zmq.EVENT_DISCONNECTED:
                return
    raise TimeoutError("the subscriber did not leave")


def run_scenario(sock: zmq.Socket, monitor: zmq.Socket, scenario: str, socket_type: str) -> None:
    if scenario == "handshake":
        # Stay until the peer closes: closing first could cut off its handshake.
        wait_event(monitor, zmq.EVENT_HANDSHAKE_SUCCEEDED)
        wait_event(monitor, zmq.EVENT_DISCONNECTED)
        return

    if socket_type in ("REQ", "DEALER"):
        # Active sockets: initiate by sending first, then recv the echo.
        if scenario == "single":
            sock.send(b"INTEROP")
            sock.recv()
        elif scenario == "multipart":
            sock.send_multipart([b"INTEROP_P1", b"INTEROP_P2"])
            sock.recv_multipart()
        else:
            raise ValueError(f"unknown scenario {scenario!r}")
        return

    if socket_type == "ROUTER":
        # ROUTER always uses multipart (libzmq prepends identity frame).
        # recv_multipart gives [identity, ...frames]; send_multipart echoes back.
        frames = sock.recv_multipart()
        sock.send_multipart(frames)
        return

    if socket_type == "PUB":
        if scenario == "single":
            publish_until_gone(sock, monitor, [b"INTEROP"])
        elif scenario == "multipart":
            publish_until_gone(sock, monitor, [b"INTEROP", b"INTEROP_P1", b"INTEROP_P2"])
        else:
            raise ValueError(f"unknown scenario {scenario!r}")
        return

    if socket_type in ("SUB", "XSUB"):
        # SUB/XSUB: subscribe to all, then receive one message.
        if socket_type == "SUB":
            sock.setsockopt(zmq.SUBSCRIBE, b"")
        else:
            sock.send(b"\x01")  # XSUB has no SUBSCRIBE option (EINVAL)
        if scenario == "single":
            sock.recv()
        elif scenario == "multipart":
            sock.recv_multipart()
        else:
            raise ValueError(f"unknown scenario {scenario!r}")
        # The publisher may be gone by now. XSUB then queues its subscription
        # again for the next connection, and would linger on it.
        sock.setsockopt(zmq.LINGER, 0)
        return

    if socket_type == "XPUB":
        # XPUB: wait for the subscription, then send.
        sock.recv()
        if scenario == "single":
            sock.send(b"INTEROP")
        elif scenario == "multipart":
            sock.send_multipart([b"INTEROP", b"INTEROP_P1", b"INTEROP_P2"])
        else:
            raise ValueError(f"unknown scenario {scenario!r}")
        return

    if socket_type == "PUSH":
        # PUSH: active sender — always initiates.
        if scenario == "single":
            sock.send(b"INTEROP")
        elif scenario == "multipart":
            sock.send_multipart([b"INTEROP_P1", b"INTEROP_P2", b"INTEROP_P3"])
        else:
            raise ValueError(f"unknown scenario {scenario!r}")
        return

    if socket_type == "PULL":
        # PULL: passive receiver — waits for one message.
        if scenario == "single":
            sock.recv()
        elif scenario == "multipart":
            sock.recv_multipart()
        else:
            raise ValueError(f"unknown scenario {scenario!r}")
        return

    # PAIR, REP: passive echo.
    if scenario == "single":
        msg = sock.recv()
        sock.send(msg)
    elif scenario == "multipart":
        msgs = sock.recv_multipart()
        sock.send_multipart(msgs)
    else:
        raise ValueError(f"unknown scenario {scenario!r}")


def main() -> int:
    raw = sys.stdin.readline()
    cfg = json.loads(raw)

    ctx = zmq.Context.instance()
    socket_type_name = (cfg.get("socket_type") or "PAIR").upper()
    zmq_type = SOCKET_TYPES.get(socket_type_name, zmq.PAIR)
    sock = ctx.socket(zmq_type)
    sock.setsockopt(zmq.LINGER, TIMEOUT_MS)
    sock.setsockopt(zmq.RCVTIMEO, TIMEOUT_MS)
    sock.setsockopt(zmq.SNDTIMEO, TIMEOUT_MS)
    monitor = sock.get_monitor_socket()
    auth = None

    try:
        # Mechanism-specific options must be set BEFORE bind/connect.
        plain_params = dict(cfg.get("plain", {}))
        plain_params["is_server"] = cfg["role"] == "listener"
        curve_params = dict(cfg.get("curve", {}))
        if cfg["mechanism"] == "PLAIN" and plain_params["is_server"]:
            # A libzmq PLAIN server drops every client unless a ZAP handler
            # accepts it.
            auth = ThreadAuthenticator(ctx)
            auth.start()
            auth.configure_plain(domain="*", passwords={plain_params["user"]: plain_params["pass"]})
        configure_security(sock, cfg["mechanism"],
                           plain_params if cfg["mechanism"] == "PLAIN" else curve_params)

        if cfg["role"] == "listener":
            sock.bind(cfg["endpoint"])
            # libzmq replaces the wildcard port with a concrete one.
            real_endpoint = sock.getsockopt(zmq.LAST_ENDPOINT).decode()
            print(f"READY {real_endpoint}", flush=True)
        else:
            sock.connect(cfg["endpoint"])
            print(f"READY {cfg['endpoint']}", flush=True)

        run_scenario(sock, monitor, cfg["scenario"], socket_type_name)
        print("OK", flush=True)
        return 0
    except Exception as exc:
        print(f"ERR {type(exc).__name__}: {exc}", flush=True)
        return 1
    finally:
        sock.disable_monitor()
        monitor.close(linger=0)
        sock.close()
        if auth is not None:
            auth.stop()
        ctx.term()


if __name__ == "__main__":
    sys.exit(main())
