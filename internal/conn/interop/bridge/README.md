# F4 libzmq interop bridge

Used only by `internal/conn/interop/*_test.go` and `interop/interop_test.go`
(build tag `interop`).
Not part of the production runtime.

The bridge is a Python (`pyzmq`) program that opens a single libzmq
socket per invocation. It is launched in a Docker container
(see `../Dockerfile`) by the Go fixture (`../fixture/fixture.go`).

Run-by-hand for debugging:

    docker build -t zmq4-interop-bridge -f ../Dockerfile .
    echo '{"role":"listener","endpoint":"tcp://*:5555","mechanism":"NULL","scenario":"handshake"}' \
        | docker run --rm -i --network=host zmq4-interop-bridge

Expected output:

    READY tcp://0.0.0.0:5555
    OK

The bridge accepts exactly one line of JSON on stdin (schema in
`bridge.py` docstring) and exits with status 0 on success.

The `handshake` scenario ends when a peer has connected and left again; no wait
takes longer than 20 seconds.

The tests build the image themselves and tag it with a hash of the `Dockerfile`
and `bridge.py`, so a change to either is picked up. They need Linux and are
skipped without Docker; set `ZMQ4_INTEROP_REQUIRED=1` to have them fail instead.
