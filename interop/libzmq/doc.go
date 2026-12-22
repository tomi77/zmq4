// Package libzmq tests zmq4 against a locally installed libzmq through the cgo
// binding github.com/pebbe/zmq4. It is a separate module so that the library
// itself stays free of cgo.
//
//	cd interop/libzmq
//	go test -tags libzmq ./...             # must pass
//	go test -tags libzmq,knownbugs ./...   # also runs the known failures
package libzmq
