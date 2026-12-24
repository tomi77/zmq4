// Package curve holds the keys and options of the CURVE security mechanism
// (RFC 25/26), for use with zmq4.WithCURVE and zmq4.WithCURVEServer.
//
//	serverPub, serverSec, err := curve.GenerateKeyPair(nil)
//	rep := zmq4.NewREP(zmq4.WithCURVEServer(curve.ServerOptions{
//		OurPublicKey: serverPub,
//		OurSecretKey: &serverSec,
//		Authorizer: func(client curve.PublicKey, _ curve.Metadata) error {
//			return nil // accept every client
//		},
//	}))
//
// Keys are raw 32-byte values; Z85 armoring is up to the application.
package curve

import (
	"io"

	"github.com/tomi77/zmq4/internal/security/curve"
	"github.com/tomi77/zmq4/internal/wire"
)

type (
	// PublicKey is a Curve25519 public key.
	PublicKey = curve.PublicKey
	// SecretKey is a Curve25519 secret key. Call Zero when done with it, which
	// for a key given to a socket is after the socket is closed. fmt
	// prints it as [REDACTED], but not from an unexported field of a struct:
	// keep a *SecretKey there.
	SecretKey = curve.SecretKey
	// Authorizer decides whether a client key may connect; a non-nil error
	// rejects it.
	Authorizer = curve.Authorizer
	// Metadata is the list of properties a peer sends during the handshake.
	Metadata = wire.Metadata
	// MetadataProperty is one name/value pair of Metadata.
	MetadataProperty = wire.MetadataProperty
)

// ClientOptions configures the connecting side.
type ClientOptions struct {
	// ServerKey is the long-term public key of the server. Required.
	ServerKey PublicKey
	// OurPublicKey is the long-term public key of this client. Required.
	OurPublicKey PublicKey
	// OurSecretKey is the matching secret key. Required. It is referenced, not
	// copied, and used at every handshake, reconnects included.
	OurSecretKey *SecretKey
	// Rand supplies entropy; nil stands for crypto/rand.Reader. It is read
	// under a lock belonging to one zmq4.WithCURVE option, so do not share a
	// reader that is unsafe for concurrent use between options.
	Rand io.Reader
}

// ServerOptions configures the binding side.
type ServerOptions struct {
	// OurPublicKey is the long-term public key of the server. Required.
	OurPublicKey PublicKey
	// OurSecretKey is the matching secret key. Required. It is used as
	// described in ClientOptions.
	OurSecretKey *SecretKey
	// Authorizer decides which clients may connect. Without one every client is
	// rejected, unless zmq4.WithZAPDomain decides.
	Authorizer Authorizer
	// Rand is used as described in ClientOptions.
	Rand io.Reader
}

// GenerateKeyPair returns a new long-term key pair read from r, or from
// crypto/rand.Reader if r is nil.
func GenerateKeyPair(r io.Reader) (PublicKey, SecretKey, error) {
	return curve.GenerateKeyPair(r)
}
