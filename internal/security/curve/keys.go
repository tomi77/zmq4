package curve

import (
	"crypto/rand"
	"crypto/subtle"
	"fmt"
	"io"

	"golang.org/x/crypto/nacl/box"
)

// PublicKey is a 32-byte Curve25519 public key. Values are safe to
// log, store, and transmit.
type PublicKey [32]byte

// SecretKey is a 32-byte Curve25519 secret key. Sensitive material;
// callers SHOULD call Zero() when no longer needed. Every fmt verb prints
// "[REDACTED]", for a value as well as for a pointer. fmt cannot do that for
// an unexported field of a struct: keep a *SecretKey there.
type SecretKey [32]byte

// Zero overwrites the key bytes with zero. Idempotent.
func (s *SecretKey) Zero() { clear(s[:]) }

// String returns a redacted placeholder. Value receiver on purpose: a method of
// the pointer alone is not used when a value is printed.
func (SecretKey) String() string { return redacted }

// GoString returns a redacted placeholder for %#v.
func (SecretKey) GoString() string { return "curve.SecretKey(" + redacted + ")" }

// Format redacts the key for all verbs; %x and %d do not use String.
func (s SecretKey) Format(f fmt.State, verb rune) { redact(f, verb, s.GoString()) }

// SharedKey is a 32-byte precomputed NaCl box key (the X25519 shared
// secret) ready for nacl/box.SealAfterPrecomputation. Same redaction
// and Zero() semantics as SecretKey.
type SharedKey [32]byte

// Zero overwrites the key bytes with zero. Idempotent.
func (s *SharedKey) Zero() { clear(s[:]) }

// String returns a redacted placeholder. See SecretKey.String.
func (SharedKey) String() string { return redacted }

// GoString returns a redacted placeholder for %#v.
func (SharedKey) GoString() string { return "curve.SharedKey(" + redacted + ")" }

// Format redacts the key for all verbs. See SecretKey.Format.
func (s SharedKey) Format(f fmt.State, verb rune) { redact(f, verb, s.GoString()) }

const redacted = "[REDACTED]"

func redact(f fmt.State, verb rune, goString string) {
	s := redacted
	if verb == 'v' && f.Flag('#') {
		s = goString
	}
	io.WriteString(f, s) //nolint:errcheck
}

// GenerateKeyPair returns a freshly generated long-term Curve25519
// keypair. rng supplies entropy; pass nil to use crypto/rand.Reader.
// The only error path is rng.Read failing.
func GenerateKeyPair(rng io.Reader) (PublicKey, SecretKey, error) {
	if rng == nil {
		rng = rand.Reader
	}
	pubArr, secArr, err := box.GenerateKey(rng)
	if err != nil {
		return PublicKey{}, SecretKey{}, fmt.Errorf("%w: %v", ErrCryptoRand, err)
	}
	var pub PublicKey
	var sec SecretKey
	copy(pub[:], pubArr[:])
	copy(sec[:], secArr[:])
	return pub, sec, nil
}

// lowOrderShared is what precompute gives for a low-order public key: X25519
// then yields zero, whatever the secret.
var lowOrderShared = precompute(PublicKey{}, &SecretKey{})

// agree is precompute that fails for a low-order public key. Anyone can compute
// the shared key of such a key, so it proves nothing about its sender.
func agree(peerPub PublicKey, ourSec *SecretKey) (*SharedKey, error) {
	shared := precompute(peerPub, ourSec)
	if subtle.ConstantTimeCompare(shared[:], lowOrderShared[:]) == 1 {
		return nil, ErrLowOrderKey
	}
	return shared, nil
}

// precompute wraps nacl/box.Precompute with the typed key wrappers.
// Used through agree; not exported because production callers don't need
// to drive precomputation themselves.
func precompute(peerPub PublicKey, ourSec *SecretKey) *SharedKey {
	var out SharedKey
	box.Precompute((*[32]byte)(&out), (*[32]byte)(&peerPub), (*[32]byte)(ourSec))
	return &out
}

// canonical reports whether k is the one encoding of its value: below 2^255-19.
// X25519 accepts others for the same key.
func canonical(k PublicKey) bool {
	if k[31] != 0x7f {
		return k[31] < 0x7f
	}
	for _, b := range k[1:31] {
		if b != 0xff {
			return true
		}
	}
	return k[0] < 0xed
}
