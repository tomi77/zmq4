package curve

import (
	"encoding/hex"
	"testing"

	"github.com/tomi77/zmq4/internal/wire"
)

// lowOrderKeys are the points for which X25519 gives zero whatever the secret,
// each also with the bit that X25519 ignores.
func lowOrderKeys(t *testing.T) map[string]PublicKey {
	t.Helper()
	keys := make(map[string]PublicKey)
	for _, s := range []string{
		"0000000000000000000000000000000000000000000000000000000000000000",
		"0100000000000000000000000000000000000000000000000000000000000000",
		"e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800",
		"5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157",
		"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
		"edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
		"eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
	} {
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		k := PublicKey(b)
		keys[s] = k
		k[31] |= 0x80
		keys[s+" with the high bit"] = k
	}
	return keys
}

// With a low-order key anyone can compute the shared key, so accepting one as a
// client's identity would take no secret at all.
func TestServerRejectsLowOrderClientKey(t *testing.T) {
	for name, bad := range lowOrderKeys(t) {
		t.Run(name, func(t *testing.T) {
			serverPub, serverSec := makePair(t)
			asked := false
			s, err := NewServer(ServerOptions{
				OurPublicKey: serverPub, OurSecretKey: &serverSec,
				Authorizer: func(PublicKey, wire.Metadata) error { asked = true; return nil },
			})
			if err != nil {
				t.Fatal(err)
			}
			pub, sec := makePair(t)
			c, err := NewClient(ClientOptions{ServerKey: serverPub, OurPublicKey: pub, OurSecretKey: &sec})
			if err != nil {
				t.Fatal(err)
			}
			hello, err := c.Start()
			if err != nil {
				t.Fatal(err)
			}
			welcome, _, err := s.Receive(hello)
			if err != nil {
				t.Fatal(err)
			}
			serverTrans, ck, err := parseWelcome(*welcome, c.handshakeShared)
			if err != nil {
				t.Fatal(err)
			}
			v, err := encodeVouch(c.transPub, serverPub, precompute(bad, &SecretKey{1, 2, 3}), nil)
			if err != nil {
				t.Fatal(err)
			}
			initiate, err := encodeInitiate(ck, v, bad, nil, precompute(serverTrans, &c.transSec), 2, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, done, err := s.Receive(initiate); done || err == nil {
				t.Fatalf("Receive(INITIATE) = done %v, err %v", done, err)
			}
			if asked {
				t.Fatal("the Authorizer was asked about a key nobody proved to hold")
			}
		})
	}
}

func TestServerRejectsLowOrderTransientKey(t *testing.T) {
	for name, bad := range lowOrderKeys(t) {
		t.Run(name, func(t *testing.T) {
			pub, sec := makePair(t)
			s, err := NewServer(ServerOptions{OurPublicKey: pub, OurSecretKey: &sec, Authorizer: acceptAll})
			if err != nil {
				t.Fatal(err)
			}
			hello, err := encodeHello(bad, precompute(bad, &SecretKey{1, 2, 3}), 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.Receive(hello); err == nil {
				t.Fatal("HELLO accepted")
			}
		})
	}
}

func TestClientRejectsLowOrderServerKey(t *testing.T) {
	for name, bad := range lowOrderKeys(t) {
		t.Run(name, func(t *testing.T) {
			pub, sec := makePair(t)
			c, err := NewClient(ClientOptions{ServerKey: bad, OurPublicKey: pub, OurSecretKey: &sec})
			if err != nil {
				return // the zero key is not even a valid option
			}
			if _, err := c.Start(); err == nil {
				t.Fatal("Start accepted the key")
			}
		})
	}
}

func TestClientRejectsLowOrderServerTransientKey(t *testing.T) {
	for name, bad := range lowOrderKeys(t) {
		t.Run(name, func(t *testing.T) {
			serverPub, serverSec := makePair(t)
			pub, sec := makePair(t)
			c, err := NewClient(ClientOptions{ServerKey: serverPub, OurPublicKey: pub, OurSecretKey: &sec})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Start(); err != nil {
				t.Fatal(err)
			}
			welcome, err := encodeWelcome(bad, cookie{}, precompute(c.transPub, &serverSec), nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := c.Receive(welcome); err == nil {
				t.Fatal("WELCOME accepted")
			}
		})
	}
}
