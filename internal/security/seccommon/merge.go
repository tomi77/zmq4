package seccommon

import "github.com/tomi77/zmq4/internal/wire"

// MergeZAPMetadata returns what is known about a peer once ZAP has accepted it:
// the properties it announced and those of the ZAP reply. Where both name a
// property, the ZAP one stands, so that a peer cannot choose what the server
// assigns to it. Socket-Type is the exception: it says what the peer is, and is
// always the peer's own. The result aliases peer only when zap is empty.
func MergeZAPMetadata(peer, zap wire.Metadata) wire.Metadata {
	if len(zap) == 0 {
		return peer
	}
	const socketType = "Socket-Type"
	merged := make(wire.Metadata, 0, len(peer)+len(zap))
	for _, p := range CloneMetadata(peer) {
		name := string(p.Name)
		if _, assigned := zap.Get(name); !assigned || isName(p, socketType) {
			merged = append(merged, p)
		}
	}
	for _, p := range zap {
		if !isName(p, socketType) {
			merged = append(merged, p)
		}
	}
	return merged
}

// isName compares the way wire.Metadata.Get does.
func isName(p wire.MetadataProperty, name string) bool {
	_, ok := wire.Metadata{p}.Get(name)
	return ok
}
