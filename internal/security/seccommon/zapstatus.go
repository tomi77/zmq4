package seccommon

// ZAPTemporary is the ZAP status of a temporary failure. RFC 27 has the server
// close the connection without an ERROR.
const ZAPTemporary = "300"

// ZAPStatus returns code if it is a ZAP refusal, and "500" for a failed or
// meaningless answer. Unless it is ZAPTemporary, it is the whole reason of the
// ERROR sent to the peer.
func ZAPStatus(code string) string {
	switch code {
	case ZAPTemporary, "400", "500":
		return code
	}
	return "500"
}

// AuthRefused is the reason of the ERROR sent to a client that the server's own
// callback refused: the ZAP code for that, which libzmq recognises.
const AuthRefused = "400"
