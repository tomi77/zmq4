package seccommon

// ZAPStatus returns code if it is a ZAP refusal, and "500" for a failed or
// meaningless answer. It is the whole reason of the ERROR sent to the peer.
func ZAPStatus(code string) string {
	switch code {
	case "300", "400", "500":
		return code
	}
	return "500"
}
