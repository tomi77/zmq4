package curve_test

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/tomi77/zmq4/curve"
)

func TestSecretKeyIsNotPrinted(t *testing.T) {
	_, sec, err := curve.GenerateKeyPair(nil)
	if err != nil {
		t.Fatal(err)
	}
	// What each verb prints for the same bytes when nothing redacts them.
	raw := [32]byte(sec)
	for name, v := range map[string]any{
		"value":             sec,
		"pointer":           &sec,
		"field":             struct{ Key curve.SecretKey }{sec},
		"pointer to struct": &struct{ Key curve.SecretKey }{sec},
		"options":           curve.ServerOptions{OurSecretKey: &sec},
		"slice":             []curve.SecretKey{sec},
	} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "% x", "%d", "%o", "%b", "%c", "%U"} {
			got := fmt.Sprintf(verb, v)
			leaks := []string{strings.Trim(fmt.Sprintf(verb, raw[:]), "[]"), strings.Trim(fmt.Sprintf(verb, raw), "[]")}
			if _, list, ok := strings.Cut(fmt.Sprintf("%#v", raw), "{"); ok {
				leaks = append(leaks, strings.TrimSuffix(list, "}"))
			}
			leaks = append(leaks, hex.EncodeToString(raw[:]), strings.Trim(fmt.Sprint(raw), "[]"))
			for _, leak := range leaks {
				if strings.Contains(got, leak) {
					t.Errorf("%s of a %s prints the key", verb, name)
					break
				}
			}
		}
	}
	for _, v := range []any{sec, &sec} {
		if got := fmt.Sprint(v); got != "[REDACTED]" {
			t.Errorf("%T prints as %q", v, got)
		}
		if got := fmt.Sprintf("%#v", v); got != "curve.SecretKey([REDACTED])" {
			t.Errorf("%T prints as %q under %%#v", v, got)
		}
	}
}
