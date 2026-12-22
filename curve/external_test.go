package curve_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Go only enforces internal/ visibility across module boundaries, so no test
// inside this module can show that CURVE is usable from outside it. This one
// builds the CURVE example as a separate module.
func TestCURVEExampleBuildsOutsideTheModule(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the go command")
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	read := func(path string) string {
		b, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	gomod := strings.Replace(read("go.mod"), "module github.com/tomi77/zmq4", "module example.com/outside", 1)
	gomod += "\nrequire github.com/tomi77/zmq4 v0.0.0\n\nreplace github.com/tomi77/zmq4 => " + root + "\n"
	write("go.mod", gomod)
	write("go.sum", read("go.sum"))
	write("main.go", read("examples/curve-security/main.go"))

	cmd := exec.Command("go", "vet", "-mod=mod", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("outside module cannot build the CURVE example: %v\n%s", err, out)
	}
}
