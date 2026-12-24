//go:build interop

// Package fixture spins up a libzmq ZMQ_PAIR peer in a Docker
// container for F4 interop tests. Build tag interop ensures it is
// excluded from default test runs.
package fixture

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Role identifies the libzmq side's role in the pair.
type Role string

const (
	RoleDialer   Role = "dialer"
	RoleListener Role = "listener"
)

// Mechanism is the wire mechanism name.
type Mechanism string

const (
	MechNULL  Mechanism = "NULL"
	MechPLAIN Mechanism = "PLAIN"
	MechCURVE Mechanism = "CURVE"
)

// Scenario describes what the libzmq peer does after the socket opens.
type Scenario string

const (
	ScenarioHandshake Scenario = "handshake"
	ScenarioSingle    Scenario = "single"    // echo: recv 1, send 1.
	ScenarioMultipart Scenario = "multipart" // echo: recv N parts, send N parts.
)

// Spec describes one libzmq peer to spawn.
type Spec struct {
	Role      Role
	Endpoint  string // "tcp://127.0.0.1:0" or "ipc:///shared/zmq.sock" (resolved-port endpoint returned via Peer.ResolvedEndpoint).
	Mechanism Mechanism
	Scenario  Scenario

	// SocketType selects the libzmq socket type: "PAIR" (default),
	// "REQ", "REP", "DEALER", or "ROUTER". Empty string means "PAIR".
	SocketType string

	// IPCBindMountHost: when scheme is ipc, the path on the host that
	// must be bind-mounted into the container at the same location so
	// the UDS is visible to both sides. Ignored for tcp.
	IPCBindMountHost string

	PLAIN PlainParams
	CURVE CurveParams
}

type PlainParams struct {
	User string `json:"user,omitempty"`
	Pass string `json:"pass,omitempty"`
}

type CurveParams struct {
	ServerKey string `json:"server_key,omitempty"`
	SecretKey string `json:"secret_key,omitempty"`
	PublicKey string `json:"public_key,omitempty"`
	IsServer  bool   `json:"is_server"`
}

// Peer is a running libzmq peer process. ResolvedEndpoint holds the
// wildcard-replaced address (for tcp://*:0). Wait blocks until the
// scenario completes; Stop kills the process if the test wants to
// abort early.
type Peer struct {
	ResolvedEndpoint string

	cmd       *exec.Cmd
	container string

	outMu     sync.Mutex
	stdoutBuf strings.Builder
	stderrBuf strings.Builder

	done    chan struct{} // closed when the bridge has exited
	waitErr error         // valid once done is closed
}

// skip skips the test, or fails it if ZMQ4_INTEROP_REQUIRED is set: in CI a
// skipped suite would look like a passing one.
func skip(t *testing.T, format string, args ...any) {
	t.Helper()
	if os.Getenv("ZMQ4_INTEROP_REQUIRED") != "" {
		t.Fatalf(format, args...)
	}
	t.Skipf(format, args...)
}

// Start launches the libzmq bridge container with spec piped to stdin.
// Blocks until the bridge prints "READY <endpoint>" on stdout. Returns
// a Peer whose ResolvedEndpoint is the address callers should use.
//
// Linux-only: --network=host (host networking) and host bind-mounts
// for ipc do not behave as expected on Docker Desktop (macOS/Windows).
// On non-Linux hosts this function calls t.Skipf with a clear message.
//
// t.Cleanup automatically stops the peer at test end.
func Start(t *testing.T, spec Spec) *Peer {
	t.Helper()

	if runtime.GOOS != "linux" {
		skip(t, "interop fixture requires Linux (--network=host + host bind-mount for ipc); GOOS=%s", runtime.GOOS)
	}

	cfg := map[string]any{
		"role":        string(spec.Role),
		"endpoint":    spec.Endpoint,
		"mechanism":   string(spec.Mechanism),
		"scenario":    string(spec.Scenario),
		"socket_type": spec.SocketType,
		"plain":       spec.PLAIN,
		"curve":       spec.CURVE,
	}
	cfgJSON, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal spec: %v", err)
	}

	image, err := bridgeImage()
	if err != nil {
		t.Fatalf("bridge image: %v", err)
	}
	container := "zmq4-interop-" + strings.ToLower(rand.Text())

	// The user is ours, so that each side may connect to the ipc socket the
	// other one created.
	dockerArgs := []string{"run", "--rm", "-i", "--network=host", "--name", container,
		"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid())}
	if spec.IPCBindMountHost != "" {
		// Bind-mount the UDS directory so both bridge (in container)
		// and our F4 side (on host) see the same socket file.
		dockerArgs = append(dockerArgs,
			"-v", fmt.Sprintf("%s:%s", spec.IPCBindMountHost, spec.IPCBindMountHost))
	}
	dockerArgs = append(dockerArgs, image)

	cmd := exec.Command("docker", dockerArgs...)
	cmd.Stdin = strings.NewReader(string(cfgJSON) + "\n")

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}

	if err := cmd.Start(); err != nil {
		skip(t, "docker not available: %v", err) // skip rather than fail when Docker is missing.
	}

	p := &Peer{cmd: cmd, container: container, done: make(chan struct{})}
	t.Cleanup(p.Stop)

	// Read stdout in a goroutine; capture all lines for diagnostics
	// and signal once we see READY.
	readyCh := make(chan string, 1)
	var readers sync.WaitGroup
	readers.Go(func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			p.outMu.Lock()
			p.stdoutBuf.WriteString(line)
			p.stdoutBuf.WriteString("\n")
			p.outMu.Unlock()
			if strings.HasPrefix(line, "READY ") {
				select {
				case readyCh <- strings.TrimPrefix(line, "READY "):
				default:
				}
			}
		}
	})
	readers.Go(func() {
		out, _ := io.ReadAll(stderr)
		p.outMu.Lock()
		p.stderrBuf.Write(out)
		p.outMu.Unlock()
	})
	go func() {
		readers.Wait() // exec.Cmd.Wait closes the pipes, so read them first
		p.waitErr = cmd.Wait()
		close(p.done)
	}()

	select {
	case ep := <-readyCh:
		p.ResolvedEndpoint = ep
	case <-p.done:
		select {
		case ep := <-readyCh:
			p.ResolvedEndpoint = ep
		default:
			t.Fatalf("libzmq bridge exited before READY: %v; %s", p.waitErr, p.output())
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("libzmq bridge did not signal READY within 15 s; %s", p.output())
	}
	return p
}

// output describes what the bridge has printed so far.
func (p *Peer) output() string {
	p.outMu.Lock()
	defer p.outMu.Unlock()
	return fmt.Sprintf("stdout: %s; stderr: %s", p.stdoutBuf.String(), p.stderrBuf.String())
}

// Done returns a channel that is closed when the bridge has exited.
func (p *Peer) Done() <-chan struct{} { return p.done }

// Wait blocks until the bridge exits and fails the test if it reported an
// error. Tests that exercise scenarios call this after they finish driving
// the F4 side, to verify the peer also saw clean completion.
func (p *Peer) Wait(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-p.done:
		if p.waitErr != nil {
			t.Fatalf("libzmq bridge exited with error: %v; %s", p.waitErr, p.output())
		}
	case <-time.After(timeout):
		t.Fatalf("libzmq bridge did not exit within %v; %s", timeout, p.output())
	}
}

// Stop removes the bridge container if it is still running. Idempotent.
func (p *Peer) Stop() {
	select {
	case <-p.done:
		return
	default:
	}
	// Killing the docker client would leave its container running.
	_ = exec.Command("docker", "rm", "-f", p.container).Run()
	_ = p.cmd.Process.Kill()
	<-p.done
}

// Stdout returns the accumulated stdout for diagnostics.
func (p *Peer) Stdout() string {
	p.outMu.Lock()
	defer p.outMu.Unlock()
	return p.stdoutBuf.String()
}

// PairMetadata returns the wire.Metadata that both peers must inject
// to keep libzmq happy (it requires Socket-Type to be set).
func PairMetadata() (name, value []byte) {
	return []byte("Socket-Type"), []byte("PAIR")
}

// interopDir is the directory with the Dockerfile and the bridge. It does not
// depend on the working directory, which differs between the packages that use
// this fixture.
func interopDir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Dir(filepath.Dir(file))
}

// bridgeImage names the image after what it is built from, so that an image
// left from before a change is not used.
var bridgeImage = sync.OnceValues(func() (string, error) {
	h := sha256.New()
	for _, name := range []string{"Dockerfile", filepath.Join("bridge", "bridge.py")} {
		b, err := os.ReadFile(filepath.Join(interopDir(), name))
		if err != nil {
			return "", err
		}
		h.Write(b)
	}
	return fmt.Sprintf("zmq4-interop-bridge:%x", h.Sum(nil)[:6]), nil
})

// EnsureDockerImage checks that the bridge image exists locally and
// builds it if missing.
func EnsureDockerImage(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		skip(t, "interop fixture requires Linux; GOOS=%s", runtime.GOOS)
	}
	image, err := bridgeImage()
	if err != nil {
		t.Fatalf("bridge image: %v", err)
	}
	if exec.Command("docker", "image", "inspect", image).Run() == nil {
		return
	}
	t.Logf("%s not present; building", image)
	dir := interopDir()
	out, err := exec.Command("docker", "build",
		"-t", image,
		"-f", filepath.Join(dir, "Dockerfile"),
		filepath.Join(dir, "bridge")).CombinedOutput()
	if err != nil {
		skip(t, "cannot build interop image: %v\n%s", err, out)
	}
}
