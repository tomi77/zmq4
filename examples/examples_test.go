package examples_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Every example is a program that runs to completion.
func TestExamplesFinish(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		t.Run(e.Name(), func(t *testing.T) {
			bin := filepath.Join(t.TempDir(), "example")
			if out, err := exec.Command("go", "build", "-o", bin, "./"+e.Name()).CombinedOutput(); err != nil {
				t.Fatalf("build: %v\n%s", err, out)
			}
			// A lost message shows up in only some runs.
			for range 5 {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				out, err := exec.CommandContext(ctx, bin).CombinedOutput()
				cancel()
				if err != nil {
					t.Fatalf("run: %v\n%s", err, out)
				}
			}
		})
	}
}
