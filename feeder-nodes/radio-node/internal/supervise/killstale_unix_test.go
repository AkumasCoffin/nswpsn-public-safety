//go:build !windows

package supervise

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// A leftover rdio is matched by the agent's own components directory, so one
// from any version is reaped and an rdio-scanner installed elsewhere is not.
func TestKillStale_OnlyManagedInstall(t *testing.T) {
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("no sleep binary")
	}
	start := func(dir string) chan error {
		t.Helper()
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		bin := filepath.Join(dir, "rdio-scanner")
		if err := os.Symlink(sleep, bin); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(bin, "30")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		return done
	}
	root := t.TempDir()
	managed := filepath.Join(root, "components", "rdio") + string(filepath.Separator)
	ours := start(filepath.Join(managed, "6.14.1-beta.7"))
	theirs := start(filepath.Join(root, "own-rdio"))

	if n := KillStale([]string{managed}); n != 1 {
		t.Fatalf("reaped %d, want 1", n)
	}
	select {
	case <-ours:
	case <-time.After(5 * time.Second):
		t.Fatal("managed rdio still running")
	}
	select {
	case <-theirs:
		t.Fatal("an rdio outside the agent's components was killed")
	case <-time.After(200 * time.Millisecond):
	}
}
