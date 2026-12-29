package box

import (
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// A helper that hangs ends by its key, and one with another key goes on.
func TestKillPackFindsBothHelpers(t *testing.T) {
	for _, name := range []string{"box-tar", "box-have"} {
		dir := t.TempDir()
		if err := syscall.Mkfifo(filepath.Join(dir, name), 0o600); err != nil {
			t.Fatal(err)
		}
		start := func(key string) chan error {
			c := exec.Command("cat", name, key) // hangs at the first of them
			c.Dir = dir
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			end := make(chan error, 1)
			go func() { end <- c.Wait() }()
			t.Cleanup(func() { _ = c.Process.Kill() })
			return end
		}
		one, other := start("key-one-"+name), start("key-other-"+name)
		time.Sleep(100 * time.Millisecond)
		if err := killPack("key-one-" + name); err != nil {
			t.Fatal(err)
		}
		select {
		case <-one:
		case <-time.After(3 * time.Second):
			t.Errorf("%s goes on", name)
		}
		select {
		case err := <-other:
			t.Errorf("%s with another key ended too: %v", name, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
