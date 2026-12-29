package box

import (
	"os"
	"path/filepath"
	"testing"
)

// push --clean empties the tree beside commands that wait, and must leave them their input.
func TestCleanLeavesInputOfWaitingCommands(t *testing.T) {
	d := t.TempDir()
	const in = ".berth-stdin-0123456789abcdef"
	for _, n := range []string{"a.txt", ".env", ".berth-stdin-notes", in} {
		if err := os.WriteFile(filepath.Join(d, n), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(d, "node_modules", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := clean(d); err != nil {
		t.Fatal(err)
	}
	if l, _ := os.ReadDir(d); len(l) != 1 || l[0].Name() != in {
		t.Errorf("left: %v", l)
	}
}
