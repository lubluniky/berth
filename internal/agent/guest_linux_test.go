package agent

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestIOCapped(t *testing.T) {
	for s, want := range map[string]bool{
		"": false,
		"8:0 rbps=150000000 wbps=150000000 riops=max wiops=max\n": true,
		"8:0 rbps=max wbps=150000000 riops=max wiops=max\n":       false,
	} {
		if ioCapped(s) != want {
			t.Error(s)
		}
	}
}

func TestServiceGroups(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"system.slice", "docker", "berth.slice", "berthd.slice", "ci.slice", "boot.mount", "fuse.mount"} {
		_ = os.Mkdir(filepath.Join(root, d), 0o755)
		_ = os.WriteFile(filepath.Join(root, d, "cgroup.procs"), nil, 0o644)
	}
	_ = os.WriteFile(filepath.Join(root, "fuse.mount", "cgroup.procs"), []byte("7\n"), 0o644)
	_ = os.WriteFile(filepath.Join(root, "cgroup.procs"), nil, 0o644)
	want := []string{root + "/ci.slice", root + "/docker", root + "/fuse.mount", root + "/system.slice"}
	if got := serviceGroups(root); !slices.Equal(got, want) {
		t.Fatal(got)
	}
}

func TestWaits(t *testing.T) {
	var w waits
	now := time.Now()
	ask := func(cpu, mem, disk float64, full bool) (string, bool) {
		now = now.Add(2 * time.Second)
		return w.judge(now, cpu, mem, disk, full)
	}
	if s, _ := ask(90, 1, 1, false); s != "" {
		t.Fatal("a service at its own limit:", s)
	}
	for range 14 {
		if s, evict := ask(90, 0, 0, true); !strings.Contains(s, "CPU") || evict {
			t.Fatal(s, evict)
		}
	}
	ask(30, 0, 0, true) // better for a moment: the time starts anew
	for i := range 20 {
		if _, evict := ask(90, 0, 0, true); evict != (i >= 15) {
			t.Fatal(i, evict)
		}
	}
	if s, evict := ask(0, 6, 0, false); !strings.Contains(s, "memory") || !evict {
		t.Fatal(s, evict)
	}
	if s, evict := ask(0, 0, 26, false); !strings.Contains(s, "disk") || !evict {
		t.Fatal(s, evict)
	}
}

func TestKillTasksSparesTheCleaning(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"libpod-1.scope", "libpod-conmon-1.scope", "run-r1.scope", "buildah-2.scope"} {
		_ = os.Mkdir(filepath.Join(root, d), 0o755)
		_ = os.WriteFile(filepath.Join(root, d, "cgroup.kill"), nil, 0o644)
	}
	if err := killTasks(root); err != nil {
		t.Fatal(err)
	}
	for d, want := range map[string]string{"libpod-1.scope": "1", "libpod-conmon-1.scope": "", "run-r1.scope": "", "buildah-2.scope": "1"} {
		if b, _ := os.ReadFile(filepath.Join(root, d, "cgroup.kill")); string(b) != want {
			t.Errorf("%s: %q", d, b)
		}
	}
}

func TestRouterRule(t *testing.T) {
	f := Firewall{Cfg: &Config{Subnet: "10.9.0.0/16"}}
	if s := f.rules([]string{"10.0.0.0/8"}, []string{"none"}); strings.Contains(s, "iifname { ") {
		t.Fatal(s) // no note: whatever the server forwards is its own business
	}
	if got := cards([]string{"lo", "none"}); !slices.Equal(got, []string{"lo"}) {
		t.Fatal(got)
	}
}

func TestReadKernelReadsAll(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	want := strings.Repeat("0123456789", 3000)
	_ = os.WriteFile(p, []byte(want), 0o644)
	if got := string(readKernel(p)); got != want {
		t.Fatalf("%d of %d bytes", len(got), len(want))
	}
	if got := readKernel(p + "-missing"); got != nil {
		t.Fatal(got)
	}
}

func TestQuietNeverWaits(t *testing.T) {
	a := &Agent{boxes: map[string]*boxState{}}
	if !a.quiet() {
		t.Fatal("no tasks, and not quiet")
	}
	a.mu.Lock()
	if a.quiet() {
		t.Fatal("quiet, although nobody can tell")
	}
	a.boxes["t-abcdef"] = &boxState{}
	a.mu.Unlock()
	if a.quiet() {
		t.Fatal("quiet with a task")
	}
}
