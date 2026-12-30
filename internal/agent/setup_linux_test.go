package agent

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServiceUnitOOMPolicy(t *testing.T) {
	unit := serviceUnit()
	if !strings.Contains(unit, "\nOOMScoreAdjust=-900\n") {
		t.Fatalf("serviceUnit() missing OOMScoreAdjust=-900:\n%s", unit)
	}
	if !strings.Contains(unit, "\nOOMPolicy=continue\n") {
		t.Fatalf("serviceUnit() missing OOMPolicy=continue:\n%s", unit)
	}
}

// A server that is set up keeps its size: another one is another unit and another agent.json.
func TestPlanSizes(t *testing.T) {
	is := func(class string, cpu, mb int, first bool) *Config {
		return &Config{Class: class, CPU: cpu, MemMB: mb, DiskFirst: first}
	}
	for _, c := range []struct {
		name         string
		old          *Config
		o            SetupOptions
		cores, total int
		want         *Config // nil is a refusal
	}{
		{"new", nil, SetupOptions{}, 2, 3910, is("primary", 1, 2560, true)},
		{"new, named", nil, SetupOptions{CPU: 2, MemMB: 3300}, 2, 3910, is("primary", 2, 3300, true)},
		{"new, most", nil, SetupOptions{MemMB: 3398}, 2, 3910, is("primary", 1, 3398, true)},
		{"new, too much", nil, SetupOptions{MemMB: 3399}, 2, 3910, nil},
		{"new, too many cores", nil, SetupOptions{CPU: 3}, 2, 3910, nil},
		{"new, one core", nil, SetupOptions{}, 1, 3910, nil}, // the system keeps it
		{"new, one core named", nil, SetupOptions{CPU: 1}, 1, 3910, is("primary", 1, 2560, true)},
		{"new, no cores", nil, SetupOptions{CPU: -1}, 2, 3910, nil},
		{"new, memory not known", nil, SetupOptions{MemMB: 2560}, 2, 0, nil},
		{"new, below the bound", nil, SetupOptions{}, 2, 4607, is("primary", 1, 2560, true)},
		{"new, on the bound", nil, SetupOptions{}, 2, 4608, is("primary", 1, 2560, false)},
		{"new, 11 GB", nil, SetupOptions{}, 6, 11 << 10, is("primary", 5, 9216, false)},
		{"new, 251 GB", nil, SetupOptions{}, 32, 251 << 10, is("primary", 30, 235606, false)},
		{"new guest", nil, SetupOptions{Class: "guest"}, 2, 3910, nil},
		{"new guest, named", nil, SetupOptions{Class: "guest", MemMB: 1024}, 2, 3910, is("guest", 1, 1024, false)},
		{"new guest, too much", nil, SetupOptions{Class: "guest", MemMB: 3399}, 2, 3910, nil},
		{"new guest, 94 GB", nil, SetupOptions{Class: "guest"}, 18, 94 << 10, is("guest", 4, 24064, false)},
		{"again", is("primary", 1, 2560, true), SetupOptions{}, 2, 3910, is("primary", 1, 2560, true)},
		{"again, files in memory before", is("primary", 1, 3300, false), SetupOptions{}, 2, 3910, is("primary", 1, 3300, false)},
		{"again, the same size named", is("primary", 1, 2048, false), SetupOptions{MemMB: 2048}, 2, 4096, is("primary", 1, 2048, false)},
		{"again, never opened", is("primary", 1, 1862, false), SetupOptions{}, 2, 3910, nil},
		{"again, never opened, named", is("primary", 1, 1862, false), SetupOptions{MemMB: 2560}, 2, 3910, is("primary", 1, 2560, true)},
		{"again, more memory now", is("primary", 1, 2560, true), SetupOptions{MemMB: 6144}, 2, 8 << 10, is("primary", 1, 6144, false)},
		{"again, 94 GB", is("primary", 17, 88235, false), SetupOptions{Class: "primary"}, 18, 94 << 10, is("primary", 17, 88235, false)},
		{"again, guest", is("guest", 5, 7168, false), SetupOptions{}, 6, 28 << 10, is("guest", 5, 7168, false)},
		{"another class", is("guest", 5, 7168, false), SetupOptions{Class: "primary"}, 16, 28 << 10, is("primary", 15, 28<<10-28<<10/12, false)},
	} {
		got, err := planSizes(c.old, c.o, c.cores, c.total)
		if (err == nil) != (c.want != nil) {
			t.Errorf("%s: %v", c.name, err)
		} else if w := c.want; err == nil && (got.Class != w.Class || got.CPU != w.CPU || got.MemMB != w.MemMB || got.DiskFirst != w.DiskFirst) {
			t.Errorf("%s: %+v", c.name, got)
		}
	}
	if u := sliceUnit(&Config{Class: "primary", CPU: 30, MemMB: 235606}); !strings.Contains(u, "\nMemoryMax=236118M\n") {
		t.Errorf("another limit for all tasks:\n%s", u)
	}
	if b, _ := json.Marshal(&Config{}); strings.Contains(string(b), "disk_first") {
		t.Errorf("agent.json of every server changes: %s", b)
	}
}

// A refusal comes before the directory of berth and before Tailscale.
func TestRefusalChangesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.json")
	broken := filepath.Join(t.TempDir(), "agent.json")
	if err := os.WriteFile(broken, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		path  string
		o     SetupOptions
		total int
		ok    bool
	}{
		{"fits", path, SetupOptions{MemMB: 3398}, 3910, true},
		{"too much", path, SetupOptions{MemMB: 3399}, 3910, false},
		{"too much for a guest", path, SetupOptions{Class: "guest", MemMB: 3399}, 3910, false},
		{"too little", path, SetupOptions{MemMB: 1500}, 3910, false},
		{"guest without a size", path, SetupOptions{Class: "guest"}, 3910, false},
		{"too many cores", path, SetupOptions{CPU: 3}, 3910, false},
		{"no cores", path, SetupOptions{CPU: -1}, 3910, false},
		{"memory not known", path, SetupOptions{MemMB: 2560}, 0, false},
		{"broken agent.json", broken, SetupOptions{}, 3910, false},
	} {
		changed := 0
		_, err := lookFirst(c.path, c.o, 2, c.total, func() error { changed++; return nil })
		if (err == nil) != c.ok || (changed == 1) != c.ok {
			t.Errorf("%s: changed %d times, %v", c.name, changed, err)
		}
	}
	failed := errors.New("no tailnet")
	if _, err := lookFirst(path, SetupOptions{}, 2, 3910, func() error { return failed }); err != failed {
		t.Errorf("the error of the change is lost: %v", err)
	}
}

func TestHostFloorGoesByClass(t *testing.T) {
	for _, class := range []string{"primary", "guest"} {
		h := &LinuxHost{cfg: &Config{Class: class}}
		_, floor, total := h.memoryTotals()
		if total < 4<<10 {
			t.Skipf("%d MB here: both classes have the same floor", total)
		}
		want := max(512, total/20)
		if class == "guest" {
			want = max(512, total/20*3)
		}
		if floor != want {
			t.Errorf("%s with %d MB: %d instead of %d", class, total, floor, want)
		}
	}
}
