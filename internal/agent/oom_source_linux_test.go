package agent

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

// Read real Usage snapshots from a temporary scope. The peak includes
// file cache and may be full even if another cgroup hit its limit.
type oomScopeRT struct {
	*fakeRT
	dir, after string
}

func (r *oomScopeRT) Usage(id string) Usage {
	p := Podman{info: map[string]ctrInfo{id: {cgroup: r.dir}}}
	return p.Usage(id)
}

func (r *oomScopeRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if err := os.WriteFile(r.dir+"/memory.events", []byte(r.after), 0600); err != nil {
		return -1, err
	}
	return r.fakeRT.Exec(ctx, id, e)
}

func TestOOMSource(t *testing.T) {
	for _, tc := range []struct {
		name, before, after string
		peak, limit, code   int
		result, reason      string
	}{
		{"server", "oom 0", "oom 0", 1024, 1024, 137, "evicted", "the server"},
		{"previous command", "oom 7", "oom 7", 1024, 1024, 137, "evicted", "the server"},
		{"own", "oom 7", "oom 8", 1024, 1024, 137, "oom", "1024 MB"},
		{"grown", "oom 0", "oom 1", 1280, 1280, 137, "oom", "1280 MB"},
		{"low peak", "oom 0", "oom 1", 810, 1024, 137, "oom", "1024 MB"},
		{"partial", "oom 1", "oom 1", 1024, 1024, 1, "failed", "server itself"},
		{"shell caught server kill", "oom 0", "oom 0", 1951, 2048, 3, "failed", "server itself"},
		{"no baseline", "", "oom 2", 1024, 1024, 137, "oom", "1024 MB"},
		{"missing initial reading", "", "oom 0", 1024, 1024, 137, "oom", "1024 MB"},
		{"counter reset", "oom 7", "oom 2", 810, 1024, 137, "evicted", "the server"},
		{"no counter", "oom 0", "", 1024, 1024, 137, "oom", "1024 MB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := &oomScopeRT{fakeRT: newRT(), dir: t.TempDir(), after: tc.after + "\noom_kill 4\n"}
			rt.code = tc.code
			for name, value := range map[string]string{"cpu.stat": "usage_usec 1000\n", "memory.events": tc.before + "\noom_kill 3\n"} {
				if err := os.WriteFile(rt.dir+"/"+name, []byte(value), 0600); err != nil {
					t.Fatal(err)
				}
			}
			putMem(t, rt.dir+"/memory.peak", tc.peak)
			a, _, _ := setup(t, rt.fakeRT)
			a.RT = rt
			r := req("one", 1, 1024)
			if tc.code == 3 {
				r.MemMB = 2048 // the wrapper had not borrowed memory
			}
			r.Files = api.FilesDisk
			b, f := a.Reserve("desk", r)
			if f != nil {
				t.Fatal(f)
			}
			ready(t, a, b.ID)
			a.mu.Lock()
			a.boxes[b.ID].MemMaxMB = tc.limit
			a.mu.Unlock()
			id, f := a.Start(b.ID, api.ExecRequest{Command: "x", RequestID: "r"})
			if f != nil {
				t.Fatal(f)
			}
			a.mu.Lock()
			l := a.logs[id]
			a.mu.Unlock()
			var frames bytes.Buffer
			if err := l.stream(t.Context(), &frames, func() error { return nil }, 0, true); err != nil {
				t.Fatal(err)
			}
			// A quiet client prints notes but skips the final report.
			warned := false
			for frames.Len() > 0 {
				k, p, err := api.ReadFrame(&frames)
				if err != nil {
					t.Fatal(err)
				}
				if k == api.FrameNote && bytes.Contains(p, []byte("low server memory")) {
					warned = true
				}
			}
			if want := tc.code != 137 && tc.result == "failed"; warned != want {
				t.Errorf("partial server kill warning = %t, want %t", warned, want)
			}
			a.mu.Lock()
			defer a.mu.Unlock()
			d := a.history[0]
			if d.Result == "evicted" && (strings.Contains(d.Reason, "free") || !strings.Contains(d.Reason, "peak")) {
				t.Errorf("expected peak charge without post-kill free memory: %s", d.Reason)
			}
			if d.Result != tc.result || !strings.Contains(d.Reason, tc.reason) || (d.Result == "evicted" && d.ExitCode != 125) {
				t.Fatalf("got %s (%d): %s", d.Result, d.ExitCode, d.Reason)
			}
			if tc.code == 3 && (d.ExitCode != 3 || !strings.Contains(d.Reason, "killed a process") ||
				!strings.Contains(d.Reason, "1951 MB") || !strings.Contains(d.Reason, "2048 MB") ||
				!strings.Contains(d.Reason, "not retry") || strings.Contains(d.Reason, "--mem")) {
				t.Fatalf("missing partial failure receipt: %d %q", d.ExitCode, d.Reason)
			}
		})
	}
}
