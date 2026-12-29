package agent

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func TestMemoryHonestNeighbour(t *testing.T) {
	a, _, _ := setup(t, newRT())
	grew, _ := memoryBox(t, a, "grew", 4096)
	grew.MemMaxMB = 6000
	honest, _ := memoryBox(t, a, "honest", 2048)
	honest.spec.InMemory, honest.spec.DiskGB = true, 10
	other, _ := memoryBox(t, a, "other", 2048)
	other.MemMaxMB = 3072
	held := map[string]int{"grew": 5900, "honest": 10048, "other": 3000}
	if got := mostOver([]*boxState{honest, other, grew}, held); got != grew {
		t.Fatalf("evicting %s", got.ID)
	}
}

func TestMemoryKernelCharge(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "files", 1024)
	pressureMB(t, cg, 900, 0, 0)
	putMem(t, cg+"/container/memory.current", 1010)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
}

func TestMemorySlowScope(t *testing.T) {
	bin := t.TempDir()
	// Block only the first call. Its timeout must not strand the watcher.
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "slow", 1024)
	defer close(b.cancel)
	rt.cgroup = cg
	putMem(t, cg+"/memory.max", 1024)
	pressureMB(t, cg, 600, 0, 0)
	putMem(t, cg+"/container/memory.high", 993)
	prog := fmt.Sprintf("#!/bin/sh\nif mkdir '%s/tried' 2>/dev/null; then exec sleep 5; fi\necho %d > '%s/memory.max'\n", bin, a.Cfg.MemMB/2<<20, cg)
	if err := os.WriteFile(bin+"/systemctl", []byte(prog), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	a.mu.Lock()
	a.watchMemoryLocked(b)
	a.mu.Unlock()
	limits(t, cg, 1024, 0)
	pressureMB(t, cg, 1010, 0, 0)
	for end := time.Now().Add(4 * time.Second); time.Now().Before(end); {
		a.mu.Lock()
		ok := b.MemGrows > 0
		a.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no retry after systemd timeout")
}

func TestMemorySharedNotifications(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(10000, 512)
	var boxes []*boxState
	var groups []string
	for i := range 10 {
		b, cg := memoryBox(t, a, fmt.Sprint(i), 256)
		boxes = append(boxes, b)
		groups = append(groups, cg)
	}
	a.mu.Lock()
	for i, b := range boxes {
		rt.cgroup = groups[i]
		a.watchMemoryLocked(b)
	}
	if a.notifications == nil || len(a.notifications.boxes) != len(boxes) {
		a.mu.Unlock()
		t.Fatal("not sharing the reader")
	}
	a.mu.Unlock()
	// A disappearing watch disarms high without taking its neighbours down.
	if err := os.Remove(groups[0] + "/container/memory.events"); err != nil {
		t.Fatal(err)
	}
	pressureMB(t, groups[1], 250, 0, 0)
	putMem(t, groups[1]+"/container/memory.events", 1)
	for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); {
		if readInt(groups[1]+"/container/memory.max") == 320<<20 && string(readKernel(groups[0]+"/container/memory.high")) == "max" {
			break
		}
		time.Sleep(time.Millisecond)
	}
	limits(t, groups[0], 256, 0)
	for _, b := range boxes {
		close(b.cancel)
	}
	for end := time.Now().Add(time.Second); time.Now().Before(end); {
		a.mu.Lock()
		done := a.notifications == nil
		a.mu.Unlock()
		if done {
			limits(t, groups[1], 320, 310)
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("last box left the reader open")
}

type memoryKilledRT struct {
	*fakeRT
	started chan struct{}
	peak    int
}

func (r *memoryKilledRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	close(r.started)
	return r.fakeRT.Exec(ctx, id, e)
}

func (r *memoryKilledRT) Usage(string) Usage {
	u := Usage{CPUSeconds: 1, PeakMB: r.peak}
	select {
	case <-r.started:
		u.OOMKills = 1
	default:
	}
	return u
}

func TestMemoryKillLimit(t *testing.T) {
	for _, when := range []string{"before", "during", "pending", "after", "unseen"} {
		t.Run(when, func(t *testing.T) {
			rt := &memoryKilledRT{fakeRT: newRT(), started: make(chan struct{}), peak: 1024}
			want := 1024
			if when == "after" || when == "unseen" {
				want = 1280
				rt.peak = 1280
			}
			rt.block = make(chan struct{})
			rt.code = 137
			a, h, _ := setup(t, rt.fakeRT)
			a.RT = rt
			h.has(16000, 512)
			_, cg := memoryBox(t, a, "fixture", 1024)
			delete(a.boxes, "fixture")
			r := req("one", 1, 1024)
			r.Files = api.FilesDisk
			box, f := a.Reserve("desk", r)
			if f != nil {
				t.Fatal(f)
			}
			ready(t, a, box.ID)
			if _, f := a.Start(box.ID, api.ExecRequest{Command: "x", RequestID: "r"}); f != nil {
				t.Fatal(f)
			}
			<-rt.started
			pressureMB(t, cg, 1015, 0, 0)
			events := cg + "/container/memory.events"
			kill := func() {
				if err := os.WriteFile(events, []byte("high 3\noom_kill 1\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if when == "before" {
				kill()
			}
			a.mu.Lock()
			b := a.boxes[box.ID]
			a.adjustMemoryLocked(b, cg, func(dir, file string, mb int) error {
				if when == "pending" && file == "memory.max" {
					if err := os.WriteFile(events, []byte("high 2\noom 1\noom_kill 0\n"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				if when == "during" && file == "memory.max" {
					kill()
				}
				return writeMemory(dir, file, mb)
			})
			if when == "after" {
				kill()
				a.adjustMemoryLocked(b, cg, writeMemory)
			}
			a.mu.Unlock()
			close(rt.block)
			idle(t, a, box.ID)
			a.mu.Lock()
			defer a.mu.Unlock()
			d := a.history[len(a.history)-1]
			if d.Result != "oom" || d.ExitCode != 137 || !strings.Contains(d.Reason, fmt.Sprintf("%d MB", want)) {
				t.Errorf("got %s, %d, %s", d.Result, d.ExitCode, d.Reason)
			}
		})
	}
}

// A fault at the old high can finish after the grant. It cannot be
// pressure at the new high when the charge is still far below it.
func TestMemoryLateHigh(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "fast", 1024)
	pressureMB(t, cg, 1000, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
	pressureMB(t, cg, 1030, 0, 0)
	if err := os.WriteFile(cg+"/container/memory.events", []byte("high 2\noom_kill 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
}

func TestMemoryCrossingWithCache(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "fast", 1024)
	pressureMB(t, cg, 987, 0, 8)
	if err := os.WriteFile(cg+"/container/memory.events", []byte("high 2\noom_kill 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
}

// oom is visible before oom_kill. The grant must not race the kernel
// while it selects and reports the victim.
func TestMemoryPendingOOM(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "fast", 1024)
	pressureMB(t, cg, 1024, 0, 0)
	events := cg + "/container/memory.events"
	if err := os.WriteFile(events, []byte("high 2\noom 1\noom_kill 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 0)
	if err := os.WriteFile(events, []byte("high 3\noom 1\noom_kill 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 0)
}
