package agent

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func TestMemorySteps(t *testing.T) {
	a, h, c := setup(t, newRT())
	check := func(free, seconds, want int) {
		t.Helper()
		c.add(time.Duration(seconds) * time.Second)
		h.has(free, 1000)
		a.Tick()
		data, _ := json.Marshal(a.Status().Machine)
		var m struct {
			Step int `json:"memory_step"`
		}
		if err := json.Unmarshal(data, &m); err != nil || m.Step != want {
			t.Fatalf("free %d, step %d, want %d", free, m.Step, want)
		}
	}
	check(4999, 2, 0)
	check(5000, 2, 0)
	check(4800, 2, 0)
	check(4000, 2, 25)
	check(3999, 2, 25)
	check(3000, 2, 20)
	check(2999, 2, 20)
	check(1000, 2, 15)
	check(999, 2, 5)
	check(998, 2, 5)
	check(5100, 2, 5)
	check(3900, 59, 5)
	check(4100, 1, 20)
	check(4100, 59, 20)
	check(5100, 1, 25)
	check(5100, 60, 0)
	check(3500, 2, 0)
	check(3500, 2, 20)
	if err := os.WriteFile(a.Dir+"/memory-steps-off", nil, 0600); err != nil {
		t.Fatal(err)
	}
	check(3500, 2, 0)
	if err := os.Remove(a.Dir + "/memory-steps-off"); err != nil {
		t.Fatal(err)
	}
	check(3500, 2, 0)
	a.Cfg.Class = "guest"
	check(3500, 2, 0)
	check(3500, 2, 0)
}

func TestMemoryStepsFiles(t *testing.T) {
	a, h, c := setup(t, newRT())
	h.has(3900, 1000)
	a.Tick()
	a.Tick()
	for _, mode := range []string{api.FilesAuto, api.FilesMemory} {
		r := req(mode, 1, 256)
		r.Files = mode
		r.DiskGB = 1
		ok, ram := Takes(a.Status().Machine.Free, &r)
		b, f := a.Reserve("desk", r)
		if f != nil || !ok || ram != (mode == api.FilesMemory) || ram != (b.Files == api.FilesMemory) {
			t.Fatalf("%s: %v, %v, %+v, %v", mode, ok, ram, b, f)
		}
		ready(t, a, b.ID)
		a.Close(b.ID, "stopped", "")
	}
	h.has(2700, 1000)
	a.Tick()
	a.Tick()
	h.has(6000, 1000)
	c.add(time.Second)
	a.Tick()
	if a.Status().Machine.Free.MemMB != 0 {
		t.Fatal("admission resumed too early")
	}
	if b, f := a.Reserve("desk", req("test", 1, 256)); f == nil {
		t.Fatalf("admitted %s too soon", b.ID)
	}
}

func TestMemoryStepsVictim(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(17000, 1000)
	var ids []string
	for _, name := range []string{"normal", "train", "honest"} {
		r := req(name, 1, 1024)
		r.Keep = true
		r.Files = api.FilesDisk
		r.Urgent = name == "train"
		b, f := a.Reserve("desk", r)
		if f != nil {
			t.Fatal(f)
		}
		ready(t, a, b.ID)
		ids = append(ids, b.ID)
	}
	a.mu.Lock()
	a.boxes[ids[0]].MemMaxMB = 2048
	a.boxes[ids[1]].MemMaxMB = 4096
	a.mu.Unlock()
	rt.mu.Lock()
	rt.held = map[string]int{ids[0]: 1560, ids[1]: 3800, ids[2]: 999}
	rt.mu.Unlock()
	h.has(750, 1000)
	h.strain = "memory"
	a.Tick()
	gone(t, a, ids[0])
	_, f := a.Start(ids[0], api.ExecRequest{Command: "again"})
	if f == nil || !strings.Contains(f.Msg, "--mem 2") {
		t.Fatalf("missing notice: %v", f)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.boxes) != 2 || len(a.history) != 1 {
		t.Fatal(a.history)
	}
	d := a.history[0]
	if d.Result != "evicted" || d.ExitCode != 125 {
		t.Fatal(d)
	}
	for _, s := range []string{"1024 MB", "1560 MB", "750 MB", "--mem 2"} {
		if !strings.Contains(d.Reason, s) {
			t.Fatal(d.Reason)
		}
	}
}

func TestMemoryStepsGrowth(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(4600, 1000)
	a.Tick()
	a.Tick()
	b, cg := memoryBox(t, a, "young", 1024)
	pressureMB(t, cg, 996, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 0)
	pressureMB(t, cg, 1245, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 0)
}

func TestMemoryStepsIdleReceipt(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(16000, 1000)
	r := req("up", 1, 1024)
	r.Keep = true
	b, f := a.Reserve("desk", r)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	_, f = a.Start(b.ID, api.ExecRequest{Command: "true"})
	if f != nil {
		t.Fatal(f)
	}
	idle(t, a, b.ID)
	rt := a.RT.(*fakeRT)
	rt.mu.Lock()
	rt.held = map[string]int{b.ID: 3000}
	rt.mu.Unlock()
	h.has(450, 1000)
	h.strain = "memory"
	a.Tick()
	a.Tick()
	gone(t, a, b.ID)
	_, f = a.Wait(context.Background(), b.ID, 0)
	if f == nil || !strings.Contains(f.Msg, "3000 MB") {
		t.Fatal(f)
	}
	// A later command must also get the receipt after history rotates.
	a.book.flush(false)
	a.mu.Lock()
	a.history = nil
	a.mu.Unlock()
	_, f = a.Start(b.ID, api.ExecRequest{Command: "again"})
	if f == nil || !strings.Contains(f.Msg, "3000 MB") {
		t.Fatal(f)
	}
}

func TestMemoryStepsRecall(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(4600, 1000)
	small, sm := memoryBox(t, a, "small", 1024)
	large, lg := memoryBox(t, a, "large", 1024)
	for b, cg := range map[*boxState]string{small: sm, large: lg} {
		b.MemMaxMB = 1280
		if b == large {
			b.MemMaxMB = 2048
		}
		b.memoryWake = make(chan struct{}, 1)
		putMem(t, cg+"/container/memory.max", b.MemMaxMB)
	}
	a.steps.Recall.Active = true
	rt.held = map[string]int{"small": 500, "large": 600}
	choose := func(want string) {
		t.Helper()
		a.recallLocked([]*boxState{small, large})
		if id := a.steps.ReturnID; id != want {
			t.Fatalf("returning %q, want %q", id, want)
		}
	}
	choose("large")
	// Working set grew after selection. Do not write max below it.
	pressureMB(t, lg, 1100, 0, 0)
	adjustMemory(a, large, lg)
	limits(t, lg, 2048, 0)
	rt.held["large"] = 1100
	choose("small")
	adjustMemory(a, small, sm)
	limits(t, sm, 1024, 0)
	choose("")
	rt.held["large"] = 600
	pressureMB(t, lg, 600, 0, 0)
	choose("large")
	adjustMemory(a, large, lg)
	limits(t, lg, 1024, 0)
	a.steps.Disk.Active = true
	pressureMB(t, lg, 1005, 0, 0)
	adjustMemory(a, large, lg)
	limits(t, lg, 1024, 0)
}

func TestMemoryStepsOneDip(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(1500, 1000) // Strain saw a dip, but the next reading is already above the floor.
	h.strain = "memory"
	a.Tick()
	h.has(10000, 1000)
	h.strain = ""
	a.Tick()
	if m := a.Status().Machine; m.State != "online" || m.MemoryStep != 0 || m.Free.MemMB == 0 {
		t.Fatalf("single low sample blocked admission: %s, step %d", m.State, m.MemoryStep)
	}
}

func TestMemoryStepsHighFault(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(4600, 1000)
	a.Tick()
	a.Tick()
	b, cg := memoryBox(t, a, "fault", 1024)
	pressureMB(t, cg, 980, 0, 16)
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 993)
	if err := os.WriteFile(cg+"/container/memory.events", []byte("high 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 0)
}
