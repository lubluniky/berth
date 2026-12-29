package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Use ordinary files for deterministic pressure, time and failure cases.
func memoryBox(t *testing.T, a *Agent, name string, mem int) (*boxState, string) {
	t.Helper()
	root := t.TempDir()
	cg := root + "/scope"
	if err := os.MkdirAll(cg+"/container", 0700); err != nil {
		t.Fatal(err)
	}
	b := &boxState{Box: api.Box{ID: name, MemMB: mem}, spec: BoxSpec{MemMB: mem}, cancel: make(chan struct{})}
	a.boxes[name] = b
	putMem(t, root+"/memory.max", a.Cfg.MemMB)
	putMem(t, cg+"/memory.max", 0)
	dir := cg + "/container"
	putMem(t, dir+"/memory.max", mem)
	putMem(t, dir+"/memory.high", 0)
	putMem(t, dir+"/memory.events", 0)
	pressureMB(t, cg, 0, 0, 0)
	return b, cg
}

func putMem(t *testing.T, path string, mb int) {
	t.Helper()
	s := "max"
	if mb != 0 {
		s = fmt.Sprint(mb << 20)
	}
	if err := os.WriteFile(path, []byte(s), 0600); err != nil {
		t.Fatal(err)
	}
}

func pressureMB(t *testing.T, cg string, anon, shmem, cache int) {
	t.Helper()
	dir := cg + "/container"
	stat := fmt.Sprintf("anon %d\nshmem %d\nfile %d\n", anon<<20, shmem<<20, (shmem+cache)<<20)
	if err := os.WriteFile(dir+"/memory.stat", []byte(stat), 0600); err != nil {
		t.Fatal(err)
	}
	putMem(t, dir+"/memory.current", anon+shmem+cache)
}

func limits(t *testing.T, cg string, want, high int) {
	t.Helper()
	for file, n := range map[string]int{"memory.max": want, "memory.high": high} {
		val, err := os.ReadFile(cg + "/container/" + file)
		s := "max"
		if n > 0 {
			s = fmt.Sprint(n << 20)
		}
		if err != nil || string(val) != s {
			t.Fatalf("%s = %s (%v), want %s", file, val, err, s)
		}
	}
}

func TestMemoryGrowth(t *testing.T) {
	a, h, c := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "a", 1024)
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 993)
	pressureMB(t, cg, 40, 0, 970)
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 993)
	pressureMB(t, cg, 950, 50, 12)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
	_, free, _, _ := a.freeLocked()
	if free != a.Cfg.MemMB-1280 || b.overMB(1280) != 256 {
		t.Fatal("the grant was not booked", free)
	}
	pressureMB(t, cg, 150, 0, 0)
	adjustMemory(a, b, cg)
	c.add(29 * time.Second)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
	pressureMB(t, cg, 800, 0, 0)
	adjustMemory(a, b, cg)
	pressureMB(t, cg, 100, 0, 0)
	adjustMemory(a, b, cg)
	c.add(30 * time.Second)
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 993)
	if b.MemGrows != 1 || b.MemLargestMB != 1280 {
		t.Fatalf("lost growth: %+v", b.Box)
	}
}

func TestMemoryRoom(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(8000, 512)
	b, cg := memoryBox(t, a, "a", 1024)
	other, _ := memoryBox(t, a, "b", a.Cfg.MemMB-1024)
	pressureMB(t, cg, 1000, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 0)
	delete(a.boxes, other.ID)
	h.has(1536, 512)
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 0)
	h.has(8000, 512)
	off := filepath.Join(a.Dir, "memory-fixed")
	if err := os.WriteFile(off, nil, 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 0)
	if err := os.Remove(off); err != nil {
		t.Fatal(err)
	}
	putMem(t, filepath.Dir(cg)+"/memory.max", 1100)
	adjustMemory(a, b, cg)
	limits(t, cg, 1100, 0)
	putMem(t, filepath.Dir(cg)+"/memory.max", 12000)
	a.Cfg.MemMB = 2200
	pressureMB(t, cg, 1090, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1100, 0)
}

func TestMemoryEvent(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "b", 1024)
	rt.cgroup = cg
	a.mu.Lock()
	a.watchMemoryLocked(b)
	a.mu.Unlock()
	defer close(b.cancel)
	limits(t, cg, 1024, 993)
	pressureMB(t, cg, 1000, 0, 0)
	putMem(t, cg+"/container/memory.events", 1)
	for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); {
		a.mu.Lock()
		ok := b.MemGrows == 1
		a.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("no growth on memory.events")
}

func TestMemorySliceShared(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "a", 1024)
	memoryBox(t, a, "b", 1024)
	putMem(t, filepath.Dir(cg)+"/memory.max", 2100)
	pressureMB(t, cg, 1000, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1076, 0)
}

func TestMemoryResume(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "a", 1024)
	rt.cgroup = cg
	b.MemMaxMB, b.MemLargestMB, b.MemGrows = 1280, 1280, 1
	// A stale limit after a reset must agree with the booking on resume.
	a.resume()
	defer close(b.cancel)
	limits(t, cg, 1280, 1241)
}

func TestMemoryFiles(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "a", 1024)
	b.spec.InMemory, b.spec.DiskGB = true, 1
	putMem(t, cg+"/container/memory.max", 2176)
	pressureMB(t, cg, 1150, 995, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 2720, 2638)
	m, f := b.bookedMB()
	if m != 2720 || f != bookedMB(1) || b.spec.DiskGB != 1 {
		t.Fatalf("booking %d, files %d, disk %d", m, f, b.spec.DiskGB)
	}
}

func TestMemoryParentOnlyWithRoom(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "a", 1024)
	putMem(t, cg+"/memory.max", 1024)
	other, _ := memoryBox(t, a, "b", a.Cfg.MemMB-1024)
	if adjustMemory(a, b, cg) {
		t.Fatal("the parent must not move on a full server")
	}
	limits(t, cg, 1024, 0)
	delete(a.boxes, other.ID)
	if adjustMemory(a, b, cg) {
		t.Fatal("tiny task prepared its parent")
	}
	limits(t, cg, 1024, 993)
	pressureMB(t, cg, 40, 0, 960)
	if adjustMemory(a, b, cg) {
		t.Fatal("reclaimable cache prepared its parent")
	}
	pressureMB(t, cg, 450, 62, 0)
	if !adjustMemory(a, b, cg) {
		t.Fatal("at half the limit the scope stays closed")
	}
	limits(t, cg, 1024, 0)
	putMem(t, cg+"/memory.max", a.Cfg.MemMB/2)
	if adjustMemory(a, b, cg) {
		t.Fatal("scope already prepared")
	}
	limits(t, cg, 1024, 993)
}

func adjustMemory(a *Agent, b *boxState, cg string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	wait, _ := a.adjustMemoryLocked(b, cg, writeMemory)
	return wait == 0
}

func TestMemoryEviction(t *testing.T) {
	a, _, _ := setup(t, newRT())
	b, _ := memoryBox(t, a, "grew", 1024)
	b.MemMaxMB = 1280
	big, _ := memoryBox(t, a, "within", 2048)
	held := map[string]int{b.ID: 1200, big.ID: 2000}
	if got := mostOver([]*boxState{big, b}, held); got != b {
		t.Fatalf("evicting %s instead of %s", got.ID, b.ID)
	}
}

func TestMemoryReclaim(t *testing.T) {
	for _, file := range []string{"memory.high", "memory.max"} {
		t.Run(file, func(t *testing.T) {
			a, h, c := setup(t, newRT())
			h.has(30000, 0)
			b, cg := memoryBox(t, a, "a", 1024)
			b.MemMaxMB = 1280
			putMem(t, cg+"/container/memory.max", 1280)
			pressureMB(t, cg, 100, 0, 1150)
			if file == "memory.max" {
				b.memoryLow = a.Now()
				c.add(30 * time.Second)
			}
			start, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			go func() {
				a.mu.Lock()
				defer close(done)
				defer a.mu.Unlock()
				a.adjustMemoryLocked(b, cg, func(dir, name string, mb int) error {
					if name == file {
						close(start)
						<-release
					}
					return writeMemory(dir, name, mb)
				})
			}()
			select {
			case <-start:
			case <-done:
				t.Fatal("no write")
			}
			defer func() {
				close(release)
				<-done
				if file == "memory.max" {
					limits(t, cg, 1024, 993)
					if booked, _ := b.bookedMB(); booked != 1024 {
						t.Errorf("still booked %d after shrink", booked)
					}
				} else {
					limits(t, cg, 1280, 1241)
				}
			}()
			reply := make(chan error, 1)
			go func() {
				free := a.Status().Machine.Free
				if free == nil || free.MemMB != a.Cfg.MemMB-1280 {
					reply <- fmt.Errorf("old grant not held: %+v", free)
					return
				}
				r := req("small", 1, 512)
				r.Files = api.FilesDisk
				box, f := a.Reserve("desk", r)
				if f != nil {
					reply <- fmt.Errorf("admission: %v", f)
					return
				}
				a.mu.Lock()
				ready := a.boxes[box.ID].ready
				a.mu.Unlock()
				<-ready
				reply <- nil
			}()
			select {
			case err := <-reply:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("status or admission stuck behind reclaim")
			}
			defer a.gate.open()
			if a.gate.close(0, 20*time.Millisecond) {
				t.Fatal("handover during reclaim")
			}
		})
	}
}

func TestMemoryWatchLifetime(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "a", 1024)
	rt.cgroup = cg
	a.Cfg.Class = "guest"
	a.mu.Lock()
	a.watchMemoryLocked(b)
	handoff, err := a.held(b, nil)
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(handoff)
	if bytes.Contains(data, []byte("memory_low")) {
		t.Error("guest cannot roll back")
	}
	limits(t, cg, 1024, 0)
	a.Cfg.Class = "primary"
	if err := os.Remove(cg + "/container/memory.events"); err != nil {
		t.Fatal(err)
	}
	putMem(t, cg+"/container/memory.high", 993)
	a.mu.Lock()
	a.watchMemoryLocked(b)
	a.mu.Unlock()
	limits(t, cg, 1024, 0)
}

func TestMemoryOnCreate(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(10000, 512)
	_, cg := memoryBox(t, a, "fake", 1024)
	delete(a.boxes, "fake")
	rt.cgroup = cg
	r := req("create", 1, 1024)
	r.Files = api.FilesDisk
	box, f := a.Reserve("desk", r)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, box.ID)
	limits(t, cg, 1024, 993)
	a.mu.Lock()
	b := a.boxes[box.ID]
	close(b.cancel)
	a.mu.Unlock()
	pressureMB(t, cg, 1010, 0, 0)
	putMem(t, cg+"/container/memory.events", 1)
	time.Sleep(100 * time.Millisecond)
	limits(t, cg, 1024, 993)
}

func TestMemoryStopsThrottling(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "x", 1024)
	dir := cg + "/container"
	for _, cause := range []string{"room", "fixed", "cache", "oom_kill"} {
		t.Run(cause, func(t *testing.T) {
			putMem(t, dir+"/memory.high", 993)
			switch cause {
			case "room":
				h.has(1024, 512)
				defer h.has(10000, 512)
			case "fixed":
				flag := a.Dir + "/memory-fixed"
				putMem(t, flag, 0)
				defer os.Remove(flag)
			case "cache":
				pressureMB(t, cg, 10, 0, 990)
				if err := os.WriteFile(dir+"/memory.events", []byte("high 7\noom_kill 0\n"), 0600); err != nil {
					t.Fatal(err)
				}
			case "oom_kill":
				pressureMB(t, cg, 1010, 0, 0)
				if err := os.WriteFile(dir+"/memory.events", []byte("high 8\noom_kill 1\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			adjustMemory(a, b, cg)
			limits(t, cg, 1024, 0)
		})
	}
}

func TestMemoryFileRoom(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "x", 1024)
	b.spec.InMemory, b.spec.DiskGB = true, 1
	putMem(t, cg+"/container/memory.max", 2176)
	pressureMB(t, cg, 1150, 995, 0)
	memoryBox(t, a, "other", a.Cfg.MemMB-2200)
	adjustMemory(a, b, cg)
	limits(t, cg, 2200, 0)
}

func TestMemorySliceCeiling(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(10000, 512)
	b, cg := memoryBox(t, a, "x", 1024)
	putMem(t, filepath.Dir(cg)+"/memory.max", 1100)
	// The host can report more than a smaller slice allows.
	if got := a.roomForGrowthLocked(b, cg); got != 76 {
		t.Fatal(got)
	}
	putMem(t, filepath.Dir(cg)+"/memory.max", 900)
	if got := a.roomForGrowthLocked(b, cg); got != 0 {
		t.Fatal(got)
	}
}
