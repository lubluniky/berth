package agent

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func TestMemoryStepsFirstHeartbeat(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(16000, 1000)
	b, f := a.Reserve("desk", req("one", 1, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	h.has(500, 1000)
	h.strain = "memory"
	a.Tick()
	a.mu.Lock()
	evicted := !a.evicted.IsZero()
	a.mu.Unlock()
	if !evicted {
		t.Fatal("no eviction on the first heartbeat below the floor")
	}
	gone(t, a, b.ID)
}

// Podman can lose the exit status to a concurrent container removal.
type removedRT struct {
	*fakeRT
	started, killed chan struct{}
}

func (r *removedRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	e.Begun()
	close(r.started)
	select {
	case <-r.killed:
		return 255, nil
	case <-ctx.Done():
		return -1, ctx.Err()
	}
}

func (r *removedRT) KillNow(string) error {
	close(r.killed)
	return nil
}

func TestMemoryStepsRemoved(t *testing.T) {
	rt := &removedRT{newRT(), make(chan struct{}), make(chan struct{})}
	a, _, _ := setup(t, rt.fakeRT)
	a.RT = rt
	b, f := a.Reserve("desk", req("run", 1, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	id, f := a.Start(b.ID, api.ExecRequest{Command: "run"})
	if f != nil {
		t.Fatal(f)
	}
	<-rt.started
	reason := api.MemoryStop + ". Requested 1024 MB"
	if f := a.Close(b.ID, "evicted", reason); f != nil {
		t.Fatal(f)
	}
	d, err := a.remembered(id)
	if err != nil || d == nil || d.Result != "evicted" || d.ExitCode != 125 || d.Reason != reason {
		t.Fatalf("lost eviction receipt: %+v, %v", d, err)
	}
}

func TestMemoryStepsDirtyCache(t *testing.T) {
	for _, field := range []string{"file_dirty", "file_writeback"} {
		t.Run(field, func(t *testing.T) {
			a, h, _ := setup(t, newRT())
			h.has(4600, 1000)
			b, cg := memoryBox(t, a, "writer", 1024)
			b.MemMaxMB = 2000
			putMem(t, cg+"/container/memory.max", 2000)
			a.steps.Recall.Active = true
			for _, mb := range []int{400, 0} {
				pressureMB(t, cg, 860, 0, 800)
				stat := fmt.Sprintf("anon %d\nfile %d\nshmem 0\n%s %d\n", 860<<20, 800<<20, field, mb<<20)
				if err := os.WriteFile(cg+"/container/memory.stat", []byte(stat), 0600); err != nil {
					t.Fatal(err)
				}
				a.steps.ReturnID = b.ID
				adjustMemory(a, b, cg)
				want := 1024
				if mb > 0 {
					want = 2000
				}
				limits(t, cg, want, 0)
				if booked, _ := b.bookedMB(); booked != want {
					t.Errorf("booked %d, want %d", booked, want)
				}
			}
		})
	}
}

func TestMemoryStepsEmptyBoxes(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(17000, 800)
	held := map[string]int{}
	var big string
	for i := range 5 {
		r := req(fmt.Sprint(i), 1, 1024)
		r.Files, r.Keep = api.FilesDisk, true
		if i == 4 {
			r.MemMB, r.Urgent = 5120, true
		}
		b, f := a.Reserve("desk", r)
		if f != nil {
			t.Fatal(f)
		}
		ready(t, a, b.ID)
		held[b.ID] = 4
		if r.Urgent {
			big, held[b.ID] = b.ID, 4600
		}
	}
	rt.mu.Lock()
	rt.held = held
	rt.mu.Unlock()
	h.has(600, 800)
	h.strain = "memory"
	a.Tick()
	a.Tick()
	gone(t, a, big)
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.boxes) != 4 {
		t.Fatalf("left %d boxes, want 4", len(a.boxes))
	}
}

func TestMemoryStepsWake(t *testing.T) {
	a, _, c := setup(t, newRT())
	b, _ := memoryBox(t, a, "slow", 1024)
	b.memoryWake = make(chan struct{}, 1)
	for _, free := range []int{4800, 3900, 2900, 900} {
		for range 2 {
			a.sampleStepsLocked(c.now(), free, 1000, 20000, true)
		}
		select {
		case <-b.memoryWake:
		default:
			t.Errorf("no wake at %d MB free", free)
		}
	}
}

func TestMemoryStepsReserve(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(4100, 1000)
	b, cg := memoryBox(t, a, "first", 1024)
	a.steps.Recall.Active = true
	pressureMB(t, cg, 1005, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1124, 0)
}

func TestMemoryStepsReceiptID(t *testing.T) {
	owns := memoryReceipt("box")
	for _, id := range []string{"box", "box.2", "boxer.2", "boxer"} {
		if owns(api.Done{ID: id, Reason: api.MemoryStop}) != (id == "box" || id == "box.2") {
			t.Errorf("wrong receipt match for %q", id)
		}
	}
}

// Who goes when the memory is out, pair by pair.
func TestMemoryStepsVictimPairs(t *testing.T) {
	now := time.Now()
	box := func(id string, mem, disk, grown int, files, urgent bool) *boxState {
		b := &boxState{}
		b.ID, b.created, b.urgent = id, now, urgent
		b.spec.MemMB, b.spec.DiskGB, b.spec.InMemory = mem, disk, files
		b.DiskGB, b.MemMaxMB = disk, grown
		return b
	}
	for _, tc := range []struct {
		name       string
		goes, stay *boxState
		held       [2]int
	}{
		{"only one covers the shortfall", box("g", 5120, 1, 0, false, true), box("s", 1024, 1, 0, false, false), [2]int{4600, 199}},
		{"either covers the shortfall", box("g", 1024, 1, 0, false, false), box("s", 5120, 1, 0, false, true), [2]int{200, 4600}},
		{"neither covers the shortfall", box("g", 1024, 1, 0, false, true), box("s", 1024, 1, 0, false, false), [2]int{190, 4}},
		{"an urgent borrower before an honest one", box("g", 1024, 1, 4096, false, true), box("s", 4096, 1, 0, false, false), [2]int{1500, 4000}},
		{"the larger excess, not the larger box", box("g", 1024, 1, 4096, false, false), box("s", 4096, 1, 5120, false, false), [2]int{2500, 4500}},
		{"files in memory are part of the order", box("g", 1024, 1, 1280, false, false), box("s", 1024, 5, 0, true, false), [2]int{1100, 5000}},
		{"the urgent one last among borrowers", box("g", 1024, 1, 1280, false, false), box("s", 1024, 1, 4096, false, true), [2]int{1100, 3000}},
	} {
		held := map[string]int{"g": tc.held[0], "s": tc.held[1]}
		for _, live := range [][]*boxState{{tc.goes, tc.stay}, {tc.stay, tc.goes}} {
			if b := memoryVictim(live, held, 200); b != tc.goes {
				t.Errorf("%s: %s went", tc.name, b.ID)
			}
		}
	}
}

// A small server: 15% of its memory is less than three times the minimum.
func TestMemoryStepsSmallServer(t *testing.T) {
	a := &Agent{}
	for range 2 {
		a.sampleStepsLocked(time.Now(), 1400, 512, 8192, true)
	}
	if !a.steps.Stop.Active {
		t.Fatal("1400 MB free with a floor of 512 MB: admission is open")
	}
}
