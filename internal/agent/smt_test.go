package agent

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestSMTReservation(t *testing.T) {
	inUse(t, 4, func(string) float64 { return 0 }, func(y *yard) {
		y.mu.Lock()
		y.physical = [][]int{{1, 2}, {3, 4}}
		y.mu.Unlock()
		r := late("measure", 2)
		r.OwnCores = true
		box := y.box(r)
		_, end := y.run(box, "measure 90s", time.Hour)
		y.settle()
		if got := y.rt.ran["measure"]; !slices.Equal(got, []int{1, 3}) {
			y.Errorf("visible cores %v, want one from each pair", got)
		}
		if m := y.Status().Machine; m.CPUReserved != 4 || m.Free.CPU != 0 {
			y.Errorf("reserved %d, free %d", m.CPUReserved, m.Free.CPU)
		}
		next := late("urgent", 1)
		next.Urgent = true
		_, done := y.run(y.box(next), "urgent 5s", time.Hour)
		time.Sleep(40 * time.Second)
		if !y.rt.start("urgent").IsZero() {
			y.Error("urgent task got the sibling")
		}
		end()
		done()
		if y.rt.start("urgent").IsZero() {
			y.Error("did not release siblings")
		}
	})
}

func TestSMTAdmission(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.physical = [][]int{{0, 4}, {1, 5}, {2, 6}, {3, 7}}
	r := late("oversize", 5)
	r.OwnCores = true
	if f := a.check(&r); f == nil || f.Code != "never-fits" {
		t.Errorf("oversized measurement: %v", f)
	}
	r.CPU = 1
	a.boxes["busy"] = &boxState{hands: hands{cores: []int{4}, leaves: []int{5}}}
	now := c.now()
	h := a.handsFor(&r, false, now, now)
	if !slices.Equal(h.cores, []int{2}) {
		t.Errorf("picked %v next to busy or departing thread", h.cores)
	}
	a.boxes["measure"] = &boxState{hands: h}
	if got := a.pickLocked(5, false, nil, now); got != nil {
		t.Errorf("ordinary task got sibling: %v", got)
	}
	path := filepath.Join(a.Dir, "own-cores-no-smt")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	r.CPU = 5
	if f := a.check(&r); f != nil {
		t.Error(f)
	}
	if l := a.pickLocked(5, false, nil, now); l != nil {
		t.Error("switch released a running reservation")
	}
	delete(a.boxes, "measure")
	delete(a.boxes, "busy")
	if h := a.handsFor(&r, false, now, now); len(h.cores) != 5 {
		t.Errorf("switch: %v", h.cores)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if f := a.check(&r); f == nil {
		t.Error("switch did not turn isolation back on")
	}
	r.OwnCores = false
	r.HoldCores = true
	if f := a.check(&r); f != nil {
		t.Fatal(f)
	}
	r.HoldCores, r.OwnCores = true, true
	a.Cfg.Class = "guest"
	if f := a.check(&r); f != nil {
		t.Error(f)
	}
}

func TestSMTFragmentation(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.physical = [][]int{{0, 4}, {1, 5}, {2, 6}, {3, 7}}
	a.busy = map[int]float64{}
	a.boxes["busy"] = &boxState{hands: hands{cores: []int{0, 1, 2, 3}}}
	r := late("measure", 1)
	r.OwnCores = true
	now := c.now()
	if h := a.handsFor(&r, false, now, now); h.cores != nil {
		t.Errorf("picked %v from four half-full pairs", h.cores)
	}
	x := &boxState{hands: a.handsFor(&r, true, now, now)}
	x.CPU = 1
	l := a.clearLocked(x, nil, now)
	if len(l) == 0 || len(l) > 4 {
		t.Errorf("a single measurement holds %v", l)
	}
	for _, cpu := range l {
		if !slices.Contains(l, cpu^4) {
			t.Errorf("incomplete pair: %v", l)
		}
	}
}

func TestSMTTopology(t *testing.T) {
	key := func(c int) string { return map[int]string{0: "0,4", 4: "0,4", 1: "1,5", 5: "1,5", 2: "2,6"}[c] }
	groups := physicalCores([]int{0, 1, 2, 4, 5}, key)
	if len(groups) != 3 || !slices.Equal(groups[2], []int{2}) || !slices.Equal(groups[0], []int{0, 4}) || !slices.Equal(groups[1], []int{1, 5}) {
		t.Errorf("groups %v", groups)
	}
	if x := physicalCores([]int{0, 1, 2, 3}, key); x != nil {
		t.Errorf("no SMT: %v", x)
	}
}

// A single box spans the first thread of each pair. The other threads
// are empty, so moving one thread is enough and needs no oversubscription.
func TestSMTConsolidates(t *testing.T) {
	inUse(t, 8, func(string) float64 { return .4 }, func(y *yard) {
		y.mu.Lock()
		y.physical = [][]int{{1, 5}, {2, 6}, {3, 7}, {4, 8}}
		y.mu.Unlock()
		_, _ = y.run(y.box(late("spread", 4)), "spread 10m", time.Hour)
		time.Sleep(time.Minute)
		r := late("time", 1)
		r.OwnCores, r.Urgent = true, true
		_, _ = y.run(y.box(r), "time 1m", time.Hour)
		time.Sleep(time.Second)
		if y.rt.start("time").IsZero() {
			y.Error("still waits with four threads free")
		}
	})
}

type pairedHost struct{ *fakeHost }

func (*pairedHost) threadGroup(cpu int) string { return string(rune('a' + cpu%4)) }

func TestSMTHost(t *testing.T) {
	a, err := New(&Config{Name: "t", Class: "primary", CPU: 8, MemMB: 16384, DiskGB: 200, Port: 7733}, newRT(), &pairedHost{&fakeHost{}}, t.TempDir(), t.TempDir(), []int{0, 1, 2, 3, 4, 5, 6, 7})
	if err != nil {
		t.Fatal(err)
	}
	defer a.book.flush(true)
	if len(a.physical) != 4 || !slices.Equal(a.physical[0], []int{0, 4}) {
		t.Errorf("topology %v", a.physical)
	}
}

func TestSMTCapacity(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.physical = [][]int{{0, 4}, {1, 5}, {2, 6}, {3, 7}}
	now := c.now()
	held := &boxState{hands: hands{late: true, keeps: true, whole: true, own: true, cores: []int{0}, siblings: []int{4}}}
	held.Keep = true
	a.boxes["held"] = held
	if got := a.everLocked(); got != 6 || a.canEverLocked(4, true, got) {
		t.Errorf("remaining %d threads, cannot fit four pairs", got)
	}
	if picked, _ := a.pickWholeLocked(1, []int{5, 6, 7}, nil); picked != nil {
		t.Errorf("picked reserved pair %v", picked)
	}
	x := &boxState{hands: hands{late: true, whole: true, own: true}}
	x.CPU = 2
	x.queue = []*execState{{box: x}}
	if n := a.wantsLocked(x, 6, now); n != 4 {
		t.Errorf("promised %d, want four threads", n)
	}
	// A permanent old box only occupies one logical CPU. Its
	// group must not become a target even if the rest are busier.
	held.own, held.whole, held.siblings = false, false, nil
	held.cores = []int{0, 1, 2}
	if l := a.clearWholeLocked(x, nil, now); len(l) != 0 {
		t.Errorf("targeted permanent box: %v", l)
	}
	held.Keep = false
	held.cores = []int{0, 1, 2, 3}
	held.CPU = 4
	r := ownReq("now", 1, false)
	r.CoresNow = true
	if left, _, _, _ := a.roomLocked(&r, now, 1024, 1024); left != 0 {
		t.Errorf("offered %d threads from half-full pairs", left)
	}
}

func TestSMTWithoutSharing(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		y.pairs(pairsOf(2))
		y.run(y.box(late("spread", 2)), "spread 5m", time.Hour)
		time.Sleep(time.Second)
		id := y.box(ownReq("measure", 1, true))
		_, end := y.run(id, "measure 5s", time.Hour)
		time.Sleep(time.Second)
		y.mu.Lock()
		if got := y.boxes[id].aims; len(got) != 2 {
			y.Errorf("reserved %v with sharing off", got)
		}
		y.mu.Unlock()
		if d := end(); d.Result != "ok" {
			y.Errorf("after spread: %+v", d)
		}
	})
}
