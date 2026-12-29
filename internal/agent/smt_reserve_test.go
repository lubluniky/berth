package agent

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

// The second measurement used to delay a merge check by 27 minutes.
func TestSMTTwoTakeAll(t *testing.T) {
	for _, sw := range []string{"smt", "off"} {
		t.Run(sw, func(t *testing.T) {
			inUse(t, 30, func(string) float64 { return 1 }, func(y *yard) {
				y.pairs(pairsOf(15))
				if sw == "off" {
					disableSMT(y)
				}
				_, first := y.run(y.box(ownReq("m1", 8, false)), "m1 28m", time.Hour)
				time.Sleep(time.Second)
				y.run(y.box(ownReq("m2", 7, false)), "m2 28m", time.Hour)
				time.Sleep(time.Minute)
				if y.rt.start("m2").IsZero() != (sw == "smt") {
					y.Error("unexpected second measurement state")
				}
				for _, urgent := range []bool{true, false} {
					name := fmt.Sprint("check-", urgent)
					r := late(name, 4)
					r.Urgent = urgent
					from := time.Now()
					for y.rt.start(name).IsZero() && time.Since(from) < 40*time.Minute {
						r.WaitedMS = time.Since(from).Milliseconds()
						b, f := y.Reserve("desk", r)
						if f != nil {
							time.Sleep(2 * time.Second)
							continue
						}
						y.Wait(context.Background(), b.ID, 5*time.Second)
						_, d := y.run(b.ID, name+" 5s", time.Hour)
						d()
						y.Close(b.ID, "ok", "")
					}
					if start := y.rt.start(name); start.IsZero() || start.Sub(from) > 3*time.Second {
						y.Errorf("%s waited %v", name, start.Sub(from))
					}
					t.Logf("ALL %s: %s started %s after it came", sw, name, y.rt.start(name).Sub(from).Round(time.Millisecond))
				}
				first()
				time.Sleep(time.Second)
				if y.rt.start("m2").IsZero() {
					y.Error("second measurement never resumed")
				}
			})
		})
	}
}

func TestSMTOddFirst(t *testing.T) {
	all := []int{0}
	for i := 1; i < 8; i++ {
		all = append(all, i, i+8)
	}
	g := physicalCores(all, func(n int) string { return fmt.Sprint(n % 8) })
	if len(g) != 8 || len(g[7]) != 1 || g[7][0] != 0 {
		t.Errorf("%v", g)
	}
}

func TestSMTQuarter(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.physical = pairsOf(15)
	a.Cfg.CPU = 30
	a.cores = nil
	for _, g := range a.physical {
		a.cores = append(a.cores, g...)
	}
	now := c.now()
	req := ownReq("full", 15, false)
	if h := a.handsFor(&req, false, now, now); len(h.cores) != 15 {
		t.Fatal("the first measurement cannot take all 15 pairs")
	}
	held := &boxState{hands: hands{late: true, whole: true, own: true, keeps: true, cores: []int{1, 2, 3, 4, 5, 6, 7, 8}, siblings: []int{16, 17, 18, 19, 20, 21, 22, 23}}}
	held.CPU, held.Keep = 8, true
	a.boxes["held"] = held
	req.CPU = 3
	if h := a.handsFor(&req, false, now, now); len(h.cores) != 3 {
		t.Error("8+3 leaves four pairs and must fit")
	}
	req.CPU = 4
	if h := a.handsFor(&req, false, now, now); len(h.cores) > 0 {
		t.Error("old client took the fourth pair")
	}
	req.CoresNow = true
	if n, _, _, _ := a.roomLocked(&req, now, 1024, 1024); n != 0 {
		t.Errorf("immediate request got %d", n)
	}
	old := now.Add(-3 * time.Minute)
	w := &waiter{ask: &req, first: old, last: now}
	w.CPU = 4
	a.waiters["outside"] = w
	waiting := &boxState{hands: hands{late: true, whole: true, own: true, asked: old}}
	waiting.CPU = 4
	waiting.queue = []*execState{{box: waiting, queued: old, until: now.Add(time.Hour), expires: now.Add(time.Hour)}}
	a.boxes["inside"] = waiting
	if bars := a.barsLocked(now); bars.id != "" || !bars.inside.IsZero() {
		t.Errorf("waiting measurement blocks others: %+v", bars)
	}
	if n := a.promisedLocked(now); n != 16 {
		t.Errorf("promised %d, want only 16 held threads", n)
	}
	if a.emptyWantedLocked(now) {
		t.Error("waiting measurement prevents spreading")
	}
}

func TestSMTQuarterReturnsIdle(t *testing.T) {
	inUse(t, 8, func(string) float64 { return 1 }, func(y *yard) {
		y.pairs(pairsOf(4))
		r := ownReq("idle", 2, false)
		r.Keep, r.HoldS = true, 36000
		idle := y.box(r)
		_, done := y.run(idle, "first 2s", time.Hour)
		done()
		_, end := y.run(y.box(ownReq("next", 3, true)), "next 15s", time.Hour)
		time.Sleep(time.Second)
		if y.rt.start("next").IsZero() {
			y.Error("idle pairs blocked the next measurement")
		}
		y.run(idle, "again 1s", time.Hour)
		time.Sleep(time.Second)
		if !y.rt.start("again").IsZero() {
			y.Error("reused idle cores despite the reserve")
		}
		end()
		time.Sleep(time.Second)
		if y.rt.start("again").IsZero() {
			y.Error("did not resume after release")
		}
	})
}

func TestSMTKeepTargets(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.physical = [][]int{{0, 4}, {1, 5}, {2, 6}}
	x := new(boxState)
	x.CPU = 1
	x.aims = []int{2, 6}
	if got := a.clearWholeLocked(x, nil, c.now()); !slices.Equal(got, []int{2, 6}) {
		t.Errorf("changed an equally good target: %v", got)
	}
	if got := a.clearWholeLocked(x, []int{6}, c.now()); !slices.Equal(got, []int{0, 4}) {
		t.Errorf("targeted another reservation: %v", got)
	}
	a.boxes["other"] = &boxState{hands: hands{late: true, own: true, whole: true, cores: []int{0}, siblings: []int{4}}}
	if got := a.clearWholeLocked(x, []int{1, 2}, c.now()); len(got) != 0 {
		t.Errorf("targeted another measurement: %v", got)
	}
}

func TestSMTTrialMove(t *testing.T) {
	// Pair 0 has one movable task and one immovable task. A trial move
	// from 0 to 2 must not consume the capacity needed to clear pair 1.
	a, _, c := setup(t, newRT())
	a.mu.Lock()
	defer a.mu.Unlock()
	a.physical = [][]int{{0, 4}, {1, 5}, {2, 6}, {3, 7}}
	a.busy = map[int]float64{0: .5, 4: 1, 1: .5, 5: .5, 2: .1, 3: .2, 6: 1, 7: 1}
	now := c.now()
	add := func(id string, cpus ...int) *boxState {
		b := &boxState{hands: hands{late: true, cores: cpus}}
		b.ID, b.CPU = id, len(cpus)
		b.cur = &execState{box: b, entered: now.Add(-time.Minute)}
		a.boxes[id] = b
		return b
	}
	stay := add("stay", 4, 2, 3, 6, 7)
	stay.late = false
	first := add("first", 0)
	both := add("both", 1, 5)
	x := new(boxState)
	x.CPU = 1
	if got := a.clearWholeLocked(x, nil, now); !slices.Equal(got, []int{1, 5}) {
		t.Errorf("could not clear the second pair: %v", got)
	}
	if first.moving || !slices.Equal(first.cores, []int{0}) {
		t.Error("a trial move escaped")
	}
	// The confirmation goroutine needs the agent lock. Only the first
	// move of this two-thread box may be outstanding while we hold it.
	if !both.moving || !slices.Equal(both.leaves, []int{1}) {
		t.Errorf("outstanding moves: %v", both.leaves)
	}
}
