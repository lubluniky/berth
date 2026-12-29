package agent

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// inUse is a yard in which boxes use as many cores as use says by their request, spread
// evenly over those they have. Names that begin with "own" share with nobody.
func inUse(t *testing.T, cpu int, use func(name string) float64, f func(y *yard)) {
	inYard(t, cpu, func(y *yard) {
		names := map[string]string{}
		name := func(id string) string { // under the lock of the agent
			if b := y.boxes[id]; b != nil {
				names[id] = b.reqID
			}
			return names[id]
		}
		ask := map[string]float64{}
		y.rt.mu.Lock()
		y.rt.uses = func(id string) (float64, bool) { return ask[id], ask[id] < 0 }
		y.rt.mu.Unlock()
		stop := make(chan struct{})
		defer close(stop)
		go func() { // what the kernel would measure
			for {
				y.mu.Lock()
				for id, b := range y.boxes {
					name(id)
					if b.own {
						y.rt.mu.Lock()
						ask[id] = -1
						y.rt.mu.Unlock()
					}
				}
				load := map[int]float64{}
				for id, b := range y.boxes {
					if b.cur == nil {
						continue
					}
					for _, c := range b.cores {
						load[c] += use(names[id]) / float64(len(b.cores))
					}
				}
				y.mu.Unlock()
				for c := 1; c <= cpu; c++ {
					load[c] = min(1, load[c])
				}
				y.host.mu.Lock()
				y.host.cores = load
				y.host.mu.Unlock()
				select {
				case <-stop:
					return
				case <-time.After(500 * time.Millisecond):
				}
			}
		}()
		time.Sleep(3 * time.Second) // the first heartbeat has looked
		f(y)
	})
}

// come is a client that asks for room until it has it or the test is over.
func (y *yard) come(ctx context.Context, name string, cpu int, command string) {
	for ctx.Err() == nil {
		b, f := y.Reserve("desk", late(name, cpu))
		if f != nil {
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
			continue
		}
		if _, f := y.Wait(ctx, b.ID, 5*time.Second); f == nil {
			_, done := y.run(b.ID, name+" "+command, time.Hour)
			done()
			y.Close(b.ID, "ok", "")
		}
		return
	}
}

func (y *yard) measuredOnly() {
	y.Helper()
	if err := os.WriteFile(filepath.Join(y.Dir, "cores-by-use-off"), nil, 0600); err != nil {
		y.Fatal(err)
	}
}

// Six tasks ask for 4 cores of 8. Forecasts permit extra work
// right away. The switch restores load-based sharing.
func TestIdleCoresAreSharedOut(t *testing.T) {
	for _, c := range []struct {
		off   bool
		uses  float64
		early int
		runs  int // at the same time, after a minute and a half
		notes string
	}{
		{true, 1, 2, 4, "twice the cores at most"},
		{true, 4, 2, 2, "nothing is idle"},
		{true, 2.6, 2, 2, "5.2 of 8 are busy, that leaves 2"},
		{false, 4, 3, 3, "charge every cold request in full"},
	} {
		t.Run(c.notes, func(t *testing.T) {
			inUse(t, 8, func(string) float64 { return c.uses }, func(y *yard) {
				if c.off {
					y.measuredOnly()
				}
				ctx, stop := context.WithCancel(context.Background())
				defer stop()
				for i := range 6 {
					go y.come(ctx, fmt.Sprint("t", i), 4, "300s")
				}
				time.Sleep(15 * time.Second)
				y.mu.Lock()
				early := 0
				for _, b := range y.boxes {
					if b.cur != nil {
						early++
					}
				}
				y.mu.Unlock()
				if early != c.early {
					t.Errorf("%d run after 15 s, before anybody knows what they use", early)
				}
				time.Sleep(75 * time.Second)
				y.mu.Lock()
				defer y.mu.Unlock()
				n := 0
				for _, b := range y.boxes {
					if b.cur != nil {
						n++
						if len(b.cores) != 4 || len(slices.Compact(slices.Sorted(slices.Values(b.cores)))) != 4 {
							t.Errorf("%s has cores %v", b.ID, b.cores)
						}
					}
				}
				if n != c.runs {
					t.Errorf("%d run at once instead of %d: %s", n, c.runs, c.notes)
				}
			})
		})
	}
}

// Who measures time gets cores that nobody else has, and keeps them so.
func TestOwnCoresAreNotShared(t *testing.T) {
	inUse(t, 8, func(string) float64 { return .5 }, func(y *yard) {
		own := late("own", 3)
		own.OwnCores = true
		y.run(y.box(own), "own 200s", time.Hour)
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		for i := range 5 {
			go y.come(ctx, fmt.Sprint("t", i), 3, "100s")
		}
		time.Sleep(80 * time.Second) // y.rt.wrong tells if somebody got onto them
		y.mu.Lock()
		n, held := 0, map[int]int{}
		for _, b := range y.boxes {
			if b.cur != nil {
				n++
			}
			for _, c := range b.cores {
				held[c]++
			}
		}
		y.mu.Unlock()
		if n != 4 { // it, and three on the other five cores
			t.Errorf("%d run at once: %v", n, held)
		}
		// The next one of this kind waits until three cores are empty.
		next := late("own2", 3)
		next.OwnCores = true
		b := y.box(next)
		y.run(b, "own2 10s", time.Hour)
		time.Sleep(400 * time.Second)
		if y.at("own2") < 100 {
			t.Error("it started on cores of others, at", y.at("own2"))
		}
	})
}

// The switch works while tasks run, in both directions.
func TestSharingCanBeSwitchedOff(t *testing.T) {
	inUse(t, 8, func(string) float64 { return .5 }, func(y *yard) {
		free := func() int { return y.Status().Machine.Free.CPU }
		for _, n := range []string{"a", "b"} {
			y.run(y.box(late(n, 4)), n+" 900s", 0)
		}
		time.Sleep(time.Minute)
		if free() == 0 {
			t.Fatal("nothing is shared")
		}
		off := filepath.Join(y.Dir, "share-no-cores")
		if err := os.WriteFile(off, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		if n := free(); n != 0 {
			t.Errorf("switched off, and %d cores are free", n)
		}
		_ = os.Remove(off)
		time.Sleep(3 * time.Second)
		if free() == 0 {
			t.Error("switched on again, and nothing is shared")
		}
	})
}

// Two that were quiet when they were put on the same cores wake up: one moves over.
func TestCrowdedBoxesMoveApart(t *testing.T) {
	loud := false
	inUse(t, 8, func(name string) float64 {
		if name == "c" && !loud {
			return 0
		}
		if name == "a" || name == "c" {
			return 2
		}
		return 0
	}, func(y *yard) {
		ids := map[string]string{}
		for _, n := range []string{"a", "b"} {
			ids[n] = y.box(late(n, 4))
			y.run(ids[n], n+" 900s", 0)
		}
		time.Sleep(40 * time.Second)
		ids["c"] = y.box(late("c", 2))
		y.run(ids["c"], "c 900s", time.Hour)
		time.Sleep(40 * time.Second)
		on := func() map[string][]int {
			y.mu.Lock()
			defer y.mu.Unlock()
			m := map[string][]int{}
			for n, id := range ids {
				m[n] = slices.Clone(y.boxes[id].cores)
			}
			return m
		}
		before := on()
		if slices.ContainsFunc(before["c"], func(n int) bool { return slices.Contains(before["a"], n) }) {
			t.Error("c was put on the busy cores of a:", before)
		}
		y.mu.Lock() // as if it had been
		b := y.boxes[ids["c"]]
		b.cores = slices.Clone(before["a"][:2])
		loud = true
		y.mu.Unlock()
		time.Sleep(3 * time.Minute)
		after := on()
		if slices.ContainsFunc(after["c"], func(n int) bool { return slices.Contains(after["a"], n) }) {
			t.Error("they stay on the same cores:", after)
		}
		y.rt.mu.Lock()
		if !slices.Equal(slices.Sorted(slices.Values(y.rt.on[ids["c"]])), slices.Sorted(slices.Values(after["c"]))) && !slices.Equal(after["c"], before["a"][:2]) {
			t.Error("the kernel knows other cores:", y.rt.on, after)
		}
		y.rt.mu.Unlock()
	})
}

func TestCoreTimes(t *testing.T) {
	m := coreTimes("cpu  9 9 9 9\ncpu0 100 0 50 800 50 0 0 0 0 0\ncpu11 5 0 5 90 0 0 0 0 7 7\nintr 5\n")
	if !maps.Equal(m, map[int][2]float64{0: {850, 150}, 11: {90, 10}}) {
		t.Error(m)
	}
}

// holding puts boxes with running commands onto cores, long enough ago that their load is known.
func holding(t *testing.T, a *Agent, now time.Time, id string, cores ...int) *boxState {
	t.Helper()
	b := &boxState{Box: api.Box{ID: id, State: "running", CPU: len(cores)}, hands: hands{late: true, cores: cores}, cur: &execState{inLine: inLine{entered: now.Add(-time.Hour)}}}
	b.cur.box = b
	a.mu.Lock()
	defer a.mu.Unlock()
	a.boxes[id] = b
	return b
}

func loaded(a *Agent, x float64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.busy = map[int]float64{}
	for _, c := range a.cores {
		a.busy[c] = x
	}
}

// The check of a merge shares busy cores too, but never those of a box that shares none.
func TestUrgentGoesBesideOthers(t *testing.T) {
	inUse(t, 8, func(string) float64 { return 4 }, func(y *yard) {
		y.measuredOnly() // the next command must wait for measured idle cores
		for _, n := range []string{"a", "b"} {
			y.run(y.box(late(n, 4)), n+" 900s", 0)
		}
		time.Sleep(time.Minute)
		plain, urgent := late("plain", 2), late("urgent", 6)
		urgent.Urgent = true
		p := y.box(plain)
		y.run(p, "plain 10s", time.Hour)
		time.Sleep(time.Minute)
		y.run(y.box(urgent), "urgent 60s", time.Hour)
		time.Sleep(10 * time.Second)
		if at := y.at("urgent"); at < 0 || y.at("plain") >= 0 {
			t.Error("urgent, plain:", at, y.at("plain"))
		}
	})
	inUse(t, 8, func(string) float64 { return 4 }, func(y *yard) {
		own, urgent := late("own", 4), late("urgent", 6)
		own.OwnCores, urgent.Urgent = true, true
		y.run(y.box(own), "own 100s", 0)
		time.Sleep(time.Minute)
		y.run(y.box(urgent), "urgent 60s", time.Hour)
		time.Sleep(20 * time.Second)
		if at := y.at("urgent"); at >= 0 {
			t.Error("on the cores of own at", at)
		}
	})
}

// One that wants cores for itself gets them cleared, and holds up only a few more than those:
// with cores that are shared, hardly any is ever empty by itself.
func TestOwnCoresAreCleared(t *testing.T) {
	inUse(t, 12, func(n string) float64 { return map[string]float64{"next": 1, "urgent": 4}[n] + .8 }, func(y *yard) {
		for i := range 12 { // one on each core, for hours
			y.run(y.box(late(fmt.Sprintf("s%d", i), 1)), fmt.Sprintf("s%d 9000s", i), 0)
		}
		time.Sleep(time.Minute)
		own := late("own", 2)
		own.OwnCores = true
		y.run(y.box(own), "own 100s", time.Hour)
		time.Sleep(6 * time.Minute) // longer than the head start of an urgent one
		urgent := late("urgent", 4)
		urgent.Urgent = true
		y.run(y.box(urgent), "urgent 60s", time.Hour)
		time.Sleep(20 * time.Second)
		if at := y.at("urgent"); at < 0 {
			t.Error("one that waits for two cores holds up all twelve")
		}
	})
	inUse(t, 8, func(n string) float64 { return .3 }, func(y *yard) {
		for i := range 8 {
			y.run(y.box(late(fmt.Sprintf("s%d", i), 1)), fmt.Sprintf("s%d 9000s", i), 0)
		}
		time.Sleep(time.Minute)
		own := late("own", 2)
		own.OwnCores = true
		id := y.box(own)
		y.run(id, "own 100s", time.Hour)
		time.Sleep(3 * time.Minute)
		if at := y.at("own"); at < 0 || at > 200 {
			t.Fatal("no core was cleared for it")
		}
		own.RequestID, own.CPU, own.Urgent = "fast", 1, true
		y.run(y.box(own), "fast 100s", time.Hour)
		time.Sleep(20 * time.Second)
		if y.at("fast") < 0 {
			t.Error("an urgent one has to wait before cores are cleared for it")
		}
		y.mu.Lock()
		defer y.mu.Unlock()
		for _, c := range y.boxes[id].cores {
			for _, b := range y.boxes {
				if b.ID != id && slices.Contains(b.cores, c) {
					t.Errorf("%s is on core %d of own", b.ID, c)
				}
			}
		}
	})
}

// The calmest cores may all belong to the one that has to move: then it goes to another.
func TestWideOneMakesRoom(t *testing.T) {
	inUse(t, 5, func(n string) float64 {
		return map[string]float64{"wide": .3, "own": 1}[n] + map[string]float64{"b": .35, "c": .35}[n]
	}, func(y *yard) {
		y.run(y.box(late("wide", 3)), "wide 1700s", 0)
		y.run(y.box(late("b", 1)), "b 1700s", 0)
		y.run(y.box(late("c", 1)), "c 1700s", 0)
		time.Sleep(time.Minute)
		own := late("own", 1)
		own.OwnCores = true
		y.run(y.box(own), "own 1s", 6*time.Minute)
		time.Sleep(4 * time.Minute)
		if at := y.at("own"); at < 0 || at > 200 {
			t.Error("no core was cleared for it:", at)
		}
	})
}

// While cores are cleared for one, the others share the rest: an idle box must not hold the
// last of them.
func TestIdleBoxLetsTheNextIn(t *testing.T) {
	inUse(t, 5, func(n string) float64 {
		if strings.HasPrefix(n, "s") {
			return .1
		}
		return .6
	}, func(y *yard) {
		for i := range 5 {
			y.run(y.box(late(fmt.Sprintf("h%d", i), 1)), fmt.Sprintf("h%d 9000s", i), 0)
		}
		time.Sleep(time.Minute)
		own := late("own", 1)
		own.OwnCores = true
		y.run(y.box(own), "own 1s", time.Hour)
		time.Sleep(3 * time.Minute)
		for _, n := range []string{"s1", "s2"} {
			r := late(n, 1)
			r.Keep = true
			y.run(y.box(r), n+" 5s", 3*time.Minute)
			time.Sleep(time.Minute)
			if y.at(n) < 0 {
				t.Error(n, "waits for a core that an idle box has")
			}
		}
	})
}

// When nobody can leave the first core, another is cleared, of both that share it.
func TestTwoMakeRoom(t *testing.T) {
	for _, wide := range []int{2, 4} { // 4: more than are set aside
		t.Run(fmt.Sprint(wide), func(t *testing.T) { twoMakeRoom(t, wide) })
	}
}

func twoMakeRoom(t *testing.T, wide int) {
	inUse(t, wide+1, func(n string) float64 {
		return map[string]float64{"wide": .2 * float64(wide), "b": .1, "c": .1, "own": 1}[n]
	}, func(y *yard) {
		y.run(y.box(late("wide", wide)), "wide 1700s", 0)
		y.run(y.box(late("b", 1)), "b 1700s", 0)
		time.Sleep(time.Minute)
		y.run(y.box(late("c", 1)), "c 1700s", 0)
		time.Sleep(time.Minute)
		own := late("own", 1)
		own.OwnCores = true
		y.run(y.box(own), "own 1s", 6*time.Minute)
		time.Sleep(5 * time.Minute)
		if at := y.at("own"); at < 0 || at > 300 {
			t.Error("no core was cleared for it:", at)
		}
	})
}

// On servers of any kind: one that waits for cores of its own has them after ten minutes, or
// there is no core that all others could leave.
func TestNoCoreIsMissed(t *testing.T) {
	for seed := range uint64(120) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewPCG(seed, 9))
			cpu, uses := 2+rnd.IntN(5), map[string]float64{"own": 1}
			inUse(t, cpu, func(n string) float64 { return uses[n] }, func(y *yard) {
				for i := range 1 + rnd.IntN(7) {
					n, w := fmt.Sprint("t", i), 1+rnd.IntN(cpu)
					y.mu.Lock()
					uses[n] = rnd.Float64() * .6 * float64(w)
					y.mu.Unlock()
					y.mu.Lock()
					free, _ := y.coresLeftLocked(time.Now())
					y.mu.Unlock()
					if free < w {
						continue
					}
					y.run(y.box(late(n, w)), n+" 9000s", 0)
					time.Sleep(time.Minute)
				}
				need := 1 + rnd.IntN(2)
				own := late("own", min(need, cpu))
				own.OwnCores = true
				id := y.box(own)
				y.run(id, "own 9000s", 20*time.Minute)
				time.Sleep(10 * time.Minute)
				y.mu.Lock()
				defer y.mu.Unlock()
				n, ownc, _ := y.holdersLocked()
				for c, k := range n {
					if k > 2 || ownc[c] && k > 1 {
						t.Error("core", c, "has", k)
					}
				}
				if len(y.boxes[id].cores) > 0 {
					return
				}
				load := y.loadLocked(time.Now(), func(*boxState) bool { return false })
				for _, c := range y.cores {
					var clear []int
					for _, e := range y.cores {
						if n[e] == 0 {
							clear = append(clear, e)
						}
					}
					if slices.Contains(clear, c) {
						continue
					}
					if who, to := y.awayLocked(c, clear, y.cores, n, load, time.Now(), false); who != nil {
						t.Errorf("%d cores, own %d waits, but %d can be cleared to %v; aims %v n %v load %v", cpu, own.CPU, c, to, y.boxes[id].aims, n, load)
					}
				}
			})
		})
	}
}

// Enforce both holder limits in arbitrary order. In either mode a box
// that shares with nobody stays alone and everybody gets a turn.
func TestAnyOrderOnSharedCores(t *testing.T) {
	t.Run("measured", func(t *testing.T) { checkSharedOrder(t, 2) })
	t.Run("forecast", func(t *testing.T) { checkSharedOrder(t, 3) })
}

func checkSharedOrder(t *testing.T, limit int) {
	for seed := range uint64(24) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewPCG(seed, 3))
			uses := map[string]float64{}
			for i := range 60 {
				uses[fmt.Sprint("t", i)] = rnd.Float64() * 4
			}
			inUse(t, 12, func(n string) float64 { return uses[n] }, func(y *yard) {
				if limit == 2 {
					y.measuredOnly()
				}
				y.extraCores, y.extraMem = 900, 100
				var names []string
				look := func() {
					y.mu.Lock()
					defer y.mu.Unlock()
					n, urgent, own := map[int]int{}, map[int]int{}, map[int]string{}
					for id, b := range y.boxes {
						if b.isStopped() {
							continue
						}
						for _, c := range append(slices.Clone(b.cores), b.leaves...) {
							n[c]++
							if b.urgent || b.cur != nil && b.cur.urgent() {
								urgent[c]++
							}
							if b.own {
								own[c] = id
							}
						}
					}
					for c, k := range n {
						if k > 4 || k-urgent[c] > limit || k > 1 && own[c] != "" {
							t.Errorf("core %d has %d boxes, %d urgent, own: %q", c, k, urgent[c], own[c])
						}
					}
				}
				for i := range 60 {
					r := late(fmt.Sprint("t", i), 1+rnd.IntN(6))
					r.OwnCores, r.Urgent = rnd.IntN(3) == 0, rnd.IntN(5) == 0
					b, f := y.Reserve("desk", r)
					if f == nil {
						_, _ = y.Wait(context.Background(), b.ID, time.Second)
						name := r.RequestID
						names = append(names, name)
						_, done := y.run(b.ID, fmt.Sprintf("%s %ds", name, 20+rnd.IntN(300)), 5*time.Hour)
						go func() { done(); y.Close(b.ID, "ok", "") }()
					}
					for range rnd.IntN(12) {
						time.Sleep(2500 * time.Millisecond)
						look()
					}
				}
				for range 1800 {
					time.Sleep(2500 * time.Millisecond)
					look()
				}
				for _, n := range names {
					if y.at(n) < 0 {
						t.Error(n, "never started")
					}
				}
			})
		})
	}
}

func TestNoCoreHasThree(t *testing.T) {
	a, _, c := setup(t, newRT())
	holding(t, a, c.now(), "x", 0, 1, 2)
	holding(t, a, c.now(), "y", 0, 1, 2)
	loaded(a, .1)
	a.mu.Lock()
	defer a.mu.Unlock()
	if free, empty := a.coresLeftLocked(c.now()); free != 5 || empty != 5 {
		t.Error(free, empty)
	}
	if l := a.pickLocked(6, false, nil, c.now()); l != nil {
		t.Error("a third box on", l)
	}
	if l := a.pickLocked(5, false, nil, c.now()); !slices.Equal(l, []int{3, 4, 5, 6, 7}) {
		t.Error(l)
	}
}

// What was measured lags behind: four seconds of full load are not yet a tenth of it.
func TestNewCommandCountsInFull(t *testing.T) {
	a, _, c := setup(t, newRT())
	b := holding(t, a, c.now(), "x", 0, 1, 2, 3, 4, 5, 6, 7)
	b.cur.entered, b.CPUUsed = c.now().Add(-4*time.Second), 8
	loaded(a, .4)
	a.mu.Lock()
	defer a.mu.Unlock()
	if free, _ := a.coresLeftLocked(c.now()); free != 0 {
		t.Error(free, "cores are handed out again")
	}
	b.cur.entered = c.now().Add(-time.Minute)
	if free, _ := a.coresLeftLocked(c.now()); free != 4 { // 7.2 less 3.2
		t.Error(free, "cores of a quiet box")
	}
}

// Cores that two have are promised twice, and must not be missing from what is empty.
func TestSharedCoresDoNotHideEmptyOnes(t *testing.T) {
	a, _, c := setup(t, newRT())
	for _, id := range []string{"x", "y"} {
		holding(t, a, c.now(), id, 0, 1, 2, 3)
	}
	loaded(a, .9)
	r := late("big", 4)
	r.OwnCores, r.CoresNow, r.MemMB = true, true, 9000 // more than half of the memory
	if f := a.Status().Machine.Free; f.CPU != 4 {
		t.Errorf("%+v", f)
	}
	b, f := a.Reserve("desk", r)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
}

func TestOwnCoresNowMeansEmptyOnes(t *testing.T) {
	a, _, c := setup(t, newRT())
	holding(t, a, c.now(), "x", 0, 1, 2, 3, 4, 5, 6, 7)
	loaded(a, 0)
	for _, late := range []bool{true, false} {
		r := req(fmt.Sprint("own", late), 2, 1024)
		r.LateCores, r.OwnCores, r.CoresNow = late, true, true
		if _, f := a.Reserve("desk", r); f == nil || f.Code != "full" {
			t.Error(late, "let in without an empty core:", f)
		}
		r.RequestID, r.OwnCores = r.RequestID+"-", false
		if b, f := a.Reserve("desk", r); f != nil {
			t.Error(late, "idle cores are not shared:", f)
		} else {
			ready(t, a, b.ID)
			a.Close(b.ID, "ok", "")
		}
	}
}

// While a box is moved, and after that has failed, nobody may count on either core.
func TestFailedMoveKeepsBothCores(t *testing.T) {
	loud := false
	inUse(t, 4, func(name string) float64 {
		if name == "own" || !loud {
			return 0
		}
		return 1
	}, func(y *yard) {
		x := y.box(late("x", 1))
		_, d := y.run(x, "x 900s", 0)
		other := y.box(late("y", 1))
		_, d2 := y.run(other, "y 100s", 0)
		time.Sleep(time.Minute)
		y.mu.Lock()
		from := y.boxes[x].cores[0]
		y.boxes[other].cores = []int{from}
		loud = true
		y.mu.Unlock()
		y.rt.mu.Lock()
		y.rt.on[other] = []int{from}
		y.rt.fails = func(_ string, cpus []int) error {
			if len(cpus) == 1 {
				return errors.New("no")
			}
			return nil
		}
		y.rt.mu.Unlock()
		time.Sleep(30 * time.Second)
		y.mu.Lock()
		n, _, _ := y.holdersLocked()
		moved := 0
		for _, id := range []string{x, other} {
			moved += len(y.boxes[id].leaves)
		}
		l := y.pickLocked(3, true, nil, time.Now())
		y.mu.Unlock()
		if moved != 1 || n[from] != 2 || slices.Contains(l, from) {
			t.Errorf("moved %d, on the old core %d, somebody alone gets %v", moved, n[from], l)
		}
		y.rt.mu.Lock()
		y.rt.fails = nil
		y.rt.mu.Unlock()
		d2()
		d()
	})
}

// What can never be free is refused at once, with the files in memory too; anything less may wait.
func TestTheMostMemory(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(15800, 1000)
	ask := func(files string, mem, gb int) string {
		r := req(fmt.Sprint(files, mem), 1, mem)
		r.Files, r.DiskGB = files, gb
		b, f := a.Reserve("desk", r)
		if f != nil {
			return f.Code
		}
		ready(t, a, b.ID)
		a.Close(b.ID, "ok", "")
		return b.Files
	}
	top := 12800 // 15800 less three times the floor
	h.has(15800, 1000)
	for _, c := range []struct {
		files   string
		mem, gb int
		want    string
	}{{"disk", top, 1, "disk"}, {"disk", 13384, 1, "full"}, {"disk", 13385, 1, "never-fits"}, {"memory", 13384, 2, "never-fits"}, {"memory", 11000, 2, "memory"}} {
		if got := ask(c.files, c.mem, c.gb); got != c.want {
			t.Errorf("%+v: %s", c, got)
		}
	}
}

// A command that has waited long is as new as any other once it has its cores.
func TestLongWaitIsNoWarmUp(t *testing.T) {
	inUse(t, 8, func(string) float64 { return 8 }, func(y *yard) {
		y.measuredOnly() // the next command must wait for measured idle cores
		y.run(y.box(late("a", 8)), "a 45s", 0)
		time.Sleep(time.Second)
		y.run(y.box(late("b", 8)), "b 100s", time.Hour)
		y.run(y.box(late("c", 2)), "c 10s", time.Hour)
		time.Sleep(70 * time.Second)
		if y.at("b") < 0 || y.at("c") >= 0 {
			t.Error("b, c:", y.at("b"), y.at("c"))
		}
	})
}

// Cores that an idle box could give back are worth nothing while another box fills them.
func TestIdleBoxOnBusyCoresGivesNothing(t *testing.T) {
	a, _, c := setup(t, newRT())
	holding(t, a, c.now(), "a", 0, 1, 2, 3, 4, 5, 6, 7)
	idle := holding(t, a, c.now(), "b", 0, 1, 2, 3)
	idle.cur, idle.execs = nil, 1
	loaded(a, 1)
	if f := a.Status().Machine.Free; f.CPU != 0 {
		t.Errorf("%+v", f)
	}
	loaded(a, .2)
	if f := a.Status().Machine.Free; f.CPU != 5 { // 7.2 less 1.6
		t.Errorf("%+v", f)
	}
}

// Nor may a core get lost that an idle box did not get off for certain: it gives that back too.
func TestIdleBoxGivesBackWhatItWasLeaving(t *testing.T) {
	a, _, c := setup(t, newRT())
	idle := holding(t, a, c.now(), "b", 0, 1, 2, 3)
	idle.cur, idle.execs, idle.leaves = nil, 1, []int{4}
	loaded(a, .1)
	if f := a.Status().Machine.Free; f.CPU != 8 {
		t.Errorf("%+v", f)
	}
}

// An urgent command takes the cores of an idle box also when all others are busy.
func TestUrgentTakesFromIdleBox(t *testing.T) {
	inUse(t, 8, func(n string) float64 { return map[string]float64{"a": 8}[n] }, func(y *yard) {
		y.run(y.box(late("a", 8)), "a 900s", 0)
		time.Sleep(35 * time.Second)
		b, c := late("b", 4), late("c", 6)
		b.Urgent, c.Urgent, b.Keep = true, true, true
		y.run(y.box(b), "b 5s", time.Hour)
		time.Sleep(10 * time.Second)
		y.run(y.box(c), "c 5s", time.Hour)
		time.Sleep(10 * time.Second)
		if y.at("b") < 0 || y.at("c") < 0 || y.at("c") > 50 {
			t.Error("b, c:", y.at("b"), y.at("c"))
		}
	})
}

// A box that moves to an idle core leaves alone the empty ones that somebody waits for.
func TestMoveKeepsOffWantedCores(t *testing.T) {
	for _, wanted := range []bool{true, false} {
		a, _, c := setup(t, newRT())
		holding(t, a, c.now(), "a", 0, 1, 2, 3, 4, 5)
		x := holding(t, a, c.now(), "b", 0, 1)
		loaded(a, 1)
		a.mu.Lock()
		a.busy[6], a.busy[7] = 0, 0
		if wanted {
			w := late("w", 2)
			w.LateCores, w.OwnCores = false, true
			a.waiters["w"] = &waiter{ask: &w, first: c.now(), last: c.now()}
		}
		a.spreadLocked(c.now())
		if moves := len(x.leaves) > 0 || len(a.boxes["a"].leaves) > 0; moves == wanted {
			t.Errorf("wanted %v, moves %v", wanted, moves)
		}
		a.mu.Unlock()
	}
}

// Two boxes on the same cores end one after the other. What the first gives back is not
// there yet, and the next command of the second must not pass the one that waits for it.
func TestSmallOnesDoNotPassOnSharedCores(t *testing.T) {
	for _, alone := range []bool{false, true} {
		inUse(t, 8, func(n string) float64 { return map[string]float64{"x": 2}[n] }, func(y *yard) {
			x := y.box(late("x", 2))
			y.run(x, "x 2000s", 0)
			boxes := []string{y.box(late("a", 2)), y.box(late("b", 2))}
			for i, b := range boxes {
				y.run(b, fmt.Sprintf("s%d 250s", i), time.Hour)
			}
			time.Sleep(35 * time.Second)
			big := late("big", 6)
			big.OwnCores = alone
			y.mu.Lock() // both on the same two
			y.boxes[boxes[1]].cores = slices.Clone(y.boxes[boxes[0]].cores)
			y.boxes[boxes[1]].CPU, y.boxes[x].CPU = 2, 2
			y.busy = map[int]float64{}
			y.mu.Unlock()
			b := y.box(big)
			y.run(b, "big 10s", time.Hour)
			time.Sleep(time.Second) // or a name decides who came first
			for i, b := range boxes {
				for n := range 3 {
					y.run(b, fmt.Sprintf("s%d.%d 250s", i, n), time.Hour)
				}
			}
			time.Sleep(600 * time.Second)
			if at := y.at("big"); at < 0 || at > 280 {
				t.Errorf("alone %v: big at %d, the small ones at %d %d %d %d", alone, at, y.at("s0.0"), y.at("s1.0"), y.at("s0.1"), y.at("s1.1"))
			}
		})
	}
}

// Empty cores that are put by for a client outside stay empty.
func TestEmptyCoresArePutBy(t *testing.T) {
	inUse(t, 8, func(string) float64 { return .1 }, func(y *yard) {
		y.run(y.box(late("x", 6)), "x 900s", 0)
		time.Sleep(time.Minute)
		small := y.box(late("small", 2))
		r := req("outside", 2, 1024)
		r.DiskGB, r.OwnCores = 1, true
		now := time.Now()
		y.mu.Lock()
		y.waiters["outside"] = &waiter{first: now.Add(-3 * time.Minute), last: now, ask: &r, Waiter: api.Waiter{RequestID: "outside", CPU: 2, MemMB: 1024}}
		y.mu.Unlock()
		y.run(small, "small 100s", time.Hour)
		time.Sleep(time.Second)
		if _, f := y.Reserve("desk", r); f != nil {
			t.Error("its cores are gone:", f)
		}
		if y.at("small") < 0 {
			t.Error("the small one can go beside x")
		}
	})
}

func TestEmptyCoresArePromisedOnce(t *testing.T) {
	a, _, c := setup(t, newRT())
	holding(t, a, c.now(), "x", 0, 1, 2, 3, 4, 5)
	loaded(a, .1)
	for i, want := range []string{"", "full"} {
		r := late(fmt.Sprint("own", i), 2)
		r.OwnCores, r.CoresNow = true, true
		b, f := a.Reserve("desk", r)
		if got := map[bool]string{true: ""}[f == nil]; f != nil && f.Code != want || f == nil && got != want {
			t.Error(i, f)
		}
		if b != nil {
			ready(t, a, b.ID)
		}
	}
}

// Six cores do not come together while a box keeps four of eight for itself.
func TestNobodyWaitsForHeldCores(t *testing.T) {
	a, _, c := setup(t, newRT())
	held := holding(t, a, c.now(), "held", 0, 1, 2, 3)
	held.Keep, held.keeps, held.own = true, true, true
	holding(t, a, c.now(), "x", 4, 5, 6, 7)
	loaded(a, .1)
	if f := a.Status().Machine.Free; f.LateCPU > 4 {
		t.Errorf("%+v", f)
	}
	if _, f := a.Reserve("desk", late("six", 6)); f == nil {
		t.Error("let in, to wait until somebody removes the box")
	}
}

// Who goes when the memory ends is not the last to come, but the one that brought it about.
func TestWhoGoesWhenMemoryEnds(t *testing.T) {
	at, held := time.Unix(0, 0), map[string]int{}
	box := func(id string, mem, disk, holds, age int, urgent bool) *boxState {
		b := &boxState{Box: api.Box{ID: id}, created: at.Add(-time.Duration(age) * time.Minute), hands: hands{urgent: urgent}}
		b.spec.MemMB, b.spec.DiskGB, b.spec.InMemory, held[id] = mem, disk, disk > 0, holds
		return b
	}
	young, big := box("young", 4096, 0, 10, 0, false), box("big", 65536, 0, 60000, 9, false)
	files := box("files", 2048, 40, 11000, 5, false) // 2 GB, and 10 more booked for files
	over, train := box("over", 2048, 0, 9000, 3, false), box("train", 2048, 0, 20000, 2, true)
	first := box("first", 2048, 0, 20000, 2, false)
	first.cur = &execState{box: first, inLine: inLine{front: true}}
	for _, c := range []struct {
		want string
		l    []*boxState
	}{
		{"over", []*boxState{young, big, files, over, train}},
		{"train", []*boxState{young, big, files, train}},
		{"over", []*boxState{first, over}},
		{"big", []*boxState{young, files, big}},
		{"young", []*boxState{box("old", 4096, 0, 10, 5, false), young}},
	} {
		if got := mostOver(c.l, held); got.ID != c.want {
			t.Errorf("%s instead of %s", got.ID, c.want)
		}
	}
}

// The heartbeat goes by what the tasks hold now, not by the usage of the last one, and lets
// everyone be when the memory came back after it had looked.
func TestMemoryEnds(t *testing.T) {
	rt := newRT()
	rt.held = map[string]int{}
	a, h, c := setup(t, rt)
	var ids []string
	for i, id := range []string{"greedy", "modest", "young"} {
		b, f := a.Reserve("desk", req(id, 1, 1024))
		if f != nil {
			t.Fatal(f)
		}
		ready(t, a, b.ID)
		c.add(time.Second)
		ids = append(ids, b.ID)
		rt.mu.Lock()
		rt.held[b.ID] = 900 - i
		rt.mu.Unlock()
	}
	h.mu.Lock()
	h.strain = "memory"
	h.mu.Unlock()
	alive := func(want ...string) {
		t.Helper()
		a.mu.Lock()
		defer a.mu.Unlock()
		for _, id := range want {
			if b := a.boxes[id]; b == nil || b.closing {
				t.Fatalf("%s had to go", id)
			}
		}
	}
	h.has(4000, 1000) // it is back already
	a.Tick()
	time.Sleep(50 * time.Millisecond)
	alive(ids...)
	h.has(500, 1000)
	rt.mu.Lock()
	rt.held[ids[0]] = 9000 // since the last heartbeat
	rt.mu.Unlock()
	a.Tick()
	gone(t, a, ids[0])
	alive(ids[1:]...)
	c.add(10 * time.Second)
	h.has(4000, 1000)
	a.Tick()
	time.Sleep(50 * time.Millisecond)
	alive(ids[1:]...)
}
