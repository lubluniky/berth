package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func (y *yard) pairs(g [][]int) { y.mu.Lock(); y.physical = g; y.mu.Unlock() }

func pairsOf(n int) (g [][]int) {
	for i := 1; i <= n; i++ {
		g = append(g, []int{i, i + n})
	}
	return
}

func ownReq(id string, cpu int, urgent bool) api.BoxRequest {
	r := late(id, cpu)
	r.OwnCores, r.Urgent = true, urgent
	return r
}

func disableSMT(y *yard) {
	if err := os.WriteFile(filepath.Join(y.Dir, "own-cores-no-smt"), nil, 0600); err != nil {
		y.Fatal(err)
	}
}

// One measurement runs for an hour. Light tasks, which could move, are on the other pairs. A
// second measurement needs one pair: the light ones can make way, the first measurement cannot.
func TestP45AimsAtAnotherMeasurement(t *testing.T) {
	for _, sw := range []string{"smt", "switch off"} {
		t.Run(sw, func(t *testing.T) {
			inUse(t, 8, func(string) float64 { return .1 }, func(y *yard) {
				y.pairs(pairsOf(4))
				if sw != "smt" {
					disableSMT(y)
				}
				y.run(y.box(ownReq("first", 1, false)), "first 55m", time.Hour)
				time.Sleep(time.Second)
				y.run(y.box(late("light1", 3)), "light1 58m", time.Hour)
				time.Sleep(time.Second)
				y.run(y.box(late("light2", 3)), "light2 58m", time.Hour)
				time.Sleep(time.Minute) // they may move now
				from := time.Now()
				y.run(y.box(ownReq("second", 1, true)), "second 1m", time.Hour)
				time.Sleep(5 * time.Second)
				time.Sleep(time.Minute)
				if s := y.rt.start("second"); s.IsZero() || s.Sub(from) > time.Minute {
					t.Errorf("the second measurement waits: started %v after it came", s.Sub(from))
				} else {
					t.Logf("started %s after it came", s.Sub(from))
				}
			})
		})
	}
}

// One pair is half taken by a task that cannot move, the others are full of tasks that can.
func TestP45AimsAtOneWhoStays(t *testing.T) {
	inUse(t, 8, func(n string) float64 {
		if n == "heavy" {
			return 1
		}
		return .1
	}, func(y *yard) {
		y.pairs(pairsOf(4))
		y.run(y.box(late("heavy", 1)), "heavy 58m", time.Hour)
		time.Sleep(time.Second)
		y.run(y.box(late("light1", 3)), "light1 58m", time.Hour)
		time.Sleep(time.Second)
		_, hole := y.run(y.box(late("hole", 1)), "hole 10s", time.Hour)
		time.Sleep(time.Second)
		y.run(y.box(late("light2", 3)), "light2 58m", time.Hour)
		hole()
		time.Sleep(time.Minute)
		from := time.Now()
		y.run(y.box(ownReq("measure", 1, true)), "measure 1m", time.Hour)
		time.Sleep(time.Minute)
		if s := y.rt.start("measure"); s.IsZero() || s.Sub(from) > time.Minute {
			t.Errorf("the measurement still waits, or waited %s", s.Sub(from))
		}
	})
}

// The check of a merge next to a measurement on a machine with 15 pairs.
func TestP45UrgentBesideMeasurement(t *testing.T) {
	inUse(t, 30, func(string) float64 { return 2 }, func(y *yard) {
		y.pairs(pairsOf(15))
		y.run(y.box(ownReq("m", 8, false)), "m 30m", time.Hour)
		y.run(y.box(late("bg", 14)), "bg 30m", time.Hour)
		time.Sleep(time.Minute)
		r := late("train", 8)
		r.Urgent = true
		from := time.Now()
		y.run(y.box(r), "train 1m", time.Hour)
		time.Sleep(10 * time.Second)
		if s := y.rt.start("train"); s.IsZero() || s.Sub(from) > 3*time.Second {
			t.Errorf("the check waits beside a measurement: %v", s.Sub(from))
		}
		// A second measurement stands in the queue. Does it hold up the next check?
		y.run(y.box(ownReq("m2", 8, false)), "m2 1m", time.Hour)
		time.Sleep(4 * time.Minute)
		r = late("train2", 8)
		r.Urgent = true
		from = time.Now()
		y.run(y.box(r), "train2 1m", time.Hour)
		time.Sleep(3 * time.Minute)
		s := y.rt.start("train2")
		t.Logf("train2 started %v after it came, m2 %v", s.Sub(from), y.rt.start("m2"))
		if s.IsZero() || s.Sub(from) > 3*time.Second {
			t.Errorf("the check waits because of a measurement that waits")
		}
	})
}

// A client of the old kind waits outside for a measurement; half of each pair is free.
func TestP45OldClientOutside(t *testing.T) {
	for _, sw := range []string{"smt", "switch off"} {
		t.Run(sw, func(t *testing.T) {
			inUse(t, 8, func(string) float64 { return 4 }, func(y *yard) {
				y.pairs(pairsOf(4))
				if sw != "smt" {
					disableSMT(y)
				}
				y.run(y.box(late("spread", 4)), "spread 58m", time.Hour)
				time.Sleep(time.Minute)
				got := make(chan time.Duration, 1)
				from := time.Now()
				go func() {
					r := ownReq("old", 2, false)
					r.LateCores = false
					for time.Since(from) < 40*time.Minute {
						r.WaitedMS = time.Since(from).Milliseconds()
						if b, f := y.Reserve("desk", r); f == nil {
							got <- time.Since(from)
							y.Wait(context.Background(), b.ID, 5*time.Second)
							return
						}
						time.Sleep(2 * time.Second)
					}
					got <- -1
				}()
				time.Sleep(3 * time.Minute)
				in := make(chan bool, 1)
				go func() {
					r := late("small", 1)
					b, f := y.Reserve("desk", r)
					for i := 0; f != nil && i < 600; i++ {
						time.Sleep(2 * time.Second)
						b, f = y.Reserve("desk", r)
					}
					if f == nil {
						y.Wait(context.Background(), b.ID, 5*time.Second)
						y.run(b.ID, "small 10s", time.Hour)
					}
					in <- f == nil
				}()
				small := time.Now()
				time.Sleep(20 * time.Minute)
				t.Logf("small started %v after it came (zero time: never)", y.rt.start("small").Sub(small))
				if y.rt.start("small").IsZero() {
					t.Error("four threads stand empty and nobody gets them")
				}
				d := <-got
				t.Logf("legacy measurement reserved after %s", d)
				if d < 0 {
					t.Error("legacy measurement never got a pair")
				}
				<-in
			})
		})
	}
}

// A kept box gives its pair back between commands and takes a whole one again.
func TestP45KeptBox(t *testing.T) {
	inUse(t, 4, func(string) float64 { return 1 }, func(y *yard) {
		y.pairs(pairsOf(2))
		r := ownReq("kept", 1, false)
		r.Keep, r.HoldS = true, 36000
		b := y.box(r)
		_, d := y.run(b, "one 10s", time.Hour)
		d()
		y.settle()
		if m := y.Status().Machine; m.CPUReserved != 0 || m.Free.CPU != 4 {
			t.Errorf("idle: %d reserved, %d free", m.CPUReserved, m.Free.CPU)
		}
		_, d2 := y.run(y.box(late("all", 4)), "all 30s", time.Hour)
		time.Sleep(time.Second)
		y.mu.Lock()
		if x := y.boxes[b]; len(x.siblings) != 0 || len(x.cores) != 0 {
			t.Errorf("parked with %v %v", x.cores, x.siblings)
		}
		y.mu.Unlock()
		_, d3 := y.run(b, "two 10s", time.Hour)
		d2()
		d3()
		y.mu.Lock()
		if x := y.boxes[b]; len(x.siblings) != 1 || len(x.cores) != 1 {
			t.Errorf("again with %v %v", x.cores, x.siblings)
		}
		y.mu.Unlock()
	})
}

// Boxes of the agent before: own cores without the pair. And a next agent with fewer pairs.
func TestP45OldBoxes(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.physical = [][]int{{0, 4}, {1, 5}, {2, 6}, {3, 7}}
	now := c.now()
	a.boxes["old"] = &boxState{hands: hands{late: true, own: true, cores: []int{0}}}
	r := ownReq("n", 3, false)
	h := a.handsFor(&r, false, now, now)
	if !slices.Equal(h.cores, []int{1, 2, 3}) || !slices.Equal(h.siblings, []int{5, 6, 7}) {
		t.Errorf("%v %v", h.cores, h.siblings)
	}
	if l := a.pickLocked(4, false, nil, now); !slices.Contains(l, 4) {
		t.Errorf("the sibling of an old box is no longer handed out: %v", l)
	}
	x := &boxState{hands: a.handsFor(&r, true, now, now), Box: api.Box{CPU: 3}}
	x.queue = []*execState{{box: x}}
	a.boxes["new"] = x
	for _, g := range [][][]int{nil, {{0, 4}}, {{0, 4}, {1, 5}}} {
		a.physical = g
		if n := a.promisedLocked(now); n > 8 {
			t.Error(n)
		}
		a.clearWholeLocked(x, nil, now)
	}
}

// The machine with an odd count: its first core is left to the services, whose sibling is the
// last that tasks get. Prefer full pairs to the one beside the services.
func TestP45OddCount(t *testing.T) {
	a, _, c := setup(t, newRT())
	key := func(n int) string { return fmt.Sprint(n % 8) }
	var all []int // as Cores lists them: 1,9,2,10 ... 7,15,0,8
	for i := 1; i < 8; i++ {
		all = append(all, i, i+8)
	}
	all = append(all, 0)
	a.cores, a.Cfg.CPU = all, 15 // 8 is left to the services
	a.physical = physicalCores(a.cores, key)
	r := ownReq("m", 1, false)
	h := a.handsFor(&r, false, c.now(), c.now())
	t.Logf("groups %v, picked %v", a.physical, h.cores)
	if h.cores[0] == 0 {
		t.Error("the first measurement gets the core whose other thread belongs to the services")
	}
}

func TestP45AimsOnDed(t *testing.T) {
	inUse(t, 30, func(string) float64 { return .8 }, func(y *yard) {
		var g [][]int
		for i := 1; i < 30; i += 2 {
			g = append(g, []int{i, i + 1})
		}
		y.pairs(g)
		y.run(y.box(ownReq("first", 4, false)), "first 29m", time.Hour)
		for i, n := range []int{8, 8, 6} {
			time.Sleep(time.Second)
			name := fmt.Sprint("light", i)
			y.run(y.box(late(name, n)), name+" 29m", time.Hour)
		}
		time.Sleep(time.Minute)
		for _, urgent := range []bool{true, false} {
			name := fmt.Sprint("second-", urgent)
			from := time.Now()
			b := y.box(ownReq(name, 4, urgent))
			_, d := y.run(b, name+" 5s", 5*time.Minute) // the default of --wait
			x := d()
			y.Close(b, "ok", "")
			t.Logf("%s: %s, exit %d, %q, started %s after it came", name, x.Result, x.ExitCode, x.Reason, y.rt.start(name).Sub(from).Round(time.Millisecond))
			if x.Result != "ok" {
				t.Error("it never started")
			}
		}
	})
}
