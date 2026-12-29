package agent

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// seatRT keeps a weight for each box the way cores_linux.go does.
type seatRT struct {
	*coreRT
	mu    sync.Mutex
	w     map[string]int
	calls int
	fail  func() bool
}

func (r *seatRT) SetCores(id string, cpus []int) error {
	if err := r.coreRT.SetCores(id, cpus); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case len(cpus) == 0:
		r.w[id] = 1
	case r.w[id] <= 1:
		r.w[id] = 100
	}
	return nil
}

func (r *seatRT) SetWeight(id string, w int) error {
	time.Sleep(r.take)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.fail != nil && r.fail() {
		return errors.New("the kernel says no")
	}
	r.w[id] = w
	return nil
}

func (r *seatRT) of(id string) int { r.mu.Lock(); defer r.mu.Unlock(); return r.w[id] }

func (y *yard) seats() *seatRT {
	r := &seatRT{coreRT: y.rt, w: map[string]int{}}
	y.RT = r
	return r
}

func TestP45WeightNeverWorks(t *testing.T) {
	inYard(t, 1, func(y *yard) {
		r := y.seats()
		r.fail = func() bool { return true }
		q := late("a", 1)
		q.Urgent, q.Keep, q.HoldS = true, true, 36000
		a := y.box(q)
		_, d := y.run(a, "one 60s", time.Hour)
		_, d2 := y.run(y.box(late("b", 1)), "two 5s", time.Hour)
		if x := d(); x.Result != "ok" || x.Way.CPUWeight != 100 {
			t.Errorf("%+v", x)
		}
		d2()
		y.want("one", 0)
		y.want("two", 60)
		t.Log("calls in a minute:", r.calls)
	})
}

// The hour counts from the start, not from the time in the queue, and starts anew with each
// command of a box that keeps its cores.
func TestP45WeightHour(t *testing.T) {
	inYard(t, 1, func(y *yard) {
		r := y.seats()
		q := late("k", 1)
		q.Keep, q.HoldS, q.HoldCores = true, 36000, true
		k := y.box(q)
		start := func(cmd string) func() api.Done {
			id, f := y.Start(k, api.ExecRequest{Command: cmd, Queue: true, WaitS: 8 * 3600, TimeoutS: 8000})
			if f != nil {
				y.Fatal(f)
			}
			return y.watch(k, id)
		}
		d1, d2 := start("one 90m"), start("two 65m") // the second waits for 90 minutes
		at := func(min int, want int) {
			time.Sleep(time.Until(y.from.Add(time.Duration(min)*time.Minute + 10*time.Second)))
			if got := r.of(k); got != want {
				t.Errorf("at %d min: %d instead of %d", min, got, want)
			}
		}
		at(1, 100)
		at(59, 100)
		at(60, 80)
		at(89, 80)
		at(90, 100)
		at(149, 100)
		at(150, 80)
		at(156, 100)
		if a, b := d1().Way.CPUWeight, d2().Way.CPUWeight; a != 80 || b != 80 {
			t.Error("the record says", a, b)
		}
	})
}

// A cheap look at the past: what counts as short.
func TestP45Short(t *testing.T) {
	run := func(ms int64, good bool, key string) pastRun {
		return pastRun{durationMS: ms, good: good, keys: runKeys{key}}
	}
	for i, c := range []struct {
		l    []pastRun
		want bool
	}{
		{nil, false},
		{[]pastRun{run(1, true, "a"), run(1, true, "a")}, false},
		{[]pastRun{run(1, true, "a"), run(30000, true, "a"), run(1, true, "a")}, true},
		{[]pastRun{run(1, true, "a"), run(30001, true, "a"), run(1, true, "a"), run(1, true, "a")}, false},
		{[]pastRun{run(1, true, "a"), run(1, true, "a"), run(1, true, "a"), run(3600000, false, "a")}, true},
		{[]pastRun{run(1, true, "a"), run(1, true, "a"), run(1, true, "b")}, false},
	} {
		if got, _ := recentLengths(c.l, "a"); got != c.want {
			t.Error(i, got)
		}
	}
}

func TestWeightOldBox(t *testing.T) {
	a, _, _ := setup(t, newRT())
	b, err := a.box(&heldBox{Late: true, Cores: []int{1}})
	if err != nil || b.weight != 100 {
		t.Fatalf("restored box %v, err %v", b, err)
	}
}

func TestWeightGivenAndParked(t *testing.T) {
	inYard(t, 1, func(y *yard) {
		r := y.seats()
		q := late("a", 1)
		q.Keep, q.HoldS = true, 36000
		k := y.box(q)
		_, end := y.run(k, "one 5s", time.Hour)
		if got := end().Way.CPUWeight; got != 100 || r.calls != 0 {
			y.Errorf("new cores weight %d with %d writes", got, r.calls)
		}
		_, done := y.run(y.box(late("b", 1)), "two 10s", time.Hour)
		done()
		y.mu.Lock()
		defer y.mu.Unlock()
		if got := y.boxes[k].weight; got != 0 || r.of(k) != 1 {
			y.Errorf("parked weight %d, kernel %d", got, r.of(k))
		}
	})
}

func TestWeightRetry(t *testing.T) {
	inYard(t, 1, func(y *yard) {
		r := y.seats()
		r.fail = func() bool { return r.calls <= 2 }
		q := late("u", 1)
		q.Urgent = true
		k := y.box(q)
		_, end := y.run(k, "urgent 20s", time.Hour)
		time.Sleep(12 * time.Second)
		if got := r.of(k); got != 150 {
			y.Errorf("retry left %d", got)
		}
		end()
	})
}

func TestWeightDuringMove(t *testing.T) {
	inYard(t, 1, func(y *yard) {
		r := y.seats()
		b := &boxState{hands: hands{late: true, cores: []int{1}, moving: true, weight: 150}}
		y.mu.Lock()
		y.adjustWeightLocked(b, y.Now(), false)
		y.mu.Unlock()
		time.Sleep(time.Second)
		if r.calls != 0 {
			y.Error("changed weight while moving")
		}
	})
}

func TestWeightWidth(t *testing.T) {
	b := &boxState{Box: api.Box{CPU: 4}}
	e := &execState{box: b, short: true}
	for _, tc := range []struct {
		age  time.Duration
		want int
	}{{0, 120}, {30 * time.Second, 100}, {time.Hour + 1, 80}} {
		if got := e.cpuWeight(tc.age, false); got != tc.want {
			t.Errorf("age %v: got %d want %d", tc.age, got, tc.want)
		}
	}
	b.urgent = true
	if got := e.cpuWeight(0, false); got != 150 {
		t.Errorf("before first sample: %d", got)
	}
	e.width.previous = 1
	e.width.observe(8, b.CPU)
	if got := e.cpuWeight(0, false); got != 600 {
		t.Errorf("urgent %d", got)
	}
	if got := e.cpuWeight(0, true); got != 100 {
		t.Errorf("disabled %d", got)
	}
	b.CPU = 128
	e.width.observe(128, b.CPU)
	if got := e.cpuWeight(0, false); got != 10000 {
		t.Errorf("limit %d", got)
	}
}
