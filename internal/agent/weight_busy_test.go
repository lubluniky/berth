package agent

import (
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

type busySeat struct {
	*seatRT
	seconds float64
	reads   int
}

func (r *busySeat) Usage(id string) Usage {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	return Usage{CPUSeconds: r.seconds}
}

func TestWeightBusy(t *testing.T) {
	inYard(t, 5, func(y *yard) {
		r := &busySeat{seatRT: y.seats(), seconds: 10}
		y.RT = r
		q := late("wide", 4)
		q.Urgent = true
		id := y.box(q)
		_, end := y.run(id, "wide 90s", time.Hour)
		time.Sleep(time.Second)
		check := func(want, writes int) {
			y.Helper()
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.w[id] != want || r.calls != writes {
				y.Errorf("got weight %d with %d writes, want %d with %d writes", r.w[id], r.calls, want, writes)
			}
		}
		tick := func(cpu float64, want, writes int) {
			y.Helper()
			r.mu.Lock()
			before := r.reads
			r.seconds += 2 * cpu
			r.mu.Unlock()
			time.Sleep(2 * time.Second)
			check(want, writes)
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.reads != before+1 {
				y.Errorf("usage reads per tick: %d", r.reads-before)
			}
		}
		check(150, 1)
		tick(0, 150, 1)
		tick(1.09, 150, 1)
		tick(2.4, 450, 2)
		tick(3.24, 600, 3)
		for range 3 {
			tick(.9, 600, 3)
			tick(3.3, 600, 3)
		}
		tick(.8, 600, 3)
		tick(.8, 150, 4)
		tick(4, 600, 5)
		y.mu.Lock()
		b := y.boxes[id]
		y.busy = map[int]float64{}
		y.moveLocked(b, b.cores[0], 5)
		y.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		check(150, 6)
		tick(4, 150, 6) // sample straddles the move
		tick(4, 600, 7)
		end()
	})
}

func TestWeightNewAgent(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.logs["run"] = &execLog{}
	h := heldBox{Box: api.Box{CPU: 4}, Weight: 600, Late: true, Urgent: true, Cores: []int{0, 1, 2, 3}, Cur: 1, Commands: []heldExec{{ID: "run", Entered: c.now()}}}
	b, err := a.box(&h)
	if err != nil {
		t.Fatal(err)
	}
	defer b.cur.cancel()
	if got := b.cur.cpuWeight(0, false); got != 150 || b.weight != 600 {
		t.Errorf("restored target %d, confirmed %d", got, b.weight)
	}

	for i, want := range []int{150, 600} {
		b.cur.width.observe(4, b.CPU)
		if got := b.cur.cpuWeight(time.Second, false); got != want {
			t.Errorf("sample %d after handover: %d, want %d", i+1, got, want)
		}
	}
}

func TestWeightRounding(t *testing.T) {
	for _, tc := range []struct {
		used float64
		want int
	}{{0, 1}, {1.10, 1}, {1.11, 2}, {2.1, 2}, {2.11, 3}, {4.1, 4}, {7.25, 8}, {12, 8}} {
		w := weightWindow{previous: 1}
		w.observe(tc.used, 8)
		if w.k != tc.want {
			t.Errorf("used %.2f got %d want %d", tc.used, w.k, tc.want)
		}
	}
}
