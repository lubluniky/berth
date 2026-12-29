package agent

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type demandSeat struct {
	*busySeat
	cg string
}

func (r *demandSeat) Cgroup(string) string { return r.cg }

func TestWeightDemand(t *testing.T) {
	inYard(t, 6, func(y *yard) {
		dir := y.TempDir()
		y.fs = procFS{dir, dir}
		r := &demandSeat{&busySeat{seatRT: y.seats(), seconds: 10}, filepath.Join(dir, "job")}
		y.RT = r
		write := func(path, s string) { writeThreadFile(y.T, "", path, s) }
		path := filepath.Join(r.cg, "container", "cgroup.threads")
		write(path, "1\n2\n3\n4\n5\n")
		for i := 1; i <= 5; i++ {
			write(filepath.Join(dir, fmt.Sprint(i), "cgroup"), "0::/job/container\n")
			write(filepath.Join(dir, fmt.Sprint(i), "stat"), fmt.Sprintf("%d (x) S %s", i, strings.Repeat("1 ", 40)))
		}
		write(filepath.Join(dir, "5", "cgroup"), "0::/another\n")
		q := late("demand", 5)
		q.Urgent = true
		id := y.box(q)
		y.run(id, "demand 90s", time.Hour)
		time.Sleep(time.Second)
		tick := func(n int, used float64, want int) {
			y.Helper()
			for i := 1; i <= 5; i++ {
				write(filepath.Join(dir, fmt.Sprint(i), "schedstat"), fmt.Sprintf("%d %d 20\n", n*500000000, n*1500000000))
			}
			r.mu.Lock()
			r.seconds += 2 * used
			r.mu.Unlock()
			time.Sleep(2 * time.Second)
			if got := r.of(id); got != want {
				y.Errorf("tick %d: weight %d, want %d", n, got, want)
			}
		}
		tick(1, .9, 150)
		tick(2, .9, 600)
		tick(3, 4.7, 750)
		write(path, "1\n")
		tick(4, .9, 750)
		tick(5, .9, 150)
		write(path, "1\n2\n3\n4\n")
		tick(6, .9, 150)
		tick(7, .9, 600)
		if err := os.Remove(path); err != nil {
			y.Fatal(err)
		}
		tick(8, 1.8, 600)
		tick(9, 1.8, 300)
	})
}

// A failed write after SetCores leaves the last confirmed weight in
// place until the retry. A move of ordinary work needs no write at all.
func TestWeightMoveFailure(t *testing.T) {
	for _, urgent := range []bool{false, true} {
		t.Run(fmt.Sprint(urgent), func(t *testing.T) {
			inYard(t, 5, func(y *yard) {
				r := &busySeat{seatRT: y.seats(), seconds: 10}
				y.RT = r
				q := late("move", 4)
				q.Urgent = urgent
				id := y.box(q)
				y.run(id, "move 1m", time.Hour)
				time.Sleep(time.Second)
				r.mu.Lock()
				r.seconds += 4
				r.mu.Unlock()
				time.Sleep(2 * time.Second)
				r.mu.Lock()
				writes := r.calls
				if urgent {
					r.fail = func() bool { return r.calls == writes+1 }
				}
				r.mu.Unlock()
				y.mu.Lock()
				b := y.boxes[id]
				y.busy = map[int]float64{}
				y.moveLocked(b, b.cores[0], 5)
				y.mu.Unlock()
				time.Sleep(100 * time.Millisecond)
				y.mu.Lock()
				got := b.weight
				y.mu.Unlock()
				if got != r.of(id) || urgent && got <= 150 || !urgent && got != 100 {
					y.Errorf("after move: kernel %d confirmed %d", r.of(id), got)
				}
				time.Sleep(2 * time.Second)
				r.mu.Lock()
				defer r.mu.Unlock()
				if urgent && (r.w[id] != 150 || r.calls != writes+2) || !urgent && r.calls != writes {
					y.Errorf("weight %d after %d writes", r.w[id], r.calls-writes)
				}
			})
		})
	}
}

// A wide command can use several cores after its last heartbeat.
// The first interval of the next command must start at entry.
func TestWeightAfterWide(t *testing.T) {
	for _, blind := range []bool{false, true} {
		inYard(t, 4, func(y *yard) {
			r := &busySeat{seatRT: y.seats(), seconds: 10}
			y.RT = r
			q := late("kept", 4)
			q.Keep, q.HoldS, q.Urgent = true, 3600, true
			id := y.box(q)
			_, done := y.run(id, "wide 3500ms", time.Hour)
			time.Sleep(3 * time.Second)
			r.mu.Lock()
			r.seconds += 4
			r.mu.Unlock()
			done()
			if blind {
				r.mu.Lock()
				r.seconds = 0
				r.mu.Unlock()
			}
			y.run(id, "narrow 10s", time.Hour)
			time.Sleep(100 * time.Millisecond)
			r.mu.Lock()
			r.seconds = 14
			r.mu.Unlock()
			time.Sleep(time.Second)
			if got := r.of(id); got != 150 {
				y.Errorf("blind=%v: inherited CPU time, weight %d", blind, got)
			}
		})
	}
}

func TestWeightNarrowPeer(t *testing.T) {
	b := &boxState{hands: hands{urgent: true, cores: []int{1, 2, 3, 4}}}
	b.CPU = 4
	b.cur = &execState{box: b}
	w := &b.cur.width
	w.previous = 1
	peer := &boxState{hands: hands{cores: []int{4, 5, 6, 7, 8, 9, 10, 11}}, cur: &execState{}}
	a := &Agent{boxes: map[string]*boxState{"urgent": b, "peer": peer}}
	check := func(s demandSample, want int) {
		t.Helper()
		a.observeWeightLocked(b, s, time.Second)
		if got := b.cur.cpuWeight(time.Second, false); got != want {
			t.Errorf("weight %d want %d", got, want)
		}
	}
	check(demandSample{1: {1, 1, 1, false}, 2: {1, 1, 1, false}}, 150)
	// A single thread on CPU 4, and an unrelated replacement for TID 2.
	check(demandSample{1: {1, 500000001, 500000001, false}, 2: {2, 2000000000, 1, false}}, 100)
	// Even a late accounting update cannot turn one thread into two.
	check(demandSample{1: {1, 2000000001, 1000000001, false}, 2: {2, 2000000000, 1, false}}, 100)
	// A small helper should not cost the wide neighbour its protection.
	check(demandSample{1: {1, 3000000001, 1000000001, false}, 2: {2, 2200000000, 1, false}}, 100)
	// Two full threads must still get the urgent weight.
	check(demandSample{1: {1, 4000000001, 1000000001, false}, 2: {2, 3200000000, 1, false}}, 300)
	check(demandSample{1: {1, 5000000001, 1000000001, false}}, 300)
	check(demandSample{1: {1, 6000000001, 1000000001, false}}, 100)
	peer.cores = peer.cores[1:]
	check(demandSample{1: {1, 7000000001, 1000000001, false}}, 150)
	peer.cores = []int{1, 2, 3, 4}
	check(demandSample{1: {1, 8000000001, 1000000001, false}}, 150)
}

func writeThreadFile(t *testing.T, dir, path, value string) {
	t.Helper()
	name := filepath.Join(dir, path)
	if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestWeightThreadLimit(t *testing.T) {
	dir := t.TempDir()
	fs := procFS{dir, dir}
	writeThreadFile(t, dir, "box/cgroup.threads", strings.Repeat("1\n", demandThreads+1))
	writeThreadFile(t, dir, "1/cgroup", "0::/box\n")
	writeThreadFile(t, dir, "1/stat", "1 (x) R "+strings.Repeat("1 ", 40))
	writeThreadFile(t, dir, "1/schedstat", "1 1 1")
	if sample := fs.demand(filepath.Join(dir, "box")); sample != nil {
		t.Errorf("read oversized group: %v", sample)
	}
	writeThreadFile(t, dir, "box/cgroup.threads", strings.Repeat("1\n", demandThreads))
	if sample := fs.demand(filepath.Join(dir, "box")); len(sample) == 0 {
		t.Error("skipped group at the limit")
	}
}

type demandRT struct {
	*fakeRT
	scans int
	usage func() Usage
}

func (r *demandRT) Usage(id string) Usage {
	if r.usage != nil {
		return r.usage()
	}
	return r.fakeRT.Usage(id)
}

func (r *demandRT) Cgroup(string) string {
	r.scans++
	return r.cgroup
}

func TestWeightSwitchBeforeSpread(t *testing.T) {
	r := &demandRT{fakeRT: newRT()}
	a, h, c := setup(t, r.fakeRT)
	a.RT = r
	h.cores = map[int]float64{0: 1, 1: 1, 2: 0}
	for _, name := range []string{"urgent", "ordinary"} {
		urgent := name == "urgent"
		b := &boxState{hands: hands{late: urgent, urgent: urgent, cores: []int{0, 1}, weight: 100}}
		b.ID, b.CPU = name, 2
		b.expires = c.now().Add(time.Hour)
		b.cur = &execState{box: b, entered: c.now().Add(-time.Minute), expires: b.expires}
		a.boxes[name] = b
	}
	b := a.boxes["urgent"]
	b.weight = 150
	if err := os.WriteFile(filepath.Join(a.Dir, "cpu-weight-off"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	a.Tick()
	for i := 0; ; i++ {
		a.mu.Lock()
		moving, weight := b.moving, b.weight
		a.mu.Unlock()
		if !moving {
			if weight != 100 || r.scans != 0 {
				t.Errorf("after switch: weight %d, demand reads %d", weight, r.scans)
			}
			return
		}
		if i == 1000 {
			t.Fatal("move not finished")
		}
		time.Sleep(time.Millisecond)
	}
}
