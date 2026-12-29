package agent

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func TestWeightHistory(t *testing.T) {
	a, w, c, rt := working(t)
	q := late("", 1)
	check := func(cmd string, want any) {
		t.Helper()
		w.once(a, c, q, api.ExecRequest{Command: cmd})
		l := kinds(w.record(0), "done")
		if got := l[len(l)-1]["cpu_weight"]; got != want {
			t.Errorf("%s weight %v, want %v", cmd, got, want)
		}
	}
	for range 3 {
		check("build", 100.)
	}
	check("build", 120.)
	check("test", 100.)
	rt.took = time.Minute
	check("build", 120.)
	check("build", 100.)
	q.Urgent = true
	check("build", 150.)
	a.Cfg.Class = "guest"
	a.Host.(*fakeHost).has(16384, 1024)
	check("build", nil)
}

type weighedRT struct {
	*coreRT
	last atomic.Int64
}

func (r *weighedRT) SetWeight(id string, weight int) error {
	r.last.Store(int64(weight))
	return nil
}

func TestWeightChanges(t *testing.T) {
	inYard(t, 1, func(y *yard) {
		rt := &weighedRT{coreRT: y.rt}
		y.RT = rt
		check := func(want int64) {
			time.Sleep(4 * time.Second)
			if got := rt.last.Load(); got != want {
				y.Errorf("weight %d, want %d", got, want)
			}
		}
		r := late("kept", 1)
		r.Keep = true
		box := y.box(r)
		_, _ = y.run(box, "before 10s", time.Hour)
		next, done := y.run(box, "front 40s", time.Hour)
		if f := y.Front(next); f != nil {
			y.Fatal(f)
		}
		time.Sleep(11 * time.Second)
		check(150)
		path := filepath.Join(y.Dir, "cpu-weight-off")
		if err := os.WriteFile(path, nil, 0600); err != nil {
			y.Fatal(err)
		}
		check(100)
		if err := os.Remove(path); err != nil {
			y.Fatal(err)
		}
		check(150)
		done()
		id, f := y.Start(box, api.ExecRequest{Command: "long 61m", Queue: true, WaitS: 60, TimeoutS: 4000})
		if f != nil {
			y.Fatal(f)
		}
		end := y.watch(box, id)
		check(100)
		time.Sleep(time.Hour)
		check(80)
		end()
		check(100)
	})
}
