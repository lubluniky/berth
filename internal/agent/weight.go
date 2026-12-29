package agent

import (
	"log"
	"math"
	"os"
	"path/filepath"
	"time"
)

const (
	normalWeight = 100
	urgentWeight = 150
	shortFor     = 30 * time.Second
)

// An agent or a project may run both tests and builds. Only the same
// command earns a head start, and only for as long as it stays short.
func recentLengths(past []pastRun, same string) (short, brief bool) {
	if same == "" {
		return false, false
	}
	var longest int64
	n := 0
	for i := len(past) - 1; i >= 0; i-- {
		p := &past[i]
		if !p.good || p.keys[0] != same {
			continue
		}
		longest = max(longest, p.durationMS)
		n++
		if n == hintNeed {
			return longest <= shortFor.Milliseconds(), longest <= backfillMax.Milliseconds()
		}
	}
	return false, false
}

func (a *Agent) weightsOff() bool {
	_, err := os.Lstat(filepath.Join(a.Dir, "cpu-weight-off"))
	return err == nil
}

// Keep the larger of two readings. A rise takes effect at once,
// a fall only after a second low sample. An interval spanning a
// move or a handover (previous == 0) is not a measurement.
type weightWindow struct {
	previous, k int
	last        demandSample
	narrow      bool
}

func (w *weightWindow) observe(used float64, limit int) {
	if w.previous == 0 {
		w.previous = 1
		return
	}
	busy := max(1, min(limit, int(math.Ceil(used-0.1))))
	w.k = max(w.previous, busy)
	w.previous = busy
}

func (e *execState) cpuWeight(elapsed time.Duration, off bool) int {
	switch {
	case e == nil || off:
		return normalWeight
	case e.urgent() && e.width.narrow:
		return normalWeight
	case e.urgent():
		return min(10000, urgentWeight*max(1, e.width.k))
	case elapsed > time.Hour:
		return 80
	case e.short && elapsed < shortFor:
		return 120
	default:
		return normalWeight
	}
}

// A change, like a move, must finish before the next command can start.
// On failure leave the last confirmed weight in the record and retry next tick.
func (a *Agent) adjustWeightLocked(b *boxState, now time.Time, off bool) {
	if !b.late || len(b.cores) == 0 || b.moving || b.unsure || b.closing {
		return
	}
	var elapsed time.Duration
	if e := b.cur; e != nil {
		if e.entered.IsZero() || e.over {
			return
		}
		elapsed = now.Sub(e.entered)
	}
	want := b.cur.cpuWeight(elapsed, off)
	if want == b.weight {
		return
	}
	b.moving = true
	a.step(func() {
		err := a.RT.SetWeight(b.ID, want)
		a.mu.Lock()
		defer a.mu.Unlock()
		b.moving = false
		if err == nil {
			b.weight = want
		} else if !b.closing {
			log.Printf("%s: cpu weight: %v", b.ID, err)
		}
		a.dispatchLocked()
	})
}
