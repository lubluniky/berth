package agent

import (
	"cmp"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Only threads the agent can hand out count. A missing topology entry
// does not make all the unknown CPUs siblings. Leave a partial
// group (whose sibling may run services) until last.
func physicalCores(cores []int, key func(int) string) [][]int {
	var groups [][]int
	by := map[string]int{}
	for _, c := range cores {
		name := key(c)
		i, ok := by[name]
		if !ok || name == "" {
			i = len(groups)
			by[name] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], c)
	}
	if len(groups) == len(cores) {
		return nil
	}
	slices.SortStableFunc(groups, func(x, y []int) int { return cmp.Compare(len(y), len(x)) })
	return groups
}

// Decide once per reservation. A switch must not let a neighbour onto
// a measurement in progress, even after an agent replacement.
func (a *Agent) wholeCores(r *api.BoxRequest) bool {
	if !r.OwnCores || a.Cfg.Class == "guest" || len(a.physical) == 0 {
		return false
	}
	_, err := os.Lstat(filepath.Join(a.Dir, "own-cores-no-smt"))
	return err != nil
}

func (h *hands) booked() int     { return len(h.cores) + len(h.siblings) }
func (h *hands) occupied() []int { return slices.Concat(h.cores, h.siblings, h.leaves) }

// pickWholeLocked returns one visible thread per core and the rest of
// each core to reserve. A departing task counts until the kernel confirms.
func (a *Agent) pickWholeLocked(need int, kept []int, out func(*boxState) bool) (visible, rest []int) {
	busy := map[int]bool{}
	for _, b := range a.boxes {
		if b.isStopped() || out != nil && out(b) {
			continue
		}
		for _, c := range b.occupied() {
			busy[c] = true
		}
	}
	for _, c := range kept {
		busy[c] = true
	}
	for _, g := range a.physical {
		if slices.ContainsFunc(g, func(c int) bool { return busy[c] }) {
			continue
		}
		visible = append(visible, g[0])
		rest = append(rest, g[1:]...)
		if len(visible) == need {
			return visible, rest
		}
	}
	return nil, nil
}

// A single measurement may use the entire host. When several run
// together, keep a quarter of the physical cores for ordinary work.
// Count one visible thread per group, including held reservations and
// old clients. An idle late box can return its cores on demand.
func (a *Agent) wholeBlockedLocked(need int) bool {
	return a.reserveBlockedLocked(need, false)
}

// With heldOnly, look past the end of all running commands. A box
// holding cores until removal must not stop the rest of the queue.
func (a *Agent) reserveBlockedLocked(need int, heldOnly bool) bool {
	used := 0
	for _, b := range a.boxes {
		if b.whole && !b.isStopped() && !b.spare() && (!heldOnly || b.staysWith()) {
			used += len(b.cores)
		}
	}
	total := len(a.physical)
	return used > 0 && total-used-need < (total+3)/4
}

// A measurement waiting for the reserve cannot claim capacity
// or hold up ordinary work. Its turn among measurements is separate.
func (a *Agent) canClaimLocked(need int, whole bool, ever int) bool {
	return (!whole || !a.wholeBlockedLocked(need)) && a.canEverLocked(need, whole, ever)
}

func (a *Agent) canEverLocked(need int, whole bool, ever int) bool {
	if need > ever {
		return false
	}
	if !whole {
		return true
	}
	cores, _ := a.pickWholeLocked(need, nil, func(b *boxState) bool { return !b.staysWith() })
	return cores != nil && !a.reserveBlockedLocked(need, true)
}

// Only a measurement that can run once the others finish gets a turn.
// One without a box gets none: it may be kept out for the sake of
// somebody who needs the memory of those that would then wait for it.
func (a *Agent) wholeTurnLocked(now time.Time, ever int) (first time.Time) {
	if len(a.physical) == 0 {
		return
	}
	for _, b := range a.boxes {
		if !b.whole || !b.late || len(b.queue) == 0 || !b.canStart() || b.keeps && len(b.cores) > 0 {
			continue
		}
		e := b.queue[0]
		if e.stood(now) > backfillFor && (first.IsZero() || e.place().Before(first)) && a.canEverLocked(b.CPU, true, ever) {
			first = e.place()
		}
	}
	return
}

// Keep complete groups clear, even if the free logical threads would
// already add up to the request. Leave the other groups for backfill.
func (a *Agent) clearWholeLocked(b *boxState, kept []int, now time.Time) []int {
	n, own, _ := a.holdersLocked()
	blocked := map[int]bool{}
	for _, x := range a.boxes {
		if x.staysWith() && !x.isStopped() {
			for _, c := range x.occupied() {
				blocked[c] = true
			}
		}
	}
	var groups [][]int
	var targets []int
	for _, g := range a.physical {
		if slices.ContainsFunc(g, func(c int) bool { return own[c] || blocked[c] || slices.Contains(kept, c) }) {
			continue
		}
		groups = append(groups, g)
		targets = append(targets, g...)
	}
	if len(groups) < b.CPU {
		b.aims = nil
		return nil
	}
	count := func(g []int) int {
		total := 0
		for _, c := range g {
			total += n[c]
		}
		return total
	}
	prior := func(g []int) int {
		if slices.Contains(b.aims, g[0]) {
			return 0
		}
		return 1
	}
	slices.SortStableFunc(groups, func(x, y []int) int {
		return cmp.Or(cmp.Compare(count(x), count(y)), cmp.Compare(prior(x), prior(y)))
	})
	// Try the entire group before moving anyone. A light task may be
	// sharing a pair with one that cannot move, or both may need the
	// same last destination. In either case try the next pair instead.
	var aims []int
	var waiting [][]int
	load := a.loadLocked(now, func(*boxState) bool { return false })
	left := b.CPU
	for _, g := range groups {
		next := slices.Concat(aims, g)
		if count(g) > 0 && (a.busy == nil || !a.moveGroupLocked(g, next, targets, maps.Clone(n), maps.Clone(load), now)) {
			waiting = append(waiting, g)
			continue
		}
		aims = next
		left--
		if left == 0 {
			break
		}
		n, _, _ = a.holdersLocked()
		load = a.loadLocked(now, func(*boxState) bool { return false })
	}
	// If too few can move now, protect the remainder from backfill
	// while their occupants finish or give up their idle cores.
	for _, g := range waiting[:left] {
		aims = append(aims, g...)
	}
	b.aims = aims
	return aims
}

func (a *Agent) moveGroupLocked(group, clear, targets []int, n map[int]int, load map[int]float64, now time.Time) bool {
	type move struct {
		box      *boxState
		from, to int
	}
	var moves []move
	for _, from := range group {
		if n[from] == 0 {
			continue
		}
		who, to := a.awayLocked(from, clear, targets, n, load, now, true)
		if len(who) == 0 {
			return false
		}
		for i, x := range who {
			moves = append(moves, move{x, from, to[i]})
			n[to[i]]++
			load[to[i]] = 1
		}
	}
	for _, m := range moves {
		// A single box can occupy both threads. Wait for the first
		// cpuset change to be confirmed before moving it again.
		if !m.box.moving {
			a.moveLocked(m.box, m.from, m.to)
		}
	}
	return true
}
