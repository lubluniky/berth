package agent

import (
	"cmp"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Tasks ask for more cores than they use: over two weeks they kept a third of what they had
// idle, while others stood in the queue. So a server of our own hands out what is idle a
// second time. A box still sees only as many cores as it asked for, but others may be on
// them as well, and the kernel divides the time of a core by weight between those who want it.
//
// A box that asks for cores of its own (BoxRequest.OwnCores, and --hold-cores) shares none.

const (
	// overFull is how busy the shared cores may get by what is handed out again.
	overFull = 90 // percent
	// overMost limits normal grants and moves. Forecast and urgent grants have separate limits.
	overMost = 2
	// settleFor is how long a command counts as if it used all its cores: nobody knows yet.
	settleFor = 30 * time.Second
	busySpan  = 10 * time.Second // the load of a core is an average over this
	crowded   = 0.95             // a shared core as busy as this may lose a box
	calmCore  = 0.5              // to one that is no busier than this
)

// felt is what is known about the load of the cores.
type felt struct {
	busy map[int]float64 // of each core, 0 to 1; nil: not known, and nothing is shared
	at   time.Time
}

// shareOff looks for a file that ends the sharing at once, without a restart that would end
// all tasks. Cores that are shared already become free with the commands on them.
func (a *Agent) shareOff() bool {
	_, err := os.Lstat(filepath.Join(a.Dir, "share-no-cores"))
	return err == nil
}

// feelLocked takes in how busy each core was since the last call.
func (a *Agent) feelLocked(busy map[int]float64, now time.Time) {
	if len(busy) == 0 || a.Cfg.Class == "guest" || a.shareOff() {
		a.busy = nil
		return
	}
	k := 1.0
	if a.busy != nil && now.After(a.at) {
		k = min(1, float64(now.Sub(a.at))/float64(busySpan))
	}
	next := make(map[int]float64, len(a.cores))
	for _, c := range a.cores {
		next[c] = a.busy[c] + k*(busy[c]-a.busy[c])
	}
	a.busy, a.at = next, now
}

// fresh says whether the load of the box is still to come.
func (b *boxState) fresh(now time.Time) bool {
	return len(b.cores) > 0 && (b.cur == nil || b.cur.entered.IsZero() || now.Sub(b.cur.entered) < settleFor)
}

// holdersLocked counts the boxes on each core, and all cores that were handed out. A core of
// a box that shares with nobody is in own. A box on its way off a core still has it.
func (a *Agent) holdersLocked() (n map[int]int, own map[int]bool, handed int) {
	n, own = map[int]int{}, map[int]bool{}
	for _, b := range a.boxes {
		if b.isStopped() {
			continue
		}
		handed += b.booked()
		for _, c := range b.occupied() {
			n[c]++
			if b.own {
				own[c] = true
			}
		}
	}
	return
}

// loadLocked is how busy each core is, or will be: those of a new command count as full.
func (a *Agent) loadLocked(now time.Time, out func(*boxState) bool) map[int]float64 {
	load := maps.Clone(a.busy)
	if load == nil {
		load = map[int]float64{}
	}
	for _, b := range a.boxes {
		if !b.isStopped() && !out(b) && b.fresh(now) {
			for _, c := range b.cores {
				load[c] = 1
			}
		}
	}
	return load
}

// coresLeftLocked is how many cores can be handed out now: those that nobody has, or as
// many as are idle if that is more. And how many of them nobody has.
func (a *Agent) coresLeftLocked(now time.Time) (free, empty int) {
	return a.leftWithoutLocked(now, func(*boxState) bool { return false })
}

// leftWithoutLocked is the same as if the boxes that are out had given back their cores.
func (a *Agent) leftWithoutLocked(now time.Time, out func(*boxState) bool) (free, empty int) {
	n, own, _ := a.holdersLocked()
	load := a.loadLocked(now, out)
	for _, b := range a.boxes {
		if !b.isStopped() && out(b) {
			for _, c := range b.occupied() {
				if n[c]--; n[c] == 0 {
					delete(own, c)
				}
			}
		}
	}
	for _, c := range a.cores {
		if n[c] == 0 {
			empty++
		}
	}
	if a.busy == nil {
		return empty, empty
	}
	shared, room, full := 0, 0, 0.0
	for _, c := range a.cores {
		if own[c] {
			continue
		}
		shared++
		full += load[c]
		if n[c] < overMost {
			room++
		}
	}
	return max(empty, min(room, int(float64(shared*overFull)/100-full))), empty
}

// unpromisedCoresLocked is what a new box can count on: the cores that are left, with those
// that idle boxes give back, less what boxes without cores are waiting for.
func (a *Agent) unpromisedCoresLocked(now time.Time) (free, empty int) {
	free, empty = a.leftWithoutLocked(now, func(b *boxState) bool { return len(b.cores) > 0 && b.promised(now) == 0 })
	ever := a.everLocked()
	for _, b := range a.boxes {
		if len(b.cores) == 0 {
			n := a.wantsLocked(b, ever, now)
			free, empty = free-n, empty-n
		}
	}
	return
}

// overLocked is how many more cores there are to promise than the machine has, because some
// are handed out twice, or could be.
func (a *Agent) overLocked(now time.Time) int {
	if a.busy == nil {
		return 0
	}
	free, _ := a.unpromisedCoresLocked(now)
	return max(0, free+a.promisedLocked(now)-a.Cfg.CPU)
}

// pickLocked chooses the cores for a box: the idlest, and none of those that are kept for
// somebody. nil when there are not enough.
func (a *Agent) pickLocked(need int, alone bool, kept []int, now time.Time) []int {
	return a.pickLimitLocked(need, alone, kept, now, overMost)
}

func (a *Agent) pickLimitLocked(need int, alone bool, kept []int, now time.Time, most int) []int {
	n, own, _ := a.holdersLocked()
	load := a.loadLocked(now, func(*boxState) bool { return false })
	if alone || a.busy == nil {
		most = 1
	}
	var l []int
	for _, c := range a.cores {
		if !own[c] && n[c] < most && !slices.Contains(kept, c) {
			l = append(l, c)
		}
	}
	if len(l) < need {
		return nil
	}
	slices.SortStableFunc(l, func(x, y int) int {
		// First those that nobody has: what runs there is the server itself.
		return cmp.Or(cmp.Compare(n[x], n[y]), cmp.Compare(load[x], load[y]))
	})
	return slices.Clone(l[:need])
}

// emptyWantedLocked says whether somebody waits for cores that nobody has.
func (a *Agent) emptyWantedLocked(now time.Time) bool {
	for _, b := range a.boxes {
		if b.own && b.late && len(b.queue) > 0 && len(b.cores) == 0 && !(b.whole && a.wholeBlockedLocked(b.CPU)) {
			return true
		}
	}
	for _, w := range a.waiters {
		if !w.Coming && w.ask.Alone() && now.Sub(w.last) <= stillThere && !(a.wholeCores(w.ask) && a.wholeBlockedLocked(w.CPU)) {
			return true
		}
	}
	return false
}

// seatsLocked is how many cores can take one more box, however busy they are, once the boxes
// that are out have given back theirs.
func (a *Agent) seatsLocked(out func(*boxState) bool, most int) (seats int) {
	n, own := map[int]int{}, map[int]bool{}
	for _, b := range a.boxes {
		if b.isStopped() || out(b) {
			continue
		}
		for _, c := range b.occupied() {
			n[c]++
			own[c] = own[c] || b.own
		}
	}
	for _, c := range a.cores {
		if n[c] < most && !own[c] {
			seats++
		}
	}
	return
}

// spreadLocked moves a box off a core on which it is crowded to one that is nearly idle. The
// kernel cannot do that by itself, it keeps each box on its cores. One core at a time.
func (a *Agent) spreadLocked(now time.Time) {
	if a.busy == nil || a.ending != "" {
		return
	}
	n, own, _ := a.holdersLocked()
	on := map[int]int{} // without those that are on their way off
	for _, b := range a.boxes {
		if !b.isStopped() {
			for _, c := range b.cores {
				on[c]++
			}
		}
	}
	from, to, empty := -1, -1, a.emptyWantedLocked(now)
	var aims []int
	for _, b := range a.boxes {
		if len(b.queue) > 0 {
			aims = append(aims, b.aims...)
		}
	}
	for _, c := range a.cores {
		if own[c] || slices.Contains(aims, c) {
			continue
		}
		if from < 0 && on[c] > 1 && a.busy[c] >= crowded {
			from = c
		}
		if n[c] < overMost && (n[c] > 0 || !empty) && a.busy[c] <= calmCore && (to < 0 || a.busy[c] < a.busy[to]) {
			to = c
		}
	}
	if from < 0 || to < 0 {
		return
	}
	for _, b := range a.boxes {
		if b.movable(now) && slices.Contains(b.cores, from) && !slices.Contains(b.cores, to) {
			a.moveLocked(b, from, to)
			return
		}
	}
}

// movable says whether a box can go to another core while its command runs.
func (b *boxState) movable(now time.Time) bool {
	return b.late && !b.own && len(b.leaves) == 0 && !b.closing && !b.moving && !b.unsure && b.cur != nil && !b.fresh(now)
}

func (a *Agent) moveLocked(b *boxState, from, to int) {
	next := slices.Clone(b.cores)
	next[slices.Index(next, from)] = to
	b.cores, b.CPUs, b.moving, b.leaves = next, coreList(next), true, append(b.leaves, from)
	a.busy[to] = 1 // until it is measured again: not everybody goes there
	reset := b.weight > urgentWeight
	if b.cur != nil {
		b.cur.width = weightWindow{}
	}
	a.step(func() {
		err := a.RT.SetCores(b.ID, next)
		if reset {
			if werr := a.RT.SetWeight(b.ID, urgentWeight); werr != nil {
				log.Printf("%s: cpu weight: %v", b.ID, werr)
				reset = false
			}
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		b.moving = false
		if reset {
			b.weight = urgentWeight
		}
		if err == nil {
			b.leaves = nil
		} else if !b.closing {
			// It may be on the old core or on the new one: it counts for both, until the
			// kernel confirms something.
			log.Printf("%s: other cores %s: %v", b.ID, coreList(next), err)
		}
		a.dispatchLocked()
	})
}

// clearLocked chooses cores for a box that shares with nobody and has waited for long. Nobody
// else is let onto them. Those who are there move to cores that have the time for both, or else
// leave with the end of their commands: that can take hours, so there are more than the box
// needs, and the first to be empty will do. The choice stays, or none would ever be empty.
func (a *Agent) clearLocked(b *boxState, kept []int, now time.Time) []int {
	if b.whole {
		return a.clearWholeLocked(b, kept, now)
	}
	n, own, _ := a.holdersLocked()
	stay := map[int]int{} // 1 where somebody is who is not on the way off
	for _, x := range a.boxes {
		if !x.isStopped() {
			for _, c := range x.cores {
				stay[c] = 1
			}
		}
	}
	var l []int
	for _, c := range a.cores {
		if !own[c] && !slices.Contains(kept, c) {
			l = append(l, c)
		}
	}
	chosen := func(c int) int {
		if slices.Contains(b.aims, c) {
			return 0
		}
		return 1
	}
	slices.SortStableFunc(l, func(x, y int) int {
		return cmp.Or(cmp.Compare(stay[x], stay[y]), cmp.Compare(chosen(x), chosen(y)), cmp.Compare(n[x], n[y]), cmp.Compare(a.busy[x], a.busy[y]))
	})
	b.aims = slices.Clone(l[:min(2*b.CPU+2, len(l))])
	need, load := min(b.CPU, len(l)), a.loadLocked(now, func(*boxState) bool { return false })
	var clear []int // or about to be
	for _, c := range b.aims {
		if stay[c] == 0 {
			clear = append(clear, c)
		}
	}
	for _, from := range l { // those set aside come first
		if len(clear) >= need {
			break
		} else if slices.Contains(clear, from) {
			continue
		}
		// All of them go, or nobody does: one that stays would keep the core from b.
		who, to := a.awayLocked(from, clear, l, n, load, now, false)
		if who == nil {
			continue
		}
		clear = append(clear, from)
		if !slices.Contains(b.aims, from) {
			// It takes the place of one that nobody can leave now.
			for i := len(b.aims) - 1; i >= 0; i-- {
				if !slices.Contains(clear, b.aims[i]) {
					b.aims[i] = from
					break
				}
			}
		}
		for i, x := range who {
			a.moveLocked(x, from, to[i])
			n[to[i]]++
			load[to[i]] = 1
		}
	}
	return b.aims
}

// awayLocked finds where all on a core could go: to other cores of l, but not to those that
// are to be empty. nil when somebody has to stay.
func (a *Agent) awayLocked(from int, clear, l []int, n map[int]int, load map[int]float64, now time.Time, allowEmpty bool) (who []*boxState, to []int) {
	at := map[string][]int{}
	for _, x := range a.boxes {
		if x.isStopped() || !slices.Contains(x.cores, from) {
			continue
		}
		if !x.movable(now) {
			return nil, nil
		}
		more := load[from]
		if n[from] > 1 {
			more = min(more, x.CPUUsed) // it cannot have used more of this one
		}
		for _, c := range l {
			// An idle thread outside a physical reservation can take a
			// whole task, even one that could not share a busy thread.
			fits := allowEmpty && n[c] == 0 || n[c] == 1 && load[c]+more <= overFull/100.
			if c != from && fits && !slices.Contains(clear, c) && !slices.Contains(x.cores, c) {
				at[x.ID] = append(at[x.ID], c)
			}
		}
		who = append(who, x)
	}
	// Try the most constrained first. With three or more holders this is a heuristic.
	slices.SortFunc(who, func(x, y *boxState) int {
		return cmp.Or(cmp.Compare(len(at[x.ID]), len(at[y.ID])), cmp.Compare(x.ID, y.ID))
	})
	for _, x := range who {
		l := slices.DeleteFunc(at[x.ID], func(c int) bool { return slices.Contains(to, c) })
		if len(l) == 0 {
			return nil, nil
		}
		to = append(to, slices.MinFunc(l, func(x, y int) int { return cmp.Compare(load[x], load[y]) }))
	}
	return
}

// coreTimes reads the lines of single cores in /proc/stat: idle and busy time of each.
func coreTimes(stat string) map[int][2]float64 {
	m := map[int][2]float64{}
	for l := range strings.Lines(stat) {
		name, _, _ := strings.Cut(l, " ")
		if n, err := strconv.Atoi(strings.TrimPrefix(name, "cpu")); err == nil && strings.HasPrefix(name, "cpu") {
			m[n] = cpuTimes(l)
		}
	}
	return m
}

func cpuTimes(line string) (t [2]float64) {
	for i, f := range strings.Fields(line) {
		n, _ := strconv.ParseFloat(f, 64)
		switch i {
		case 0, 9, 10: // label; guest time is already in user time
		case 4, 5:
			t[0] += n
		default:
			t[1] += n
		}
	}
	return
}

// Bound expected demand before giving out extra shared cores. Once
// the queue is blocked, only known short jobs can spend a separate
// allowance. Both paths still need a seat for every requested thread.
const (
	demandPercent   = 150
	demandHolders   = 3
	urgentHolders   = demandHolders + 1
	backfillPercent = 25
	backfillMax     = time.Minute
)

// Leave exclusive work and urgent runs on the normal scheduling path.
func (a *Agent) canShareMoreLocked() bool {
	if a.steps.level() != 0 {
		return false
	}
	for _, b := range a.boxes {
		if b.own || b.whole || b.urgent || b.cur != nil && b.cur.urgent() || len(b.queue) > 0 && b.queue[0].urgent() {
			return false
		}
	}
	for _, w := range a.waiters {
		if w.ask.Alone() || w.ask.Urgent || w.front || !w.ask.LateCores {
			return false
		}
	}
	return true
}

// A command or pattern match gives the largest rounded mean of up to
// twenty successful runs. Keep half the order to allow for bursts.
func (e *execState) expectedCores() int {
	n, h := e.box.CPU, e.advice
	if h == nil || h.How != "same" && h.How != "pattern" || h.Runs < hintNeed || h.CPU <= 0 {
		return n
	}
	return max(min(h.CPU, n), (n+1)/2)
}

// shareMoreLocked grants only extra seats. In normal queue order both
// the forecast and the measured load must leave room for the newcomer.
// New commands can also spend the margin, at the full request.
func (a *Agent) shareMoreLocked(c claim, now time.Time, inOrder bool) bool {
	if c.e == nil || c.own || c.whole || c.e.urgent() || len(c.e.box.cores) > 0 {
		return false
	}
	need := c.e.expectedCores()
	if !inOrder && !c.e.brief {
		return false
	}

	want, short := need, c.need
	for _, b := range a.boxes {
		if b.isStopped() || len(b.cores) == 0 {
			continue
		}
		if b.cur == nil {
			want += len(b.cores)
			continue
		}
		want += b.cur.expectedCores()
		// An adopted grant has no record label. Count it against the
		// allowance until it ends, even if the estimate was too short.
		if b.cur.coreRule == "short" || b.cur.given && b.cur.coreRule == "" {
			short += b.CPU
		}
	}
	limit := len(a.cores) * demandPercent
	measured := float64(need)
	for _, k := range a.cores {
		measured += a.busy[k]
	}
	var rule string
	switch {
	case inOrder && want*100 <= limit && measured*100 <= float64(limit):
		rule = "use"
	case c.e.brief && short*100 <= len(a.cores)*backfillPercent:
		rule = "short"
	default:
		return false
	}
	cores := a.pickLimitLocked(c.need, false, nil, now, demandHolders)
	if cores == nil {
		return false
	}
	c.e.coreRule = rule
	a.giveLocked(c.e, cores)
	return true
}

func (a *Agent) coresByUseOff() bool {
	_, err := os.Lstat(filepath.Join(a.Dir, "cores-by-use-off"))
	return !os.IsNotExist(err)
}
