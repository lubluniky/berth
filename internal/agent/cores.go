package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A box books memory and disk for its whole life. Cores are another matter: receiving files
// and waiting for the next command need next to none. So a box whose client knows how to
// wait for them (BoxRequest.LateCores) is made without any, set aside with all others on one
// core's worth of time. Its commands stand in a queue of their own, and cores are handed out
// right before each of them.
//
// Everything here is decided under the agent's lock and carried out without it: a change of
// cores means writing to the kernel. While that goes on the box is marked as moving, and its
// cores belong to nobody else. They are free again only when the kernel has confirmed that
// the box is set aside, or when nothing of the box runs any more.
//
// A box of an older client, and every box of a guest server, has its cores from the start
// and keeps them. For the queue it is a box that always has cores at hand.

const (
	// headStart is what an urgent task gets. It is no way to starve the others: after five
	// minutes nobody new can get in front of them any more.
	headStart = 5 * time.Minute
	// frontStart is for one that somebody has put in front by name: nobody waits for so long.
	frontStart = 24 * time.Hour
	maxQueued  = 20               // commands that wait in one box
	execWait   = 30 * time.Minute // for clients that do not say how long they can wait
	// promiseFor is how long cores are counted as promised to a task that has its box ready
	// and has not sent its command. A box that is made to stay is promised nothing.
	promiseFor = 10 * time.Minute
	// waitSlack is for the moment that it takes to get cores back from an idle box.
	waitSlack  = 3 * time.Second
	parkTries  = 3
	parkPause  = 2 * time.Second
	stillThere = 5 * time.Second // a waiting client asks every two

	// How many cores, and how much of the memory, may be booked by boxes that come when all
	// cores are promised already. Without them cores would stand idle while the next task
	// sends its files; too many would take the memory from tasks that could run.
	extraCores = 100 // percent of the cores
	extraMem   = 50  // percent of the memory
)

// hands is what a box has to do with cores.
type hands struct {
	weight int   // last confirmed cpu.weight while the box has cores
	late   bool  // they come with a command and go when others need them
	keeps  bool  // once there, they stay until the box is gone
	own    bool  // nobody else is let onto them
	urgent bool  //
	front  bool  // it was put in front while it waited for room: this goes to its first command
	cores  []int // they are counted as its own whether or not a command runs, see share.go
	leaves []int // it may still be on these too, see spreadLocked
	aims   []int // cores that are being cleared for it, see clearLocked
	moving bool  // the kernel is being told; one change at a time

	whole    bool  // one thread per physical core
	siblings []int // reserved but not visible to the command

	// unsure is set when that has failed: until it works nothing starts here.
	unsure   bool
	fails    int
	again    time.Time    // when to try next
	queue    []*execState // commands that have not started, in their order
	asked    time.Time    // when its client first wanted room
	roomWait time.Duration
	readyAt  time.Time
	idleAt   time.Time // when its last command ended
	left     int       // processes that went on after a command, as last told
}

// inLine is what a command has to do with the queue.
type inLine struct {
	brief    bool   // eligible for bounded backfill; unknown after adoption
	coreRule string // recorded at the grant, unknown across agent replacement

	width   weightWindow
	short   bool // three recent runs of this command were short
	ctx     context.Context
	queued  time.Time
	until   time.Time // it is taken off when it has no cores by then
	front   bool      // before the urgent ones too, see Front
	own     bool      // its client renews it by name; an older one renews the box
	expires time.Time // how long that is good for
	entered time.Time // when it got its cores and began
	given   bool      // it brings new cores into the box, which the kernel does not know yet
}

// ahead says whether somebody has put this command before all others. A box may run many, and
// the next one stands in the queue like everybody.
func (e *execState) ahead() bool { return e.front || e.box.front && e.first() }

func (e *execState) urgent() bool { return e.box.urgent || e.ahead() }

func (e *execState) way() api.Way {
	h := &e.box.hands
	weight := 0
	if e.box.cur == e && !e.entered.IsZero() {
		weight = h.weight
	}
	return api.Way{CPUWeight: weight, Urgent: e.urgent(), Front: e.ahead(), OwnCores: h.own, HoldCores: h.keeps}
}

// way is that of the command which the box runs or waits with.
func (b *boxState) way() api.Way {
	switch {
	case b.cur != nil:
		return b.cur.way()
	case len(b.queue) > 0:
		return b.queue[0].way()
	}
	return api.Way{Urgent: b.urgent, OwnCores: b.own, HoldCores: b.keeps}
}

// patience is how long a command was ready to wait for its cores.
func (e *execState) patience() int64 { return int64(e.until.Sub(e.queued) / time.Second) }

func (b *boxState) canStart() bool {
	return !b.closing && b.State != "creating" && b.cur == nil && !b.moving && !b.unsure
}

// first says whether this is what the box was made for: then the time that its client has
// waited for room counts too.
func (e *execState) first() bool { return e.id == e.box.ID }

// place is where a command stands in the queue: the earlier, the better.
func (e *execState) place() time.Time {
	b, t := e.box, e.queued
	switch {
	case e.first() && !b.Keep:
		t = b.asked
	case e.first():
		t = t.Add(-b.roomWait) // the hours in which a kept box had nothing to do are no wait
	}
	return placeOf(t, e.urgent(), e.ahead())
}

// stood is the real time that it has been in a queue. The head start is not in it.
func (e *execState) stood(now time.Time) time.Duration {
	d := now.Sub(e.queued)
	if e.first() {
		d += e.box.roomWait
	}
	return d
}

// place is the same for a request that waits for room.
func (w *waiter) place() time.Time { return placeOf(w.first, w.ask.Urgent, w.front) }

func placeOf(first time.Time, urgent, front bool) time.Time {
	switch {
	case front:
		return first.Add(-frontStart)
	case urgent:
		return first.Add(-headStart)
	}
	return first
}

// Front puts one that waits before all others, the urgent ones too: a request for room by
// its ID, or a command that waits for cores by its ID or, the next of a box, by that of the
// box. From then on it counts as urgent, so that it need not wait until enough cores are
// idle. The commands of a box keep their order: those before it go first too.
func (a *Agent) Front(id string) *api.Fail {
	a.mu.Lock()
	defer a.mu.Unlock()
	if w := a.waiters[id]; w != nil {
		w.front = true
		ask := *w.ask
		ask.Urgent = true
		w.ask = &ask
		return nil // it asks again within seconds
	}
	name, _, _ := strings.Cut(id, ".")
	b, i := a.boxes[name], -1
	if b != nil && !b.closing {
		i = slices.IndexFunc(b.queue, func(e *execState) bool { return e.id == id })
		if i < 0 && id == name && len(b.queue) > 0 {
			i = 0
		}
	}
	if i < 0 {
		return api.Failf("not-found", "nothing waits here under %s", id)
	}
	for _, e := range b.queue[:i+1] {
		e.front = true
	}
	a.dispatchLocked()
	return nil
}

// promised counts the cores that the box uses or will soon want.
func (b *boxState) promised(now time.Time) int {
	switch {
	case b.isStopped():
		return 0
	case b.closing, !b.late:
		return b.booked()
	case b.cur != nil, len(b.queue) > 0, b.keeps && len(b.cores) > 0:
		return b.CPU
	case b.execs == 0 && b.Command != api.LongLived && (b.readyAt.IsZero() || now.Sub(b.readyAt) < promiseFor):
		return b.CPU
	}
	return 0
}

// wantsLocked is promised, but for a box that needs more than there will be. That one waits
// for somebody to remove a box, and takes nothing from the others meanwhile.
func (a *Agent) wantsLocked(b *boxState, ever int, now time.Time) int {
	if (len(b.cores) == 0 || b.whole && b.spare()) && !a.canClaimLocked(b.CPU, b.whole, ever) {
		return 0
	}
	n := b.promised(now)
	if n == 0 || !b.whole {
		return n
	}
	if len(b.cores) > 0 {
		return b.booked()
	}
	// Use the preferred groups until the exact cores are known.
	n = 0
	for _, g := range a.physical[:b.CPU] {
		n += len(g)
	}
	return n
}

func (a *Agent) promisedLocked(now time.Time) (n int) {
	ever := a.everLocked()
	for _, b := range a.boxes {
		n += a.wantsLocked(b, ever, now)
	}
	return
}

// spare says whether the box has cores that it can do without.
func (b *boxState) spare() bool {
	return b.late && !b.keeps && len(b.cores) > 0 && b.canStart()
}

// roomLocked is what there is for a box that can wait for its cores. When they are all
// promised, that is a share of what the others will not need at once.
func (a *Agent) roomLocked(r *api.BoxRequest, now time.Time, mem, full int) (int, int, int, bool) {
	left, empty := a.unpromisedCoresLocked(now)
	if r.CoresNow && r.Alone() {
		left = empty
		if a.wholeCores(r) {
			if a.wholeBlockedLocked(r.CPU) {
				return 0, mem, full, false
			}
			cores, rest := a.pickWholeLocked(r.CPU, nil, func(b *boxState) bool { return b.promised(now) == 0 })
			if cores == nil || left < r.CPU+len(rest) {
				left = 0
			}
		}
	}
	if r.CPU <= left || r.CoresNow {
		return max(0, left), mem, full, false
	}
	cores, room, ordinary := a.extraLocked(now, r.Urgent)
	return cores, min(mem, room), min(full, ordinary), true
}

// lastPlaceLocked keeps a younger task from filling the queue inside while
// an earlier --on client still polls for free cores. Only compare requests
// that could enter now. A box that can run right away never waits for this.
func (a *Agent) lastPlaceLocked(now, place time.Time, cpu, room int, space memoryRoom) bool {
	for _, w := range a.waiters {
		if w.Coming || !w.ask.Prefer || !w.ask.LateCores || now.Sub(w.last) > stillThere || !w.place().Before(place) ||
			w.CPU > room || w.CPU+cpu <= room || a.closedTo(w.Client, w.Agent) {
			continue
		}
		if a.waiterFitsLocked(w.ask, space) {
			return true
		}
	}
	return false
}

// extraLocked is how much more may come in while all cores are promised. It goes by what the
// boxes have and want now: who came in first may well be the last to get its cores. Outside,
// an urgent task could not get in front of anybody, so there is no limit to its cores.
func (a *Agent) extraLocked(now time.Time, urgent bool) (cores, mem, full int) {
	over := a.overLocked(now)
	cores, mem = a.Cfg.CPU*(100+a.extraCores)/100+over, a.Cfg.MemMB*a.extraMem/100
	full = mem
	enabled := a.pastEnabled()
	back := a.Cfg.CPU + over // cores that come back when commands end
	ever := a.everLocked()
	for _, b := range a.boxes {
		n := a.wantsLocked(b, ever, now)
		cores -= n
		if b.late && n > 0 && len(b.cores) == 0 {
			m, f := b.bookedMB()
			mem -= b.chargeMB(enabled, m, f)
			full -= m
		}
		if b.staysWith() {
			back -= n
		}
	}
	back = min(back, ever) // no box has more cores than there are
	if urgent {
		cores = back
	}
	return max(0, min(cores, back)), max(0, mem), max(0, full)
}

// staysWith says whether the cores of the box, once it has them, are gone until somebody
// removes it. That can be tomorrow.
func (b *boxState) staysWith() bool { return b.Keep && !b.closing && (b.keeps || !b.late) }

// everLocked is how many cores a command can hope for while nobody removes such a box. Who
// needs more waits, but holds up nobody.
func (a *Agent) everLocked() int {
	n := a.Cfg.CPU
	for _, b := range a.boxes {
		if b.staysWith() {
			n -= b.booked()
		}
	}
	return n
}

// bars are the oldest of those who have waited for so long, or were put in front, that nobody
// younger may come in.
type bars struct {
	whole           time.Time // only younger measurements have to wait for this one
	outside, inside time.Time // their places; zero when there is none
	id              string    // the one outside
}

func (a *Agent) barsLocked(now time.Time) (s bars) {
	ever := a.everLocked()
	s.whole = a.wholeTurnLocked(now, ever)
	for id, w := range a.waiters {
		if w.Coming { // it could not use the room yet
			continue
		}
		whole := a.wholeCores(w.ask)
		if whole && s.afterWhole(w.place()) {
			continue
		}
		if p := w.place(); a.canClaimLocked(w.CPU, whole, ever) && (w.front || now.Sub(w.first) > backfillFor) && now.Sub(w.last) <= waiterTTL && (s.id == "" || p.Before(s.outside)) {
			s.outside, s.id = p, id
		}
	}
	for _, b := range a.boxes {
		if !b.late || b.closing || b.cur != nil || len(b.queue) == 0 || !a.canClaimLocked(b.CPU, b.whole, ever) {
			continue
		}
		if b.whole && s.afterWhole(b.queue[0].place()) {
			continue
		}
		if e := b.queue[0]; (e.ahead() || e.stood(now) > backfillFor) && (s.inside.IsZero() || e.place().Before(s.inside)) {
			s.inside = e.place()
		}
	}
	return
}

func (s bars) afterWhole(place time.Time) bool {
	return !s.whole.IsZero() && s.whole.Before(place)
}

// stop says whether a request has to stay outside whatever room there is. A late one may pass
// those inside, because it stands in line behind them there. Reserve and the cores that are put
// by must agree on this, or cores wait for somebody who may not take them.
func (s *bars) stop(late bool, place time.Time) bool {
	return s.id != "" && s.outside.Before(place) || !late && !s.inside.IsZero() && s.inside.Before(place)
}

// busyLocked is how many cores are in use, or held by boxes that do not give them back. Free
// is what nobody has.
func (a *Agent) busyLocked(free int) int { return max(0, a.Cfg.CPU-free-a.spareLocked()) }

// Hear makes the agent listen for a moment before it takes tasks. After a restart it knows
// nobody who waits, and the first to knock would get the room of the one who came first.
func (a *Agent) Hear(d time.Duration) { a.hears = a.Now().Add(d) }

// handsFor is the start of a box that Reserve lets in.
func (a *Agent) handsFor(r *api.BoxRequest, late bool, first, now time.Time) hands {
	h := hands{whole: a.wholeCores(r), late: late, keeps: r.HoldCores, own: r.Alone(), urgent: r.Urgent, asked: first, roomWait: now.Sub(first)}
	if !late && h.whole {
		if a.wholeBlockedLocked(r.CPU) {
			return h
		}
		h.cores, h.siblings = a.pickWholeLocked(r.CPU, nil, nil)
	} else if !late {
		h.cores = a.pickLocked(r.CPU, h.own, nil, now)
	}
	return h
}

// queueLocked accepts a command. It may start at once.
func (a *Agent) queueLocked(e *execState) {
	b, now := e.box, a.Now()
	e.queued, e.until, e.expires = now, now.Add(execWait), now.Add(lease)
	before := len(b.queue)
	if e.req.Queue {
		e.own = true
		e.until = now.Add(time.Duration(min(max(e.req.WaitS, 0), int(keepMax/time.Second))) * time.Second)
		if b.cur == nil && before == 0 {
			e.until = e.until.Add(waitSlack)
		}
	}
	b.queue = append(b.queue, e)
	b.setExpires(now.Add(lease))
	a.dispatchLocked()
	if b.cur == e || !slices.Contains(b.queue, e) {
		return
	}
	switch {
	case b.cur != nil || before > 0:
		e.note("waiting for the command before this one in %s", b.ID)
	default:
		free, _, _, _ := a.freeLocked()
		n := a.beforeLocked(e)
		if b.whole && a.wholeBlockedLocked(b.CPU) {
			if a.reserveBlockedLocked(b.CPU, true) {
				e.note("waiting for %d physical cores, %d before it: held cores (--hold-cores) must be released to leave a quarter free", b.CPU, n)
			} else {
				e.note("waiting for %d physical cores, %d before it: concurrent measurements must leave a quarter free", b.CPU, n)
			}
			return
		}
		if n == 0 && !b.whole && free+a.spareLocked() >= b.CPU {
			return // they are on their way
		}
		e.note("waiting for %d cores, %d before it", b.CPU, n)
	}
}

// note puts a line of ours into the output of a command.
func (e *execState) note(format string, v ...any) {
	e.log.add(api.FrameNote, fmt.Appendf(nil, format+"\n", v...))
}

// warnLeft tells about processes that a command leaves behind in a box that stays. Its cores
// go to others while no command runs, and nothing here can tell a server that waits for
// requests from a job that needs them.
func (a *Agent) warnLeft(e *execState) {
	b, cg := e.box, a.RT.Cgroup(e.box.ID)
	n, news := 0, false
	for i := range 2 {
		a.mu.Lock()
		skip, told := !b.late || b.keeps || !b.Keep || b.closing || b.prep != nil || e.req.Prep || e.stop != "" || a.ending != "", b.left
		a.mu.Unlock()
		if skip || cg == "" {
			return
		}
		_, n = a.fs.pids(cg)
		n = max(0, n-1) // without the init of the box
		if news = n > told; !news {
			break
		}
		if i == 0 {
			time.Sleep(200 * time.Millisecond) // they may be about to end as well
		}
	}
	a.mu.Lock()
	b.left = n
	a.mu.Unlock()
	if news {
		e.note("processes that go on in %s: %d. They will share one core whenever others need its cores (berth up --hold-cores keeps them)", b.ID, n)
	}
}

// beforeLocked counts who gets cores before this command.
func (a *Agent) beforeLocked(e *execState) (n int) {
	ever := a.everLocked()
	for _, c := range a.claimsLocked(a.Now()) {
		if c.place.After(e.place()) || c.place.Equal(e.place()) && c.id >= e.id {
			continue
		}
		if c.whole {
			if !e.box.whole && (a.wholeBlockedLocked(c.need) || c.behind) {
				continue
			}
			if !a.canEverLocked(c.need, true, ever) {
				continue
			}
		}
		n++
	}
	return
}

// claim is somebody who wants cores: a command, or a client of the old kind that waits
// outside and must find them free when it asks again.
type claim struct {
	id     string
	place  time.Time
	need   int
	waited time.Duration
	e      *execState
	own    bool // it wants cores that nobody has
	whole  bool
	behind bool // waiting for an earlier measurement
}

// Only whole-core requests need defragmentation for an outside client.
func (c claim) mayClear(ever int) bool {
	if c.need > ever || c.e == nil && !c.whole {
		return false
	}
	return c.waited > backfillFor || c.e != nil && c.e.urgent()
}

// claimsLocked lists them, whose turn it is first. Only the first command of each box counts:
// the others wait for that one and not for cores.
func (a *Agent) claimsLocked(now time.Time) []claim {
	var l []claim
	for _, b := range a.boxes {
		if b.late && len(b.queue) > 0 && b.canStart() && !(b.keeps && len(b.cores) > 0) {
			e := b.queue[0]
			l = append(l, claim{e.id, e.place(), b.CPU, e.stood(now), e, b.own, b.whole, false})
		}
	}
	if len(l) == 0 && !a.anySpareLocked() && (len(a.physical) == 0 || len(a.waiters) == 0) {
		return nil // nobody to choose between
	}
	budget, files, disk := a.spaceLocked()
	space := budget.room(budget.free(), files, disk)
	bars := a.barsLocked(now)
	for id, w := range a.waiters {
		// Cores are put by only for one that would be let in with them. Those inside have
		// the memory that others wait for, and need cores to be done with it.
		if w.Coming || w.ask.LateCores || now.Sub(w.last) > stillThere || bars.stop(false, w.place()) || now.Before(a.hears) || a.closedTo(w.Client, w.Agent) {
			continue
		}
		if !a.waiterFitsLocked(w.ask, space) {
			continue
		}
		l = append(l, claim{id, w.place(), w.CPU, now.Sub(w.first), nil, w.ask.Alone(), a.wholeCores(w.ask), false})
	}
	slices.SortFunc(l, func(a, b claim) int { return cmp.Or(a.place.Compare(b.place), cmp.Compare(a.id, b.id)) })
	for i, c := range l {
		l[i].behind = c.whole && bars.afterWhole(c.place)
	}
	return l
}

func (a *Agent) anySpareLocked() bool {
	for _, b := range a.boxes {
		if b.spare() {
			return true
		}
	}
	return false
}

// dispatchLocked hands out cores. It is called after everything that can change who may
// start, and on every heartbeat, so that nothing can wait for a call that was forgotten.
func (a *Agent) dispatchLocked() {
	if a.ending != "" {
		return
	}
	now := a.Now()
	a.expireLocked(now)
	for _, b := range a.boxes {
		if b.unsure && !b.moving && !b.closing && !now.Before(b.again) {
			a.parkLocked(b)
		}
		// Who has cores for good waits for nobody, or a task that wants them all and the
		// box that has them would wait for each other.
		if len(b.queue) > 0 && b.canStart() && (!b.late || b.keeps && len(b.cores) > 0) {
			a.startLocked(b.queue[0])
		}
	}
	if a.strain != "" {
		return // the machine has no memory left: this is no time to begin more
	}
	claims := a.claimsLocked(now)
	if len(claims) == 0 {
		return
	}
	free, empty := a.coresLeftLocked(now)
	ever := a.everLocked()
	soon, putBy := 0, 0 // cores that are on their way back, and those kept for somebody outside
	var kept []int      // of putBy, those that must stay empty
	var spare []*boxState
	for _, b := range a.boxes {
		if b.moving && b.cur == nil && !b.closing {
			soon += b.booked()
		} else if b.spare() {
			spare = append(spare, b)
		}
	}
	// A box that has another command waiting gives its cores last.
	slices.SortFunc(spare, func(x, y *boxState) int {
		return cmp.Or(cmp.Compare(len(x.queue), len(y.queue)), x.idleAt.Compare(y.idleAt), cmp.Compare(x.ID, y.ID))
	})
	shared := a.busy != nil && a.Cfg.Class == "primary"
	off := shared && a.coresByUseOff()
	extra := shared && !off && a.canShareMoreLocked()
	for i, c := range claims {
		// Recheck after each grant, including reuse of an idle box.
		if c.whole && (a.wholeBlockedLocked(c.need) || c.behind) {
			if c.e != nil {
				b := c.e.box
				b.aims = nil
				if i := slices.Index(spare, b); i >= 0 {
					a.parkLocked(b)
					spare = slices.Delete(spare, i, i+1)
				}
			}
			continue
		}
		if c.e != nil && len(c.e.box.cores) > 0 {
			// It has cores from the command before. Unless somebody older has just got them.
			if i := slices.Index(spare, c.e.box); i >= 0 {
				spare = slices.Delete(spare, i, i+1)
				a.startLocked(c.e)
			}
			continue
		}
		idle := 0
		for _, b := range spare {
			idle += b.booked()
		}
		short, own := c.need-free, c.own
		rule := ""
		if shared && c.e != nil && !own && !c.whole && !c.e.urgent() {
			rule = "full"
			if off {
				rule = "off"
			} else if extra && short > soon+idle && putBy == 0 && a.shareMoreLocked(c, now, true) {
				free, empty = a.coresLeftLocked(now)
				continue
			}
		}
		if own {
			short = max(short, c.need-empty)
		}
		if c.whole {
			if !a.canEverLocked(c.need, true, ever) {
				continue
			}
			cores, rest := a.pickWholeLocked(c.need, kept, nil)
			if cores != nil && min(free, empty) >= c.need+len(rest) {
				if c.e != nil {
					c.e.box.siblings = rest
					a.giveLocked(c.e, cores)
					free, empty = a.coresLeftLocked(now)
					free, empty = free-putBy, empty-putBy
				} else {
					kept = append(kept, cores...)
					kept = append(kept, rest...)
					n := len(cores) + len(rest)
					putBy += n
					free, empty = free-n, empty-n
				}
				continue
			}
			// Fragmented logical CPUs do not add up to a physical core.
			short = max(short, 1)
		}
		if short > 0 && !own && c.e != nil && c.e.urgent() && a.busy != nil {
			// Even after the switch is set, earlier grants can have
			// filled every shared thread. Reserve one more seat for
			// urgent work regardless of how the others got theirs.
			if cores := a.pickLimitLocked(c.need, false, kept, now, urgentHolders); cores != nil {
				a.giveLocked(c.e, cores)
				free, empty = a.coresLeftLocked(now)
				free, empty = free-putBy, empty-putBy
				continue
			}
			back := func(b *boxState) bool { return b.moving && b.cur == nil && !b.closing || slices.Contains(spare, b) }
			if a.seatsLocked(back, urgentHolders)-len(kept) >= c.need {
				for _, b := range spare {
					a.parkLocked(b)
				}
				return // they are back in a moment, and are for this one
			}
		}
		switch {
		case short <= 0:
			// A client of the old kind takes them when it asks next, in two seconds at most.
			if c.e != nil {
				cores := a.pickLocked(c.need, own, kept, now)
				if cores == nil {
					// Too many are with boxes that share none, or are being cleared. One that
					// an idle box still has may be all that is missing.
					if len(spare) > 0 {
						a.parkLocked(spare[0])
						spare = spare[1:]
					}
					continue
				}
				c.e.coreRule = rule
				a.giveLocked(c.e, cores)
				if a.busy != nil {
					free, empty = a.coresLeftLocked(now)
					free, empty = free-putBy, empty-putBy
					continue
				}
			} else {
				putBy += c.need
				if own {
					kept = append(kept, a.pickLocked(c.need, true, kept, now)...)
				}
			}
			free, empty = free-c.need, empty-c.need
		case (a.busy != nil || c.whole) && own && c.mayClear(ever):
			// Empty cores hardly ever come by themselves where cores are shared. Some are
			// cleared for it, and the others go on being handed out.
			var l []int
			if c.e != nil {
				l = a.clearLocked(c.e.box, kept, now)
			} else {
				// An older client waits outside and retries Reserve. It needs
				// the same defragmentation even when nobody waits inside.
				l = a.clearWholeLocked(&boxState{Box: api.Box{CPU: c.need}}, kept, now)
			}
			n, _, _ := a.holdersLocked()
			for _, i := range l {
				if n[i] == 0 {
					putBy++
					free, empty = free-1, empty-1
				}
			}
			kept = append(kept, l...)
			for i := len(spare) - 1; i >= 0; i-- {
				b := spare[i]
				// Idle exclusive boxes cannot be targets. Return their cores
				// when they leave too few pairs even to start clearing.
				releaseOwn := c.whole && len(l) == 0 && b.own
				if releaseOwn || slices.ContainsFunc(b.cores, func(c int) bool { return slices.Contains(l, c) }) {
					a.parkLocked(b)
					spare = slices.Delete(spare, i, i+1)
				}
			}
		case a.busy != nil && c.waited > backfillFor && c.need <= ever:
			// Only the bounded allowance for known short runs can cross
			// this barrier. Keep the order of every other claim.
			if extra && putBy == 0 && soon+idle == 0 {
				for _, next := range claims[i+1:] {
					a.shareMoreLocked(next, now, false)
				}
			}
			// What others give back may be shared, and is no promise that this one starts.
			for _, b := range spare {
				a.parkLocked(b)
			}
			return
		case short <= soon+idle:
			for soon < short {
				soon += spare[0].booked()
				a.parkLocked(spare[0])
				spare = spare[1:]
			}
			soon, free = soon-short, 0
		case c.waited > backfillFor && c.need <= ever:
			// Smaller ones have passed it for long enough. From here on everything that
			// becomes free is for this one.
			for _, b := range spare {
				a.parkLocked(b)
			}
			return
		}
	}
}

// giveLocked starts a command with new cores.
func (a *Agent) giveLocked(e *execState, cores []int) {
	b := e.box
	b.cores, b.CPUs, b.moving, b.aims, e.given = cores, coreList(cores), true, nil, true
	a.startLocked(e)
}

// startLocked makes a command the one that runs.
func (a *Agent) startLocked(e *execState) {
	b := e.box
	b.queue = b.queue[1:]
	b.cur, b.last, b.State, b.Command = e, e.id, "running", cut(api.ShownCommand(e.req.Command), 2000)
	b.layer, b.full, b.noCache = false, false, false
	b.StartedMS = a.Now().UnixMilli()
	e.pass = newPass(&a.gate)
	go a.run(e.ctx, e)
}

// enter gives the box the cores of the command and starts its clock. It says no, and ends the
// command, when something has happened meanwhile and nothing may start any more.
func (a *Agent) enter(e *execState) bool {
	b := e.box
	var err error
	if e.given {
		err = a.RT.SetCores(b.ID, b.cores) // nobody else changes them while the box is moving
	}
	weight := b.weight
	if b.late && err == nil {
		if e.given {
			weight = normalWeight
		}
		want := e.cpuWeight(0, a.weightsOff())
		if want != weight {
			if werr := a.RT.SetWeight(b.ID, want); werr != nil {
				log.Printf("%s: cpu weight: %v", b.ID, werr)
			} else {
				weight = want
			}
		}
	}
	base := a.RT.Usage(b.ID)
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.Now()
	if e.given {
		b.moving = false
	}
	b.weight = weight
	if e.given && err == nil {
		b.leaves = nil
	}
	if err != nil {
		log.Printf("%s: cores %s: %v", b.ID, b.CPUs, err)
		b.unsure = true
		e.stopLocked("lost", "the server could not give it its cores")
	}
	if a.ending != "" {
		e.stopLocked("lost", a.ending)
	}
	code := 0
	if e.stop == "" && now.After(e.until) { // the kernel has taken its time
		e.stop, e.reason, code = "stopped", e.inVain(now), api.ExitNoRoom
	}
	if e.stop == "" {
		b.StartedMS, e.started, e.entered, e.base = now.UnixMilli(), now, now, base
		if b.late && e.urgent() {
			// The existing entry sample starts this command's first interval.
			b.usage, b.sampled = base, now
			if base.CPUSeconds == 0 {
				// Without a baseline the next cumulative reading may include
				// all earlier commands in this box. Start the interval there.
				b.sampled = time.Time{}
			}
			e.width.previous = 1
		}
		e.waited.CoresWaitMS = now.Sub(e.queued).Milliseconds()
		if d := now.Sub(e.queued); d > waitSlack {
			e.note("started after %s, on cores %s", d.Round(time.Second), b.CPUs)
		}
		return true
	}
	b.cur, b.idleAt = nil, now
	if b.prep == nil {
		b.StartedMS = 0
	}
	if !b.closing {
		if b.prep == nil {
			b.State = "idle"
		}
		b.setExpires(now.Add(b.hold))
		if e.given && !b.unsure {
			a.parkLocked(b) // no command has run with them
		}
	}
	a.endLocked(e, e.stop, code, e.reason)
	a.dispatchLocked()
	return false
}

// endLocked is the end of a command that has never run.
func (a *Agent) endLocked(e *execState, result string, code int, reason string) {
	b, now := e.box, a.Now()
	if result == "ok" {
		result = "stopped" // its box was given up as done with
	}
	e.cancel()
	if in := api.StdinFile(e.req.Command); in != "" && !b.closing && a.ending == "" {
		// It would have removed its input itself, and its client may be gone.
		a.step(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if code, err := a.RT.Exec(ctx, b.ID, ExecSpec{Args: []string{"box-exec", "rm -f '" + in + "'"}}); code != 0 || err != nil {
				log.Printf("%s: the input of %s is left: exit %d, %v", b.ID, e.id, code, err)
			}
		})
	}
	e.waited.CoresWaitMS = now.Sub(e.queued).Milliseconds()
	d := api.Done{ID: e.id, Machine: a.Cfg.Name, Agent: b.Agent, Client: b.Client, Project: b.Project, Command: cut(api.ShownCommand(e.req.Command), 2000),
		Result: result, Reason: reason, ExitCode: cmp.Or(code, exitOf(result)), CPU: b.CPU, MemoryGrowth: b.MemoryGrowth, MemMB: b.spec.limitMB(), Files: b.Files,
		StartedMS: now.UnixMilli(), FinishedMS: now.UnixMilli(), Pattern: e.pattern, Advice: e.advice, Waited: e.waited, Way: e.way(), PatienceS: e.patience()}
	a.addHistoryLocked(d)
	e.finish(&d)
}

// finish tells everybody who follows the command how it ended.
func (e *execState) finish(d *api.Done) {
	hideRecordFields(d)
	j, _ := json.Marshal(d)
	e.log.finish(j)
	e.done = d
	close(e.finished)
}

// exitOf is the exit code of a command that did not end by itself.
func exitOf(result string) int {
	switch result {
	case "timeout":
		return 124
	case "stopped":
		return 130
	}
	return 125
}

// dropLocked takes a command off the queue.
func (a *Agent) dropLocked(e *execState, result string, code int, reason string) {
	b := e.box
	i := slices.Index(b.queue, e)
	if i < 0 {
		return
	}
	b.queue = slices.Delete(b.queue, i, i+1)
	if b.cur == nil && len(b.queue) == 0 && !b.closing {
		b.setExpires(a.Now().Add(b.hold))
	}
	a.endLocked(e, result, code, reason)
}

func (a *Agent) dropAllLocked(b *boxState, result, reason string) {
	for len(b.queue) > 0 {
		a.dropLocked(b.queue[0], result, 0, reason)
	}
}

// silentLocked forgets the clients that have not asked for a while, or they would hold up
// others. One that comes back says by itself how long it has waited.
func (a *Agent) silentLocked(now time.Time) {
	for id, w := range a.waiters {
		if now.Sub(w.last) > waiterTTL && w.sending == 0 {
			a.leaveLocked(id, api.LeftSilent)
		}
	}
}

const nobodyAsks = "nobody renewed the lease"

// inVain says why a command ends that has waited to the end of its time.
func (e *execState) inVain(now time.Time) string {
	waited := now.Sub(e.queued).Round(time.Second)
	if c := e.box.cur; c != nil && c != e {
		return fmt.Sprintf("it did not start: it waited %s for the command before it", waited)
	}
	return fmt.Sprintf("it did not start: it waited %s for %d cores and did not get them", waited, e.box.CPU)
}

// expireLocked takes off the queue what nobody waits for any more.
func (a *Agent) expireLocked(now time.Time) {
	for _, b := range a.boxes {
		for _, e := range slices.Clone(b.queue) {
			switch {
			case now.After(e.expires):
				a.dropLocked(e, "client-lost", 0, nobodyAsks)
			case !now.Before(e.until):
				a.dropLocked(e, "stopped", api.ExitNoRoom, e.inVain(now))
			}
		}
	}
}

// parkLocked takes the cores of an idle box back. They are free when the kernel says so.
func (a *Agent) parkLocked(b *boxState) {
	b.moving = true
	a.step(func() {
		err := a.RT.SetCores(b.ID, nil)
		a.mu.Lock()
		defer a.mu.Unlock()
		b.moving = false
		if err == nil {
			b.weight = 0
			b.cores, b.leaves, b.CPUs, b.unsure, b.fails = nil, nil, "", false, 0
			b.siblings = nil
		} else if !b.closing {
			b.unsure, b.again = true, a.Now().Add(parkPause)
			log.Printf("%s: giving back cores %s: %v", b.ID, b.CPUs, err)
			if b.fails++; b.fails >= parkTries {
				// It may still run on them, so only its end makes them free.
				a.closeSoon(b.ID, "lost", "the server could not take its cores back")
			}
		}
		a.dispatchLocked()
	})
}

// abandonLocked ends a command that runs and whose client is gone.
func (a *Agent) abandonLocked(e *execState) {
	if e.livesOnLocked(a.Now()) {
		return
	}
	why := nobodyAsks
	if e.req.Survive {
		why = "nobody came back for it within an hour"
	}
	e.stopLocked("client-lost", why)
	e.cancel()
}

// abandonBoxLocked does so with all commands of a kept box. The box stays for its idle time.
func (a *Agent) abandonBoxLocked(b *boxState) {
	a.dropAllLocked(b, "client-lost", nobodyAsks)
	if b.cur != nil {
		a.abandonLocked(b.cur)
	}
}

// RenewExec keeps one command alive, and the box for its sake. Whoever has another command
// in the same box does not keep this one. Without a name it is an older client, which has no
// other way to speak for its command.
func (a *Agent) RenewExec(id, exec, holder string, hold time.Duration) (*api.Box, *api.Fail) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if b := a.boxes[id]; b != nil && !b.closing {
		if b.strangerLocked(exec, holder) {
			return nil, tookOver(id)
		}
		for _, e := range append(slices.Clone(b.queue), b.cur) {
			if e != nil && exec == "" && !e.own {
				e.expires = a.Now().Add(lease)
			}
			if e != nil && e.id == exec {
				e.own, e.expires = true, a.Now().Add(lease)
				b.heardLocked(exec)
			}
		}
	}
	return a.renewLocked(id, hold)
}

// Cancel ends one command and leaves the box. When it returns without an error the command
// does not run and never will.
func (a *Agent) Cancel(ctx context.Context, id, exec, holder, peer string) *api.Fail {
	why := "stopped from " + peer
	a.mu.Lock()
	b := a.boxes[id]
	if b == nil || b.closing {
		a.mu.Unlock()
		return api.Failf("not-found", "%s is gone", id)
	}
	if b.strangerLocked(exec, holder) {
		a.mu.Unlock()
		return tookOver(id)
	}
	for _, e := range b.queue {
		if e.id == exec {
			a.dropLocked(e, "stopped", 0, why)
			a.dispatchLocked()
			a.mu.Unlock()
			return nil
		}
	}
	e := b.cur
	if e == nil || e.id != exec {
		known := a.logs[exec] != nil
		a.mu.Unlock()
		if !known {
			return api.Failf("not-found", "%s is not here: it finished, expired or never existed", exec)
		}
		return nil // it has ended
	}
	e.stopLocked("stopped", why)
	e.cancel()
	a.mu.Unlock()
	select {
	case <-e.finished:
		return nil
	case <-ctx.Done():
		return api.Failf("internal", "%s does not end", exec)
	}
}

// spareLocked counts the cores that idle boxes have and give back when asked.
func (a *Agent) spareLocked() (n int) {
	for _, b := range a.boxes {
		if b.spare() || b.moving && b.cur == nil && !b.isStopped() {
			n += b.booked()
		}
	}
	return
}

// waitingLocked lists the commands that wait, for the status and the record.
func (a *Agent) waitingLocked() (l []api.Waiter) {
	for _, b := range a.boxes {
		for _, e := range b.queue {
			l = append(l, api.Waiter{RequestID: e.id, Agent: b.Agent, Client: b.Client, Project: b.Project, Command: cut(api.ShownCommand(e.req.Command), 2000),
				CPU: b.CPU, MemMB: b.MemMB, SinceMS: e.queued.UnixMilli(), Machines: []string{a.Cfg.Name}, Box: b.ID})
		}
	}
	return
}

// features tells clients what they may ask for.
func (a *Agent) features() []string {
	if a.Cfg.Class == "guest" {
		return append([]string{api.OneAgent, api.ExecQueue, api.Front}, a.canSwap()...)
	}
	l := append([]string{api.LateCores, api.OneAgent, api.ExecQueue, api.Front}, a.canSwap()...)
	if a.canSurvive() {
		l = append(l, api.Survive)
	}
	return l
}

// Belongs says whether a task is one of those that a drained server is kept for.
func Belongs(agent, only string) bool {
	return only != "" && (agent == only || strings.HasPrefix(agent, only+"-"))
}

// drainExceptLocked is the part of DrainFor that is in the state.
func (a *Agent) drainExceptLocked(only string) *api.Fail {
	was := a.persist
	a.persist.Drain, a.persist.OnlyFor = true, only
	if err := a.saveLocked(); err != nil {
		a.persist.Drain, a.persist.OnlyFor = was.Drain, was.OnlyFor
		return api.Failf("internal", "it cannot be written down: %v", err)
	}
	return nil
}

// closedTo says whether the server is out of work for the tasks of this name from this machine.
func (a *Agent) closedTo(client, agent string) bool {
	return a.persist.Drain && !(Belongs(agent, a.persist.OnlyFor) && a.keptFor(a.persist.OnlyFor, client))
}

func (a *Agent) onlyForLocked() *api.OnlyFor {
	if !a.persist.Drain || a.persist.OnlyFor == "" {
		return nil
	}
	o := &api.OnlyFor{Agent: a.persist.OnlyFor}
	for _, b := range a.boxes {
		if !b.isStopped() && !(Belongs(b.Agent, o.Agent) && a.keptFor(o.Agent, b.peer)) {
			o.Others++
		}
	}
	return o
}
