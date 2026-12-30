package client

import (
	"cmp"
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// The files of a task go to a server before the task has a place there. So while they travel it
// keeps neither cores nor memory from others, only its turn. They lie where the pieces of all
// trees lie (see sendTrees), within the limits of that store, and if there is never any room
// they are forgotten like all that nobody asks for.
//
// A server that has the files already, or lacks less than minFirst of them, is asked for room as
// it always was. So is one that is older, that has no room for the files, or that does not keep
// trees now: they travel while the box waits, as before.
//
// All this only saves time. With the first answer to a request for a box that is lost, and when
// the time to wait is over, it ends for this task, and acquire goes on as if it had never been:
// see turnOff.

// minFirst is how much has to be missing for that. Less is there before anybody could use the
// room.
const minFirst = 4 << 20

// Tests have times of their own.
var (
	// moveAfter is how long a task waits where its files are while another server has room, but no
	// cores just now either. That one has to get all of them too. One that has cores gets them at
	// once.
	moveAfter = 30 * time.Second
	// moveSoon is how long the server they are on their way to may be without cores before they go
	// to one that has some. Cores come and go, and what has arrived does not travel along.
	moveSoon = 5 * time.Second
	// askAgain is how long to believe that another server does not have them.
	askAgain = time.Minute
	// stayFresh is how often a server hears that the files are still needed. What nobody has asked
	// for in an hour may go.
	stayFresh = 10 * time.Minute
	// peekFor is how long a round waits for the answers whether they are there.
	peekFor = 3 * time.Second
)

// early follows them. Only acquire uses it, and what runs beside tells it by news.
type early struct {
	r     *runner
	news  chan arrival
	there map[string]time.Time // servers that had them then
	no    map[string]int       // how often sending them there has failed; from tooOften on the box comes first
	asked map[string]time.Time // servers that did not have them then, or did not say
	jobs  map[string]*sendJob
	gotAt time.Time // when the last server got them all

	// Of this round: who has room and waits for the files, who has none, and whether some server
	// that has the files has us in its queue.
	offers, others []candidate
	stands         bool
	apart          []candidate // those that were not asked in this round as they would be without all this

	can bool // some server takes files before the task
	off bool // no more of this for the task

	free bool          // when it was last counted there was room where they go
	sent time.Duration // for so long: that is no waiting for room

	// The server that has said that it has room, since when, and what sent was then. Without all
	// this the task would have had its box there.
	roomOn   string
	roomAt   time.Time
	roomSent time.Duration
}

type sendJob struct {
	stop context.CancelFunc
	drop chan struct{} // closed when nobody wants to hear how it ends
	end  chan struct{}
	send bool      // else it only looks
	lost time.Time // since when the server gives no useful answer
	slow time.Time // since when it has no cores for us

	moves meter         // while they travel, and not while it stands in line for that
	seen  time.Duration // so much of it has been counted
}

// meter is the time in which something went on. It may be used from anywhere.
type meter struct {
	mu    sync.Mutex
	since time.Time // zero: it does not
	still time.Time // and then since when, zero: it has not begun
	sum   time.Duration
}

func (m *meter) set(on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if now := time.Now(); !on && !m.since.IsZero() {
		m.sum, m.since, m.still = m.sum+now.Sub(m.since), time.Time{}, now
	} else if on && m.since.IsZero() {
		m.since = now
	}
}

// read says for how long in all, and for how long it has stood still by now.
func (m *meter) read() (sum, still time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case !m.since.IsZero():
		return m.sum + time.Since(m.since), 0
	case !m.still.IsZero():
		return m.sum, time.Since(m.still)
	}
	return m.sum, 0
}

type arrival struct {
	server        string
	job           *sendJob
	missing, sent int64
	at            time.Time // when that was
	took          time.Duration
	err           error
}

const tooOften = 3

// inLine is after how long without an answer the files stand in line for the link. A server that
// lets them pass says so at once, and that takes no longer than the way there and back.
const inLine = time.Second

func (e *early) begin(r *runner) {
	if e.r == nil {
		*e = early{r: r, there: map[string]time.Time{}, no: map[string]int{}}
	}
	e.news, e.jobs, e.asked, e.sent, e.free, e.roomOn = make(chan arrival, 100), map[string]*sendJob{}, map[string]time.Time{}, 0, false, ""
	o := r.o
	e.off = e.off || o.snapshot == nil || o.treesKey == "" || os.Getenv("BERTH_SEND_ALL") != "" || o.Wait <= 0 || r.atOnce() || len(o.pieces) > maxPieces || o.pieceBytes() < minFirst
}

// on is false for a task, or a fleet, that has nothing to do with all this.
func (e *early) on() bool { return e.can && !e.off }

// turnOff ends it for good. lost is when the request began whose answer is lost, or zero. Then
// the task has the time that it would have had: from the word that there is room to that request
// it has not waited for any.
func (e *early) turnOff(lost time.Time) {
	if e.off {
		return
	}
	e.stop()
	if e.off = true; !lost.IsZero() && e.roomOn != "" {
		e.sent = max(e.sent, e.roomSent+lost.Sub(e.roomAt))
	}
}

// stop ends all that is under way: the task has its place, or gives up.
func (e *early) stop() {
	for _, j := range e.jobs {
		j.stop()
	}
	for n := range e.jobs {
		e.forget(n)
	}
	e.count()
	e.free = false
}

// forget ends one of it for good. However many there are, none waits for somebody to listen.
func (e *early) forget(n string) {
	j := e.jobs[n]
	j.stop()
	close(j.drop)
	<-j.end // it reads the tree
	delete(e.jobs, n)
}

// coming says whether the files have to go there first. With no time to wait the box does, for
// up as well: until they are there somebody else could have the room.
func (e *early) coming(c candidate) bool {
	n := c.c.Server.Name
	return e.on() && slices.Contains(c.can, api.FilesFirst) && e.there[n].IsZero() && e.no[n] < tooOften
}

// sending is where they go now.
func (e *early) sending() (string, *sendJob) {
	for n, j := range e.jobs {
		if j.send && e.there[n].IsZero() {
			return n, j
		}
	}
	return "", nil
}

// count adds up the time in which nothing but the files was missing. That ends when they are
// there, however late we hear of it. To stand in line for the link is waiting like any other.
func (e *early) count() {
	if _, j := e.sending(); j != nil {
		sum, _ := j.moves.read()
		if e.free {
			e.sent += sum - j.seen
		}
		j.seen = sum
	}
}

// going says that they are on their way to a server that has room, or have just arrived.
func (e *early) going() bool {
	_, j := e.sending()
	if j == nil || !e.free {
		return false
	}
	_, still := j.moves.read()
	return still < inLine || j.ended()
}

func (j *sendJob) ended() bool {
	select {
	case <-j.end:
		return true
	default:
		return false
	}
}

func (e *early) round(l []candidate) {
	e.offers, e.others, e.stands, e.apart = nil, nil, false, nil
	e.can = e.can || slices.ContainsFunc(l, func(c candidate) bool { return slices.Contains(c.can, api.FilesFirst) })
}

// giveUp is called when the time to wait is over. True means that there is one more round, and
// that is one without all this.
func (e *early) giveUp() bool {
	again := e.on()
	e.turnOff(time.Time{})
	return again
}

// order puts those first that have the files, and then the one that gets them. But only among
// equals: cores now come before a queue for them, and a main server before a spare one.
func (e *early) order(l []candidate) []candidate {
	for i := range l {
		l[i].nr = i
	}
	if l = slices.Clone(l); !e.on() {
		return l
	}
	at, _ := e.sending()
	rank := func(c candidate) int {
		switch n := c.c.Server.Name; {
		case !e.there[n].IsZero():
			return 0
		case n == at:
			return 1
		}
		return 2
	}
	for rest := l; len(rest) > 0; {
		n := 1
		for n < len(rest) && rest[n].atOnce() == rest[0].atOnce() && rest[n].guest == rest[0].guest {
			n++
		}
		slices.SortStableFunc(rest[:n], func(a, b candidate) int { return cmp.Compare(rank(a), rank(b)) })
		rest = rest[n:]
	}
	return l
}

// rest is who is still to be asked in the round in which all this has ended: in the order that
// it would have had, and with those that were left out or asked for something else. lost is the
// one that has just been asked.
func (e *early) rest(lost candidate, l []candidate) []candidate {
	l = append(slices.DeleteFunc(e.apart, func(c candidate) bool { return c.nr == lost.nr }), l...)
	e.apart = nil
	slices.SortStableFunc(l, func(a, b candidate) int { return cmp.Compare(a.nr, b.nr) })
	return l
}

// offered hears of a server that has room and waits for the files. It says whether to ask no
// others in this round.
func (e *early) offered(c candidate) bool {
	e.offers, e.apart = append(e.offers, c), append(e.apart, c)
	if e.roomOn == "" {
		e.roomOn, e.roomAt, e.roomSent = c.c.Server.Name, time.Now(), e.sent
	}
	at, _ := e.sending()
	return !c.atOnce() && (at == c.c.Server.Name || at == "" && !e.stands)
}

// fast finds the server that has cores now and only waits for the files, or nil.
func (e *early) fast() *candidate {
	if i := slices.IndexFunc(e.offers, candidate.atOnce); i >= 0 {
		return &e.offers[i]
	}
	return nil
}

// hold says what to do with a server that comes after one which has cores now and waits for the
// files. To take a box without cores would tie the task to a queue while it could soon run
// elsewhere. So one that has the files, or gets them, is asked only for cores, and keeps a place
// for us. So is, once, one that may have them from an earlier task. The others are left out, and
// so is a spare server behind a main one, whatever it has.
func (e *early) hold(c candidate) (only, skip bool) {
	n := c.c.Server.Name
	at, _ := e.sending()
	fast := e.fast()
	if fast == nil || !e.on() {
		return false, false
	}
	defer func() {
		if only || skip {
			e.apart = append(e.apart, c)
		}
	}()
	switch {
	case c.guest && !fast.guest:
		return false, true
	case slices.ContainsFunc(e.offers, func(o candidate) bool { return o.c == c.c }):
		return false, true
	case !e.there[n].IsZero() || n == at:
	case e.asked[n].IsZero() && e.jobs[n] == nil && e.no[n] == 0 && e.coming(c): // it may have them from before
	default:
		return false, true
	}
	return !c.atOnce(), false
}

func (e *early) full(c candidate, coming bool) {
	if c.c.Server.Name == e.roomOn {
		e.roomOn = "" // from here on it waits as any other would
	}
	if !coming {
		e.stands = e.stands || !e.there[c.c.Server.Name].IsZero()
	} else if !slices.ContainsFunc(e.others, func(o candidate) bool { return o.c == c.c }) {
		e.others = append(e.others, c)
	}
}

// act decides at the end of a round where the files go. True means that some server has them
// now, and can be asked for room at once.
func (e *early) act(ctx context.Context) bool {
	if !e.on() {
		return false
	}
	e.count()
	e.free = false
	now := time.Now()
	all := slices.Concat(e.offers, e.others)
	is := func(l []candidate, n string) bool {
		return slices.ContainsFunc(l, func(c candidate) bool { return c.c.Server.Name == n })
	}
	// Most trees are known. To ask is cheap, and to know it early keeps our place in the queue.
	looking := 0
	for _, c := range all {
		n := c.c.Server.Name
		if at := e.asked[n]; e.jobs[n] == nil && (at.IsZero() || is(e.offers, n) && now.Sub(at) > askAgain) {
			e.start(ctx, c.c, false)
			looking++
		}
	}
	for limit := time.After(peekFor); looking > 0; {
		select {
		case x := <-e.news:
			if !x.job.send {
				looking--
			}
			if e.hear(x) {
				return true
			}
		case <-limit:
			looking = 0
		case <-ctx.Done():
			return false
		}
	}
	for n, at := range e.there {
		if c := e.r.conns[n]; c != nil && e.jobs[n] == nil && now.Sub(at) > stayFresh {
			e.start(ctx, c, true) // it brings what has gone since, and the place in the queue stays
		}
	}
	fast := e.fast()
	at, job := e.sending()
	if job != nil {
		if slices.ContainsFunc(e.offers, func(c candidate) bool { return c.atOnce() && c.c.Server.Name == at }) {
			job.slow = time.Time{}
		} else if job.slow.IsZero() {
			job.slow = now
		}
		if fast != nil && !job.slow.IsZero() && e.no[fast.c.Server.Name] < tooOften {
			if now.Sub(job.slow) >= moveSoon {
				e.forget(at)
				at, job = "", nil
			}
		}
	}
	if fast != nil {
		all = slices.Concat([]candidate{*fast}, all)
	}
	if job != nil {
		switch {
		case is(all, at):
			job.lost = time.Time{}
		case job.lost.IsZero():
			job.lost = now
		case now.Sub(job.lost) >= moveAfter && len(all) > 0:
			job.stop() // its end comes as news
		}
	} else if len(all) > 0 && e.no[all[0].c.Server.Name] < tooOften &&
		(!e.stands || fast != nil || len(e.offers) > 0 && now.Sub(e.gotAt) >= moveAfter) {
		c := all[0].c
		at = c.Server.Name
		if e.jobs[at] != nil {
			e.forget(at) // the look has taken too long, and whoever sends asks the same first
		}
		if !e.r.o.Quiet {
			note("sending the files to %s first: until they are there the task takes no cores and no memory", at)
		}
		e.start(ctx, c, true)
	}
	e.free = at != "" && is(e.offers, at)
	return false
}

// start looks whether the files are there, and with send brings those that are not.
func (e *early) start(ctx context.Context, c *Conn, send bool) {
	ctx, stop := context.WithCancel(ctx)
	j := &sendJob{stop: stop, drop: make(chan struct{}), end: make(chan struct{}), send: send}
	n, o, to, news, at := c.Server.Name, e.r.o, "request="+e.r.reqID, e.news, time.Now()
	e.jobs[n] = j
	j.moves.set(send) // the questions before it belong to it
	go func() {
		defer close(j.end)
		defer stop()
		x := arrival{server: n, job: j}
		if send {
			_, x.missing, x.sent, x.err = o.bring(ctx, c, to, j.moves.set)
		} else {
			x.missing, x.err = o.lacks(ctx, c, to)
		}
		x.at, x.took = time.Now(), time.Since(at)
		j.moves.set(false)
		select {
		case news <- x:
		case <-j.drop:
		}
	}()
}

// hear takes in what has become of them. True means that they are all there, which is new.
func (e *early) hear(x arrival) bool {
	n := x.server
	if e.jobs[n] != x.job {
		return false
	}
	if _, j := e.sending(); j == x.job { // what comes now is waiting again
		e.count()
		e.free = false
	}
	delete(e.jobs, n)
	known := !e.there[n].IsZero()
	switch {
	case x.err == nil && x.missing < minFirst:
		e.there[n], e.no[n] = time.Now(), 0
		if !known {
			e.gotAt = x.at
		}
		if x.job.send && !known && !e.r.o.Quiet && x.sent > 0 {
			note("sent %s to %s in %s", human(x.sent), n, x.took.Round(100*time.Millisecond))
		}
		return !known
	case errors.Is(x.err, context.Canceled):
	case x.err == nil && !x.job.send:
		e.asked[n] = time.Now()
	case x.err == nil || api.CodeOf(x.err) == "unsupported": // it cannot keep them
		delete(e.there, n)
		e.no[n] = tooOften
		return true // the box comes first there
	case known:
		e.there[n] = time.Now() // a link that broke says nothing about them
	case x.job.send:
		e.no[n]++
	default: // that a look has failed does not mean that they cannot go there, so they go
		e.asked[n] = time.Now()
	}
	return false
}

// lacks asks how much of the tree a server does not have.
func (o *RunOptions) lacks(ctx context.Context, c *Conn, to string) (missing int64, err error) {
	got, err := o.askTrees(ctx, c, to, "", 0)
	if err != nil {
		return 0, err
	}
	seen := map[string]bool{}
	for i, p := range o.pieces {
		if got.Have[i] != '1' && !seen[p.Sum] {
			missing += p.Size
		}
		seen[p.Sum] = true
	}
	return missing, nil
}
