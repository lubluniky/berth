package tree

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"sync"
	"time"
)

// Several tasks often bring the same tree at the same moment. Then one of them carries a piece
// and the others wait until it is there. Whoever asks for pieces that are not there gets them
// to carry, all at once, unless somebody else has them already for the same shelf and from the
// same machine. They are his as long as he gets on: when his connection ends the next one who
// waits gets what is missing, and when he falls silent it takes a few seconds more.
//
// Only senders on one machine wait for each other. They share its link, so to send the same
// beside each other would make both slower. Another machine may have a much faster one.
//
// Who falls silent keeps his connection and what has come of the piece he is at. When he goes
// on he finishes it, and gives way only at the end of a piece. So a piece that has begun gets
// there however often the link stops, and whoever is first has done it for everybody.
//
// All of this is in the memory of the agent only. After a replacement everybody asks again.

const (
	// MinPour is how much must be missing to be worth a sending of its own. Less than this comes
	// along with the tree, so nobody waits for it.
	MinPour = 64 << 10
	// carryMost keeps the list of a gigantic tree out of the memory of the agent.
	carryMost = 50_000
	carryLook = 100 * time.Millisecond
	// carryLeast has to come within carrySilence, or it is as good as nothing.
	carryLeast = 64 << 10
	// cutLeast is how much a sender has to bring for nothing before he is stopped: to begin
	// again takes him a moment.
	cutLeast = 128 << 10
	// fullFor is how long everybody hears that the store is full of senders.
	fullFor = time.Second
)

// carrySilence is how long the store waits in vain for somebody for whom others wait, and for
// his first bytes after it has told him to send. Tests have their own.
var carrySilence = 5 * time.Second

// ErrTakenOver ends a sending when another one brings the same or has brought it. Its sender
// asks again.
var ErrTakenOver = errors.New("another task goes on with this sending")

// pieceKey is a piece for a shelf. from is the machine that brings it.
type pieceKey struct {
	shelf, from string
	sum         [32]byte
}

type claim struct {
	by   *carrier
	done bool // it is there
}

// carrier is somebody who has said that he brings pieces.
type carrier struct {
	who, box, from string

	of     []pieceKey
	at     time.Time     // the store waits for bytes of his since then; zero while it does not
	vain   time.Duration // it has waited for so long since it had carryLeast,
	some   int64         // and has got so much of the next
	begun  bool
	silent []pieceKey // what he had when he fell silent: that may be his again
	full   bool       // the store has no turn for him, and at is when it said so
	gone   bool
	came   int64
}

type carriers struct {
	mu     sync.Mutex
	claims map[pieceKey]*claim
	by     map[string]*carrier // those who have been replaced too, for a minute
	from   map[string]bool     // the machines in claims, now or before
	open   map[*Carrying]bool  // the sendings at this moment
}

func (c *carriers) dropLocked(by *carrier) {
	for _, k := range by.of {
		if cl := c.claims[k]; cl != nil && cl.by == by {
			delete(c.claims, k)
		}
	}
	by.gone, by.of = true, nil
}

// silentLocked takes the pieces from everybody who is not heard any more.
func (c *carriers) silentLocked(now time.Time) {
	for _, by := range c.by {
		quiet := by.vain
		if !by.at.IsZero() {
			quiet += now.Sub(by.at)
		}
		switch {
		case by.gone:
		case by.full:
			if now.Sub(by.at) > fullFor {
				c.dropLocked(by)
			}
		case quiet > carrySilence:
			var had []pieceKey
			for _, k := range by.of {
				if cl := c.claims[k]; cl != nil && cl.by == by {
					had = append(had, k)
				}
			}
			c.dropLocked(by)
			by.silent = had
		}
	}
}

// forget is for those who never came back. A sender for whom nobody waits is left alone.
func (c *carriers) forget(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	here := map[*carrier]bool{} // silent or not
	for y := range c.open {
		here[y.by] = true
	}
	for who, by := range c.by {
		if (by.gone || !by.begun) && !here[by] && now.Sub(by.at) > max(time.Minute, carrySilence) {
			c.dropLocked(by)
			delete(c.by, who)
		}
	}
}

// landed is called for every piece that is there now.
func (h *Shelf) landed(sum string) {
	k, ok := h.key(sum)
	c := &h.s.carry
	c.mu.Lock()
	defer c.mu.Unlock()
	for k.from = range c.from {
		if cl := c.claims[k]; ok && cl != nil {
			cl.done = true
			delete(c.claims, k)
		}
	}
	for y := range c.open { // whoever is at the same piece, wherever he is
		if y.shelf.dir == h.dir && y.sum == sum {
			y.there = true
		}
	}
}

func (h *Shelf) key(sum string) (k pieceKey, ok bool) {
	k.shelf = h.dir
	n, err := hex.Decode(k.sum[:], []byte(sum))
	return k, err == nil && n == len(k.sum)
}

// Question is what somebody wants to know about pieces.
type Question struct {
	// Wait is how long the answer may take while others carry what is missing. With 0 nobody
	// else is spoken of.
	Wait time.Duration
	// Who carries what the answer asks for, by a name of his own choice, and for which box.
	// Without a name he only waits.
	Who, Box string
	// From is his machine. Who does not say it waits for nobody.
	From string
	// Go ends the waiting early when it says false.
	Go func() bool
}

// Answer has a character for each piece: 1 is there, 0 is to be sent, and 2 is on its way from
// somebody else.
type Answer struct {
	Have []byte
	Room int64  // how many bytes of the missing ones can be taken
	By   string // the box of somebody else
	Came int64  // what others have brought while this was waiting
}

// Ask reads sums and sizes, a piece on each line. Those that are there will be for an hour. It
// answers as soon as there is something to send or nothing to wait for.
func (h *Shelf) Ask(ctx context.Context, r io.Reader, q Question) (a Answer, err error) {
	l, err := readKeys(r)
	if err != nil {
		return a, err
	}
	if len(l) > carryMost || q.From == "" {
		q.Wait = 0
	}
	c, until := &h.s.carry, time.Now().Add(q.Wait)
	for last := q.Wait <= 0; ; {
		before := c.look(h, l, q)
		there := h.there(l)
		a.Room = h.room(l, there)
		on := c.share(h, l, there, before, q, &a)
		if last || len(on) == 0 {
			return a, nil
		}
		came, ok := c.wait(ctx, on, until, q.Go)
		a.Came += came
		if last = !ok; ctx.Err() != nil {
			return a, ctx.Err()
		}
	}
}

// look finds who carries which piece, before the shelf is looked at: what lands in between is
// neither there nor carried by anybody afterwards.
func (c *carriers) look(h *Shelf, l []sized, q Question) []*claim {
	if q.Wait <= 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.claims) == 0 {
		return nil
	}
	out := make([]*claim, len(l))
	for i, p := range l {
		out[i] = c.claims[pieceKey{h.dir, q.From, p.sum}]
	}
	return out
}

// share makes the answer and gives the pieces nobody carries to who asks. If there is nothing
// for him to do it returns what he has to wait for.
func (c *carriers) share(h *Shelf, l []sized, there []bool, before []*claim, q Question, a *Answer) (on []*claim) {
	a.Have, a.By = make([]byte, len(l)), ""
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if q.Wait > 0 {
		c.silentLocked(now)
	}
	if old := c.by[q.Who]; q.Who != "" && old != nil { // his connection broke, and he begins anew
		c.dropLocked(old)
		old.silent = nil
		delete(c.by, q.Who)
	}
	var mine, theirs int64
	full := false
	seen := map[[32]byte]bool{}
	for i, p := range l {
		a.Have[i] = '0'
		switch cl := c.claims[pieceKey{h.dir, q.From, p.sum}]; {
		case there[i], before != nil && before[i] != nil && before[i].done:
			a.Have[i] = '1'
		case seen[p.sum] && (q.Wait <= 0 || cl == nil):
		case q.Wait > 0 && cl != nil && cl.by.full:
			full = true
		case q.Wait > 0 && cl != nil:
			a.Have[i] = '2'
			if a.By = cl.by.box; !seen[p.sum] {
				theirs += p.size
				on = append(on, cl)
			}
			seen[p.sum] = true
		default:
			mine += p.size
			seen[p.sum] = true
		}
	}
	if full { // he would only wait for a turn too
		a.Room, theirs = 0, 0
	}
	if theirs < MinPour {
		for i := range a.Have {
			if a.Have[i] == '2' {
				a.Have[i] = '0'
			}
		}
		a.By, on = "", nil
	}
	if q.Wait <= 0 || q.Who == "" || full || mine < MinPour {
		return on
	}
	by, room := &carrier{who: q.Who, box: q.Box, from: q.From, at: now}, a.Room
	for i, p := range l {
		k, takes := pieceKey{h.dir, q.From, p.sum}, onDisk(p.size)
		if a.Have[i] == '0' && c.claims[k] == nil && takes <= room {
			room -= takes
			c.claims[k] = &claim{by: by}
			by.of = append(by.of, k)
		}
	}
	if len(by.of) == 0 {
		return on // there is no room for anything of his
	}
	c.by[q.Who], c.from[q.From] = by, true
	return nil
}

// wait ends when all of these pieces are there or when somebody does not bring his any more. It
// says false when there is no more time. came is what has arrived meanwhile.
func (c *carriers) wait(ctx context.Context, on []*claim, until time.Time, goes func() bool) (came int64, ok bool) {
	c.mu.Lock()
	from := map[*carrier]int64{}
	for _, cl := range on {
		if _, known := from[cl.by]; !known {
			from[cl.by] = cl.by.came
		}
	}
	c.mu.Unlock()
	t := time.NewTicker(carryLook)
	defer t.Stop()
	for i := 0; ; {
		out := false
		select {
		case <-ctx.Done():
			out = true
		case <-t.C:
		}
		now := time.Now()
		c.mu.Lock()
		c.silentLocked(now)
		for i < len(on) && on[i].done { // mostly they come in this order
			i++
		}
		ok, came = i == len(on), 0
		for by, n := range from {
			ok = ok || by.gone || by.full
			came += by.came - n
		}
		c.mu.Unlock()
		if ok || out || !now.Before(until) || goes != nil && !goes() {
			return came, ok
		}
	}
}

// Carry reads what who sends. As long as he gets on nobody else on his machine is asked for his
// pieces. Done must be called at the end, whatever it was.
func (h *Shelf) Carry(who string, r io.Reader) *Carrying {
	c := &h.s.carry
	c.mu.Lock()
	defer c.mu.Unlock()
	by := c.by[who]
	if by != nil {
		by.at, by.begun = time.Time{}, true
	}
	y := &Carrying{c: c, by: by, r: r, shelf: h}
	c.open[y] = true
	return y
}

// Carrying is a sending. One of a client that knows nothing of all this is just read.
type Carrying struct {
	c     *carriers
	by    *carrier
	r     io.Reader
	shelf *Shelf

	// The piece he is at, what is still to come of it, and whether it is there meanwhile.
	sum   string
	left  *io.LimitedReader
	there bool
	extra int64 // what he has brought for nothing
}

func (y *Carrying) Read(p []byte) (int, error) {
	if y.by == nil {
		return y.r.Read(p)
	}
	if !y.mark(time.Now(), 0) {
		return 0, ErrTakenOver
	}
	n, err := y.r.Read(p)
	// Only the time in which the store waits for him counts, not what its own disk takes.
	if !y.mark(time.Time{}, n) {
		return 0, ErrTakenOver
	}
	return n, err
}

// mark takes note of him. It says false when the rest of his piece is of no use any more.
func (y *Carrying) mark(at time.Time, n int) bool {
	y.c.mu.Lock()
	defer y.c.mu.Unlock()
	by := y.by
	if at.IsZero() && !by.at.IsZero() {
		by.vain += time.Since(by.at)
	}
	by.at = at
	by.came += int64(n)
	if by.some += int64(n); by.some >= carryLeast {
		by.vain, by.some = 0, 0
		y.c.backLocked(by)
	}
	return !y.there || y.extra+y.left.N < cutLeast
}

// backLocked gives him what he had before he fell silent and nobody else has begun with.
func (c *carriers) backLocked(by *carrier) {
	if by.silent == nil {
		return
	}
	by.gone = false
	for _, k := range by.silent {
		if c.claims[k] == nil {
			c.claims[k] = &claim{by: by}
			by.of = append(by.of, k)
		}
	}
	by.silent = nil
}

// next is called before each piece. there says that the store has it already.
func (y *Carrying) next(sum string, left *io.LimitedReader, there bool) error {
	k, _ := y.shelf.key(sum)
	y.c.mu.Lock()
	defer y.c.mu.Unlock()
	if y.by == nil {
		return nil
	}
	k.from = y.by.from
	if cl := y.c.claims[k]; cl != nil && cl.by != y.by && !cl.by.full {
		if cl.by.begun {
			return ErrTakenOver // he was silent, and another one goes on
		}
		// That one was told to, but this one is here. If both gave way to who has not begun, and
		// their links take long to begin, nobody ever would.
		cl.by, y.by.gone = y.by, false
		y.by.of = append(y.by.of, k)
	}
	if !there {
		y.sum, y.left = sum, left
		return nil
	}
	if y.extra += left.N; y.extra >= cutLeast {
		return ErrTakenOver // he may not know what else is there
	}
	return nil
}

// landed says that he is at no piece now.
func (y *Carrying) landed() {
	y.c.mu.Lock()
	defer y.c.mu.Unlock()
	y.sum, y.left, y.there = "", nil, false
}

// Refuse is for a sending that gets no turn. Those who wait for it would get none either, so
// they hear of it at once.
func (y *Carrying) Refuse() {
	if y.by == nil {
		return
	}
	y.c.mu.Lock()
	defer y.c.mu.Unlock()
	if !y.by.gone {
		y.by.full, y.by.at = true, time.Now()
	}
}

// Done gives back what has not arrived.
func (y *Carrying) Done() {
	y.c.mu.Lock()
	defer y.c.mu.Unlock()
	delete(y.c.open, y)
	if y.by == nil || y.by.full {
		return
	}
	y.c.dropLocked(y.by)
	y.by.silent = nil
	if y.c.by[y.by.who] == y.by {
		delete(y.c.by, y.by.who)
	}
}
