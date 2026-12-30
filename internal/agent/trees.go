package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// trees is the store of the pieces of all trees on this server, see tree.Store. The agent
// makes every tree out of it by itself, beside the services of a guest too. So it does no more
// of that at a time than it has turns for, and stands back when memory or disk are short: then
// trees come as they did before, and are unpacked within the limits of their box.
type trees struct {
	store *tree.Store
	takes chan struct{} // held by who brings pieces
	fills chan struct{} // held by who makes a tree, about 1 MB of memory each

	mu    sync.Mutex
	early chan struct{}            // held by who brings pieces before there is a box
	lanes map[string]chan struct{} // the same by machine
	jams  map[string]*jam          // and what stands still there
	vain  time.Time                // when one of them has last waited to the end for nothing
}

// laneWide is how many tasks of one machine send their files at the same time before they have a
// box. They share its link: all at once would all be done at the very end, and two after two
// takes no longer. What waits holds nothing. Boxes never let more than a few in at once either.
const laneWide = 2

// laneBeside is how many of a machine may stand still beside its lane. More of them would take
// the turns of other machines.
const laneBeside = 4

// jam is what stands still in the lane of a machine.
type jam struct {
	beside int           // these have given up their place and go on without one
	stuck  int           // these would, but there are too many
	stands chan struct{} // closed while nobody in the lane gets on
}

func (t *trees) jamLocked(machine string) *jam {
	if t.jams == nil {
		t.jams = map[string]*jam{}
	}
	if t.jams[machine] == nil {
		t.jams[machine] = &jam{stands: make(chan struct{})}
	}
	return t.jams[machine]
}

// stands is closed when it is of no use to wait in the lane.
func (t *trees) stands(machine string) chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.jamLocked(machine).stands
}

// place is that of a sender in the lane of its machine. He loses it to the next one when nothing
// comes from him, but his sending goes on.
type place struct {
	t       *trees
	machine string
	free    func()

	mu    sync.Mutex
	since time.Time     // the agent waits for bytes of his since then; zero while it does not
	vain  time.Duration // it has waited for so long since it had laneLeast
	some  int64         // and has got so much of the next

	stuck, beside bool // under the lock of trees
	stop          chan struct{}
	stopped       chan struct{}
}

func (t *trees) place(machine string, free func()) *place {
	p := &place{t: t, machine: machine, free: free, stop: make(chan struct{}), stopped: make(chan struct{})}
	go func() {
		defer close(p.stopped)
		look := time.NewTicker(laneSilence / 8)
		defer look.Stop()
		for {
			select {
			case <-p.stop:
				return
			case <-look.C:
			}
			if p.look() {
				return
			}
		}
	}()
	return p
}

// look says true when the place is given up.
func (p *place) look() bool {
	p.mu.Lock()
	quiet := p.vain
	if !p.since.IsZero() {
		quiet += time.Since(p.since)
	}
	p.mu.Unlock()
	t := p.t
	t.mu.Lock()
	defer t.mu.Unlock()
	if quiet < laneSilence {
		p.stuckLocked(false)
		return false
	}
	if j := t.jamLocked(p.machine); j.beside < min(laneBeside, cap(t.earlyLocked())-cap(t.lanes[p.machine])) {
		p.stuckLocked(false)
		p.beside = true
		j.beside++
		p.free()
		return true
	}
	p.stuckLocked(true)
	return false
}

func (p *place) stuckLocked(is bool) {
	j, all := p.t.jamLocked(p.machine), cap(p.t.lanes[p.machine])
	if p.stuck == is {
		return
	}
	if p.stuck = is; is {
		if j.stuck++; j.stuck == all {
			close(j.stands)
		}
		return
	}
	if j.stuck == all {
		j.stands = make(chan struct{})
	}
	j.stuck--
}

func (p *place) end() {
	close(p.stop)
	<-p.stopped
	p.t.mu.Lock()
	defer p.t.mu.Unlock()
	p.stuckLocked(false)
	if p.beside {
		p.t.jamLocked(p.machine).beside--
	} else {
		p.free()
	}
}

// from is what he sends, on its way through here. Only the time in which the agent waits for him
// counts, not what its own disk takes.
func (p *place) from(r io.Reader) io.Reader { return placed{p, r} }

type placed struct {
	p *place
	r io.Reader
}

func (d placed) Read(b []byte) (int, error) {
	p := d.p
	p.mu.Lock()
	p.since = time.Now()
	p.mu.Unlock()
	n, err := d.r.Read(b)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.vain, p.since = p.vain+time.Since(p.since), time.Time{}
	if p.some += int64(n); p.some >= laneLeast {
		p.vain, p.some = 0, 0
	}
	return n, err
}

// beforeBoxes has all turns but one: that one is for boxes, which hold cores while they wait.
func (t *trees) beforeBoxes() chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.earlyLocked()
}

func (t *trees) earlyLocked() chan struct{} {
	if t.early == nil {
		t.early = make(chan struct{}, max(1, cap(t.takes)-1))
	}
	return t.early
}

func (t *trees) lane(machine string) chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lanes == nil {
		t.lanes = map[string]chan struct{}{}
	}
	if t.lanes[machine] == nil {
		t.lanes[machine] = make(chan struct{}, min(laneWide, cap(t.earlyLocked())))
	}
	return t.lanes[machine]
}

const (
	treesPattern = "PUT /v1/trees"
	asksPattern  = "POST /v1/trees/ask"
	treesYield   = 30 * time.Second
)

const laneLeast = 64 << 10

// treesWaitMost is less than what a client takes for a broken link.
var treesWaitMost = 30 * time.Second

// Tests have times of their own.
var (
	// takePatience is how long a sender waits for its turn before it is sent the old way.
	takePatience = 10 * time.Second
	// takeSilence ends the turn of a sender that has fallen silent. It may come again.
	takeSilence = time.Minute
	// laneSilence ends his place in the lane much earlier, if less than laneLeast comes from him.
	laneSilence = 2 * time.Second
	// fillPatience is the same for a tree that is to be made. All of its pieces are there: the
	// old way takes minutes where this turn takes a second.
	fillPatience = time.Minute
	// fillSilence is how long who has that turn may let the agent wait for bytes. While the agent
	// is to be replaced he gets no more than swapPatience.
	fillSilence = 20 * time.Second
)

func treesOffPath(dir string) string     { return filepath.Join(dir, "trees-off") }
func treesWaitOffPath(dir string) string { return filepath.Join(dir, "trees-wait-off") }

// KeepTrees opens the store in dir. Without one everything works as before it.
func (a *Agent) KeepTrees(dir string) error {
	s, err := tree.OpenStore(dir, int64(a.Cfg.TreesMB())<<20)
	if err != nil {
		return err
	}
	takes, fills := 16, 8
	if a.Cfg.Class == "guest" {
		takes, fills = 2, 1
		s.Modest = true
	}
	a.trees = &trees{store: s, takes: make(chan struct{}, takes), fills: make(chan struct{}, fills)}
	return nil
}

// yield gives the room of the store back while the disk is short.
func (t *trees) yield() {
	for range time.Tick(treesYield) {
		t.store.Yield()
	}
}

// filesFirst says whether files may come before there is a box for them. That too has a switch.
func (a *Agent) filesFirst() []string {
	if _, err := os.Lstat(filepath.Join(a.Dir, "files-first-off")); err == nil || len(a.canTrees()) == 0 {
		return nil
	}
	return []string{api.FilesFirst}
}

// canTrees is looked at anew each time: the file turns the store off without a restart.
func (a *Agent) canTrees() []string {
	if a.trees == nil {
		return nil
	}
	if _, err := os.Lstat(treesOffPath(a.Dir)); err == nil {
		return nil
	}
	if !a.treesWait() {
		return []string{api.Trees}
	}
	return []string{api.Trees, api.TreesWait}
}

// treesWait is whether one may wait for what another one sends. It has a switch of its own.
func (a *Agent) treesWait() bool {
	_, err := os.Lstat(treesWaitOffPath(a.Dir))
	return err != nil
}

// treesRest says why the store takes nothing new just now, or "". Those who end tasks for want
// of memory begin a little later. A tree is still made of what is there: to unpack all of it
// again out of the link would take the server more.
func (a *Agent) treesRest() string {
	if free, floor := a.Host.Memory(); free < floor+floor/4 {
		return "there is hardly any memory left"
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.strain
}

// shelfOf is where the pieces of a box lie. The box decides it, by what was said when it was
// made: only code that the owner vouches for, with a cache of its project, comes from what
// everybody shares. key names the shelf of the project for all others.
func (a *Agent) shelfOf(r *http.Request, id, key string) (*tree.Shelf, error) {
	if len(a.canTrees()) == 0 {
		return nil, api.Failf("unsupported", "%s keeps no trees", a.Cfg.Name)
	}
	b, f := a.usable(id, r.Header.Get(api.HolderHeader))
	if f != nil {
		return nil, f
	}
	return a.shelf(b.peer, b.spec.Vouched && b.spec.CacheKey != "", key)
}

func (a *Agent) shelf(client string, shared bool, key string) (*tree.Shelf, error) {
	if !api.KeyRe.MatchString(key) {
		return nil, api.Failf("bad-request", "bad cache key")
	}
	if shared {
		return a.sharedShelf(client), nil
	}
	return a.trees.store.Shelf(key), nil
}

// shelfFor is where pieces come from and go to, and for whom: a box, or a request that has no
// box yet: then me is that. The same words decide about both. name is the box, or for others who
// wait for the same pieces.
func (a *Agent) shelfFor(r *http.Request) (shelf *tree.Shelf, me *waiter, name string, err error) {
	q := r.URL.Query()
	id := q.Get("request")
	if id == "" {
		id = q.Get("box")
		shelf, err = a.shelfOf(r, id, q.Get("key"))
		return shelf, nil, id, err
	}
	if len(a.filesFirst()) == 0 {
		return nil, nil, "", api.Failf("unsupported", "%s takes no files before a task", a.Cfg.Name)
	}
	peer, _ := r.Context().Value(peerKey).(string)
	a.mu.Lock()
	w, shared := a.waiters[id], false
	if w != nil && w.Client == peer {
		shared, name = vouched(w.ask) && w.ask.CacheKey != "", w.Agent
	} else {
		w = nil
	}
	a.mu.Unlock()
	if w == nil {
		return nil, nil, "", a.nobodyWaits()
	}
	shelf, err = a.shelf(peer, shared, q.Get("key"))
	return shelf, w, name, err
}

func (a *Agent) nobodyWaits() *api.Fail {
	return api.Failf("not-found", "nobody waits on %s under this name", a.Cfg.Name)
}

// urgent says so of a request that waits.
func (a *Agent) urgent(w *waiter) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return w.ask != nil && w.ask.Urgent // Front says it there too
}

// whileItWaits ends what a request does when it is called off or forgotten. Call end when that is
// over by itself.
func (a *Agent) whileItWaits(w http.ResponseWriter, r *http.Request, me *waiter) (ctx context.Context, end func()) {
	a.mu.Lock()
	if me.left == nil {
		me.left = make(chan struct{})
	}
	left := me.left
	a.mu.Unlock()
	ctx, cancel := context.WithCancel(r.Context())
	body, done := r.Body, make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-left:
			cancel()
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
			_ = body.Close()
		case <-ctx.Done():
		}
	}()
	return ctx, func() { cancel(); <-done }
}

// earlyTurn waits for the turn of files that come before their task. A server hears of a broken
// connection only while it reads, and so not here. So all of this has an end, and until then
// nobody is told that these files are on their way.
func (a *Agent) earlyTurn(ctx context.Context, me *waiter, machine string) (lane *place, end func(), err error) {
	var ends []func()
	back := func() {
		for _, f := range slices.Backward(ends) {
			f()
		}
	}
	defer func() {
		if err != nil {
			back()
		}
	}()
	wait := func(c, stands chan struct{}, until time.Time, f *api.Fail) error {
		limit, cancel := context.WithDeadline(ctx, until)
		defer cancel()
		done, err := queueFor(limit, c, stands)
		if err == nil {
			ends = append(ends, done)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errStands) {
			return err
		}
		return f
	}
	if machine != "" && !a.urgent(me) {
		// Who has the turn has the same link, and loses it if he falls silent. So there is nothing
		// to be won by going another way, and the client comes again. If too many are silent there
		// is: his box comes first.
		if err := wait(a.trees.lane(machine), a.trees.stands(machine), time.Now().Add(takePatience), api.Failf("again", "other tasks of this machine are sending to %s", a.Cfg.Name)); err != nil {
			return nil, nil, err
		}
		lane = a.trees.place(machine, ends[0])
		ends[0] = lane.end
	}
	until, full := time.Now().Add(3*takePatience), a.tooManySend() // it holds nothing that others could use
	if a.trees.inVain(nil) {
		until = time.Now() // or all who stand behind each other would wait for that long, one by one
	}
	err = wait(a.trees.beforeBoxes(), nil, until, full)
	if err == nil {
		err = wait(a.trees.takes, nil, until, full)
	}
	if ctx.Err() == nil {
		a.trees.inVain(&err)
	}
	if err != nil {
		return nil, nil, err
	}
	return lane, back, nil
}

// inVain says whether somebody has just waited to the end for a turn before he had a box, and
// none has got one since. With end it notes how that went for another one.
func (t *trees) inVain(end *error) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if end != nil {
		if t.vain = (time.Time{}); *end != nil {
			t.vain = time.Now()
		}
	}
	return time.Since(t.vain) < takePatience
}

func (a *Agent) tooManySend() *api.Fail {
	return api.Failf("unsupported", "too many trees come to %s at once", a.Cfg.Name)
}

// vouched says that the owner stands for the code. Who says nothing about it does not.
func vouched(r *api.BoxRequest) bool { return r.Foreign != nil && !*r.Foreign }

var errStands = errors.New("nobody gets on there")

// queueFor waits for a place in c. One that is free is taken even if there is no time left. stands
// may end that earlier.
func queueFor(ctx context.Context, c, stands chan struct{}) (func(), error) {
	select {
	case c <- struct{}{}:
		return func() { <-c }, nil
	default:
	}
	select {
	case c <- struct{}{}:
		return func() { <-c }, nil
	case <-stands:
		return nil, errStands
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// hAsk says which pieces of a tree are on the server, and how much of the rest can be kept.
// With wait it also says what somebody else is sending just now, and takes its time while there
// is nothing else to do for the client. A replacement of the agent does not wait for that. Only
// the shelf that everybody shares has senders to wait for.
func (a *Agent) hAsk(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	shelf, _, name, err := a.shelfFor(r)
	if err != nil {
		return err
	}
	rest := a.treesRest()
	if rest != "" && q.Get("rest") != "1" { // an older client would send all to a store that has little
		return a.restFail(rest)
	}
	var ask tree.Question
	if s, _ := strconv.Atoi(q.Get("wait")); s > 0 && a.treesWait() && shelf.IsShared() {
		ask = tree.Question{Wait: min(time.Duration(s)*time.Second, treesWaitMost), Box: name, From: comesFrom(r),
			Go: func() bool { return !a.gate.closing() && a.treesWait() }}
		if ask.Who = q.Get("who"); ask.Who != "" && !api.WhoRe.MatchString(ask.Who) {
			return api.Failf("bad-request", "bad name of a sending")
		}
		if rest != "" {
			ask.Who = "" // he is to bring nothing
		}
	}
	got, err := shelf.Ask(r.Context(), http.MaxBytesReader(w, r.Body, 20<<20), ask)
	if err != nil {
		return api.Failf("bad-request", "looking for the files on the server failed: %v", err)
	}
	if rest != "" {
		got.Room = 0
	}
	return reply(w, api.Pieces{Have: string(got.Have), Room: got.Room, By: got.By, Came: got.Came, Rest: rest})
}

// comesFrom is the machine of a request. It is only a hint for who should wait for whom. "" is
// for one that does not say it: he may have a link of his own.
func comesFrom(r *http.Request) string {
	if peer, _ := r.Context().Value(peerKey).(string); peer != "root" {
		return peer
	}
	return ""
}

func (a *Agent) restFail(why string) *api.Fail {
	return api.Failf("unsupported", "%s keeps no trees now: %s", a.Cfg.Name, why)
}

// hTake keeps pieces that a client brings before its tree. It may be cut off: the client asks
// again and brings the rest.
func (a *Agent) hTake(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	shelf, me, name, err := a.shelfFor(r)
	if err != nil {
		return err
	}
	if why := a.treesRest(); why != "" {
		return a.restFail(why)
	}
	who := q.Get("who")
	if !a.treesWait() || !shelf.IsShared() {
		who = ""
	}
	ctx, turn, lane := r.Context(), error(nil), (*place)(nil)
	if me != nil {
		waits, end := a.whileItWaits(w, r, me)
		defer end()
		ctx = waits
		var done func()
		if lane, done, turn = a.earlyTurn(ctx, me, comesFrom(r)); turn == nil {
			defer done()
			turn = a.stillTakes(r)
		}
	}
	from := shelf.Carry(who, bodyOf{r})
	defer from.Done()
	if me != nil && turn == nil {
		defer a.sending("", me, r)()
	} else if me == nil {
		defer a.sending(name, nil, r)()
		limit, cancel := context.WithTimeout(ctx, takePatience)
		defer cancel()
		if done, err := queueFor(limit, a.trees.takes, nil); err != nil {
			turn = a.tooManySend()
		} else {
			defer done()
		}
	}
	if turn != nil {
		if ctx.Err() != nil && r.Context().Err() == nil {
			return a.nobodyWaits()
		}
		if errors.Is(turn, errStands) { // the store has room, and his box brings them there
			return a.tooManySend()
		}
		if ctx.Err() == nil && api.CodeOf(turn) == "unsupported" {
			from.Refuse() // who waits for the same files hears it now, and not one after the other
		}
		return turn
	}
	pace := api.NewPace(takeSilence, packGrace, packRate, func(error) {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	})
	defer pace.Stop()
	body := io.Reader(&heard{from, pace})
	if lane != nil {
		body = lane.from(body)
	}
	if err := from.Take(body); err != nil {
		if errors.Is(err, tree.ErrTakenOver) {
			return api.Failf("taken-over", "%v", err)
		}
		if ctx.Err() != nil && r.Context().Err() == nil {
			return a.nobodyWaits()
		}
		if !errors.Is(err, tree.ErrNoRoom) && r.Context().Err() == nil {
			log.Printf("keeping the pieces of a tree: %v", err)
		}
		return api.Failf("internal", "keeping the files on the server failed: %v", err)
	}
	return reply(w, struct{}{})
}

// stillTakes looks again at what may have changed while a request stood in line.
func (a *Agent) stillTakes(r *http.Request) error {
	if _, _, _, err := a.shelfFor(r); err != nil {
		return err
	}
	if why := a.treesRest(); why != "" {
		return a.restFail(why)
	}
	return nil
}

// bodyOf is the body that a request has when it is read, with whatever counts it by then.
type bodyOf struct{ r *http.Request }

func (b bodyOf) Read(p []byte) (int, error) { return b.r.Body.Read(p) }

type heard struct {
	r    io.Reader
	pace *api.Pace
}

func (h *heard) Read(p []byte) (int, error) {
	n, err := h.r.Read(p)
	h.pace.Moved(n)
	return n, err
}

// maker puts the pieces that did not travel into an archive on its way to a box.
type maker struct {
	fill func(w io.Writer, sent io.Reader) error
	// turn, if there is one, waits until that may begin. Its end must be called.
	turn func(context.Context) (end func(), err error)
}

// fromShelf makes the archive for a box out of what the client has left of it.
func (a *Agent) fromShelf(r *http.Request, key string) (*maker, error) {
	shelf, err := a.shelfOf(r, r.PathValue("id"), key)
	if err != nil {
		return nil, err
	}
	return &maker{shelf.Fill, a.fillTurn}, nil
}

// fillTurn waits for a place among those who make trees. A replacement of the agent does not
// wait with it: nothing has begun yet, so the client can come again.
func (a *Agent) fillTurn(ctx context.Context) (func(), error) {
	ctx, cancel := context.WithTimeout(ctx, fillPatience)
	defer cancel()
	look := time.NewTicker(100 * time.Millisecond)
	defer look.Stop()
	for {
		select {
		case a.trees.fills <- struct{}{}:
			return sync.OnceFunc(func() { <-a.trees.fills }), nil
		case <-ctx.Done():
			return nil, api.Failf("unsupported", "too many trees are made on %s at once", a.Cfg.Name)
		case <-look.C:
			if a.gate.closing() {
				return nil, api.Failf("again", "%s is just being replaced", a.Cfg.Name)
			}
		}
	}
}

// ear reads the body of a request and ends that when nothing comes. Only the time in which
// somebody really waits for bytes counts, and not what our own disk or the box takes.
type ear struct {
	r     io.Reader
	mu    sync.Mutex
	since time.Time // zero: nobody waits
	all   bool      // the body has ended
	cut   error
	stop  func()
}

func (a *Agent) listen(w http.ResponseWriter, r io.Reader) *ear {
	e, end, silence := &ear{r: r}, make(chan struct{}), fillSilence
	e.stop = sync.OnceFunc(func() { close(end) })
	go func() {
		look := time.NewTicker(min(100*time.Millisecond, silence/4))
		defer look.Stop()
		for {
			select {
			case <-end:
				return
			case <-look.C:
			}
			most := silence
			if a.gate.closing() {
				most = min(most, swapPatience)
			}
			e.mu.Lock()
			if !e.since.IsZero() && time.Since(e.since) > most {
				e.cutLocked(w, fmt.Errorf("no data for %s, gave up", most))
			}
			e.mu.Unlock()
		}
	}()
	return e
}

func (e *ear) cutLocked(w http.ResponseWriter, why error) {
	if e.cut == nil {
		e.cut = why
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	}
}

// over is called when nobody needs the rest. A read that waits ends, or begins no more. So does
// what the connection itself reads before it sends our answer.
func (e *ear) over(w http.ResponseWriter) {
	e.stop()
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.all {
		e.cutLocked(w, errors.New("not needed any more"))
	}
}

func (e *ear) Read(p []byte) (int, error) {
	e.mu.Lock()
	if e.cut != nil {
		e.mu.Unlock()
		return 0, e.cut
	}
	e.since = time.Now()
	e.mu.Unlock()
	n, err := e.r.Read(p)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.since = (time.Time{}); e.cut != nil {
		return 0, e.cut
	}
	e.all = err == io.EOF
	return n, err
}
