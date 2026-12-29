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
}

const (
	treesPattern = "PUT /v1/trees"
	asksPattern  = "POST /v1/trees/ask"
	treesYield   = 30 * time.Second
)

// treesWaitMost is less than what a client takes for a broken link.
var treesWaitMost = 30 * time.Second

// Tests have times of their own.
var (
	// takePatience is how long a sender waits for its turn before it is sent the old way.
	takePatience = 10 * time.Second
	// takeSilence ends the turn of a sender that has fallen silent. It may come again.
	takeSilence = time.Minute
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
	if !api.KeyRe.MatchString(key) {
		return nil, api.Failf("bad-request", "bad cache key")
	}
	if b.spec.Vouched && b.spec.CacheKey != "" {
		return a.sharedShelf(b.peer), nil
	}
	return a.trees.store.Shelf(key), nil
}

// queueFor waits for a place in c.
func queueFor(ctx context.Context, c chan struct{}) (func(), error) {
	select {
	case c <- struct{}{}:
		return func() { <-c }, nil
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
	shelf, err := a.shelfOf(r, q.Get("box"), q.Get("key"))
	if err != nil {
		return err
	}
	rest := a.treesRest()
	if rest != "" && q.Get("rest") != "1" { // an older client would send all to a store that has little
		return a.restFail(rest)
	}
	var ask tree.Question
	if s, _ := strconv.Atoi(q.Get("wait")); s > 0 && a.treesWait() && shelf.IsShared() {
		ask = tree.Question{Wait: min(time.Duration(s)*time.Second, treesWaitMost), Box: q.Get("box"), From: comesFrom(r),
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
	shelf, err := a.shelfOf(r, q.Get("box"), q.Get("key"))
	if err != nil {
		return err
	}
	if why := a.treesRest(); why != "" {
		return a.restFail(why)
	}
	defer a.sending(q.Get("box"), r)()
	who := q.Get("who")
	if !a.treesWait() || !shelf.IsShared() {
		who = ""
	}
	from := shelf.Carry(who, r.Body)
	defer from.Done()
	ctx, cancel := context.WithTimeout(r.Context(), takePatience)
	defer cancel()
	done, err := queueFor(ctx, a.trees.takes)
	if err != nil {
		if r.Context().Err() == nil {
			from.Refuse()
		}
		return api.Failf("unsupported", "too many trees come to %s at once", a.Cfg.Name)
	}
	defer done()
	pace := api.NewPace(takeSilence, packGrace, packRate, func(error) {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	})
	defer pace.Stop()
	if err := from.Take(&heard{from, pace}); err != nil {
		if errors.Is(err, tree.ErrTakenOver) {
			return api.Failf("taken-over", "%v", err)
		}
		if !errors.Is(err, tree.ErrNoRoom) && r.Context().Err() == nil {
			log.Printf("keeping the pieces of a tree: %v", err)
		}
		return api.Failf("internal", "keeping the files on the server failed: %v", err)
	}
	return reply(w, struct{}{})
}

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
