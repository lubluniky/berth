package agent

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A command that has started does not need its client. When nobody renews it any more it goes
// on, for an hour at most, and what comes out of it is put away before its box is removed.
// Until then the box is as it was: a client that wakes up in time notices nothing.
//
// Whoever fetches a result holds the command from then on. The one before may still be alive,
// on a Mac that slept, and must neither prolong nor remove what is not its own any more.

const (
	aloneFor  = time.Hour       // after the last word of its client
	packFor   = 5 * time.Minute // the box has its memory for so long
	packTries = 2
	// lastPack is for the end of the agent, which systemd waits two minutes for.
	lastPack = 30 * time.Second
)

// will is what a box has to do with a client that may be gone.
type will struct {
	sweeping sync.Mutex    // held by endRest
	swept    string        // the command whose rest has been ended
	mine     *execState    // of a run: the command that may outlive its client
	saving   chan struct{} // closed when the result is put away or not; nil before and after
	saved    bool          // there is nothing more to put away
	tries    int
	why      string // the last try failed
	// holders says of a kept box who has each of its commands. That outlives the command: its
	// files are in the box and nowhere else.
	holders map[string]string
	named   bool // the client that made the box removes it in its own name
	acked   bool // its client has the result, or did not want it
}

func tookOver(id string) *api.Fail {
	return api.Failf("taken", "%s was taken over by another berth fetch", id)
}

func (a *Agent) canSurvive() bool { return a.kept != nil && a.Cfg.Class != "guest" }

// willing checks what a client wants to have kept, and drops the wish where it cannot be.
func (a *Agent) willing(r *api.ExecRequest) *api.Fail {
	r.Wanted = len(r.Collect) > 0
	if r.Survive = r.Survive && !r.Prep && a.canSurvive(); !r.Survive {
		r.Collect = nil
		return nil
	}
	if len(r.Collect) > 100 {
		return api.Failf("bad-request", "name at most 100 paths to collect")
	}
	for _, p := range r.Collect {
		if !filepath.IsLocal(p) || strings.ContainsRune(p, 0) || len(p) > 4096 {
			return api.Failf("bad-request", "path %q must be inside the work directory", p)
		}
	}
	return nil
}

// bequeathLocked notes the command whose result is worth keeping.
func (b *boxState) bequeathLocked(e *execState) {
	if e.req.Survive && !b.Keep && b.mine == nil {
		b.mine = e
	}
}

// heldLocked finds the command that a request with a holder's name is about.
func (b *boxState) heldLocked(exec string) *execState {
	if !b.Keep {
		return b.mine
	}
	for _, e := range append(slices.Clone(b.queue), b.cur) {
		if e != nil && e.id == exec {
			return e
		}
	}
	return nil
}

func (b *boxState) strangerLocked(exec, holder string) bool {
	if b.Keep {
		who, known := b.holders[exec]
		return holder != "" && known && who != holder
	}
	e := b.heldLocked(exec)
	return holder != "" && e != nil && e.req.Holder != holder
}

// sharedLocked says that somebody else has, or had, a command in a kept box. Then the cleaning
// up of a client does not remove it, only a person does, who names no holder.
func (b *boxState) sharedLocked(holder string) bool {
	for _, who := range b.holders {
		if holder != "" && who != holder {
			return true
		}
	}
	return false
}

// stranger refuses a request about a box in the name of somebody who held it before. It is an
// early word only: what changes or prolongs anything asks again under the lock that it does so
// with, for the holder may change between the two.
func (a *Agent) stranger(r *http.Request) *api.Fail {
	holder := r.Header.Get(api.HolderHeader)
	if holder == "" || !strings.HasPrefix(r.URL.Path, "/v1/box/") {
		return nil
	}
	id, exec := r.PathValue("id"), r.PathValue("exec")
	if exec == "" {
		exec = r.URL.Query().Get("exec")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if b := a.boxes[id]; b != nil && !b.closing && b.strangerLocked(exec, holder) {
		return tookOver(id)
	}
	return nil // a box that is being removed is gone for everybody, each request says so itself
}

// ranLocked is called when a command that has really run is over.
func (a *Agent) ranLocked(e *execState) {
	e.ran = true
	if b := e.box; b.mine == e && !e.alone.IsZero() {
		a.putAwayLocked(b, false) // nobody is there to wait for
	}
}

// heardLocked notes a word from the client of a command.
func (b *boxState) heardLocked(exec string) {
	if e := b.cur; e != nil && (e.id == exec || !b.Keep) {
		e.alone = time.Time{}
	}
}

// livesOnLocked says whether a running command goes on although nobody renews it.
func (e *execState) livesOnLocked(now time.Time) bool {
	if !e.req.Survive || e.stop != "" {
		return false
	}
	if e.alone.IsZero() {
		e.alone = now.Add(-lease)
	}
	return now.Before(e.alone.Add(aloneFor))
}

// aloneLocked is asked about a box that nobody renews. It says true if the box has to stay.
func (a *Agent) aloneLocked(b *boxState, now time.Time) bool {
	if b.saving != nil {
		return true
	}
	if e := b.cur; e != nil && now.Before(b.hardStop) {
		if e.livesOnLocked(now) {
			for _, w := range slices.Clone(b.queue) {
				if !w.own { // the others have a lease of their own
					a.dropLocked(w, "client-lost", 0, nobodyAsks)
				}
			}
			b.setExpires(e.alone.Add(aloneFor))
			return now.Before(b.expires)
		}
		if e.req.Survive {
			a.abandonLocked(e)
			return true // until it has ended and its result is put away
		}
	}
	return a.putAwayLocked(b, false)
}

// putAwayLocked starts to save the result of a run that has ended. It says false when there
// is nothing to save. When it is done the box goes, unless its client has come back.
func (a *Agent) putAwayLocked(b *boxState, hurry bool) bool {
	e := b.mine
	if b.saving != nil {
		return true
	}
	if e == nil || !e.ran || b.closing || b.saved || b.acked || b.cur != nil || b.prep != nil || len(b.queue) > 0 {
		return false
	}
	b.saving = make(chan struct{})
	b.tries++
	b.setExpires(a.Now())
	go func() {
		ctx, stop := context.WithTimeout(context.Background(), 2*packFor) // waiting for room included
		defer stop()
		go func() {
			select {
			case <-b.cancel: // the box is removed
				stop()
			case <-ctx.Done():
			}
		}()
		var pack func(context.Context, io.Writer) error
		if len(e.req.Collect) > 0 {
			pack = func(ctx context.Context, w io.Writer) error { return a.pack(ctx, b, e.req.Collect, w, !hurry) }
		}
		err := a.saveResult(ctx, e, pack, "")
		a.mu.Lock()
		close(b.saving)
		b.saving = nil
		if err != nil && !b.closing {
			log.Printf("%s: its result is not kept: %v", b.ID, err)
			b.why = err.Error()
		}
		b.saved = err == nil || b.tries >= packTries
		back := b.closing || !b.saved || a.Now().Before(b.expires)
		acked, holder := b.acked, e.req.Holder
		a.mu.Unlock()
		if acked {
			a.kept.drop(e.id, holder)
		} else if !back && !hurry {
			a.Close(b.ID, "client-lost", nobodyAsks)
		}
	}()
	return true
}

// endRest ends what the last command of a box left running, so that the packing of its files
// gets all the time there is. Only once: the second time would hit the packing for another.
func (a *Agent) endRest(b *boxState) error {
	b.sweeping.Lock()
	defer b.sweeping.Unlock()
	a.gate.join() // another agent would take it for done
	defer a.gate.leave()
	a.mu.Lock()
	old, last := b.swept, b.last
	b.swept = last // before the end of anything, for hPull
	a.mu.Unlock()
	if old == last {
		return nil
	}
	err := a.RT.KillAll(b.ID)
	if err != nil {
		a.mu.Lock()
		b.swept = old
		a.mu.Unlock()
		return fmt.Errorf("ending the task's processes: %w", err)
	}
	return nil
}

// pack writes the files of a task as one archive. That happens inside its container.
func (a *Agent) pack(ctx context.Context, b *boxState, paths []string, w io.Writer, alone bool) error {
	id := b.ID
	if alone {
		if err := a.endRest(b); err != nil {
			return err
		}
	}
	errs := &tail{}
	key := rand.Text()
	code, err := a.RT.Exec(ctx, id, ExecSpec{Args: append([]string{"box-tar", key, "/work"}, paths...), Stdout: w, Stderr: errs})
	if ctx.Err() != nil {
		if kerr := a.RT.KillPack(id, key); kerr != nil && a.RT.Alive(id) {
			log.Printf("%s: ending the packing: %v", id, kerr)
		}
		return ctx.Err()
	}
	if code == 137 {
		return errCut
	}
	if err != nil || code != 0 {
		if s := strings.TrimSpace(errs.String()); s != "" {
			return errors.New(s)
		}
		return fmt.Errorf("packing failed (%d, %v)", code, err)
	}
	return nil
}

// errCut is no fault of the files: something has killed everything in the box.
var errCut = errors.New("the packing was killed")

func (a *Agent) saveResult(ctx context.Context, e *execState, pack func(context.Context, io.Writer) error, why string) error {
	<-e.finished
	a.mu.Lock()
	now := a.Now()
	r := &keptRun{ID: e.id, Holder: e.req.Holder, Done: *e.done, Collect: e.req.Collect, Why: why, SavedMS: now.UnixMilli(), UntilMS: now.Add(keepFor).UnixMilli()}
	a.mu.Unlock()
	// Somebody may take the command over while its files are packed.
	return a.kept.save(ctx, r, e.log.path, pack, func(f func()) {
		a.mu.Lock()
		defer a.mu.Unlock()
		r.Holder = e.req.Holder
		f()
	})
}

// lastWord keeps at least how a command ended and what it printed, when its box is removed for
// another reason and its client has not said that it knows.
func (a *Agent) lastWord(b *boxState) {
	a.mu.Lock()
	e, saving, why := b.mine, b.saving, b.why
	a.mu.Unlock()
	if saving != nil {
		<-saving // it is cut short by now
	}
	a.mu.Lock()
	skip := e == nil || !e.ran || b.acked || a.kept.get(e.id) != nil
	a.mu.Unlock()
	if skip {
		return
	}
	if len(e.req.Collect) == 0 {
		why = ""
	} else if why == "" {
		why = "the box was removed before its files were packed"
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if err := a.saveResult(ctx, e, nil, why); err != nil {
		log.Printf("%s: its result is not kept: %v", b.ID, err)
	}
}

// endsLocked says that the command of a run has ended, and its files can be packed in a moment.
// Without any there is no hurry: Close keeps the rest.
func (a *Agent) endsLocked(b *boxState) bool {
	e := b.mine
	return e != nil && !e.ran && b.cur == e && len(e.req.Collect) > 0 && (e.over || a.unheard(e))
}

// putAllAway saves what has ended and nobody has yet, before the agent stops. What ends
// meanwhile is saved too, and beside the others: one of them may need all the time there is.
// All that still runs after it is lost.
func (a *Agent) putAllAway() {
	end := time.After(lastPack)
	for late := false; ; {
		busy := false
		a.mu.Lock()
		for _, b := range a.boxes {
			busy = !late && (a.putAwayLocked(b, true) || a.endsLocked(b)) || busy
		}
		if !busy {
			// In one step with the last look: what ended between the two would be done, and
			// its box removed with its files.
			for id, b := range a.boxes {
				for _, e := range []*execState{b.cur, b.prep} {
					if e == nil || e.over {
						continue
					}
					if a.cutLocked(e, "lost", a.ending); !e.over {
						_ = a.RT.KillNow(id) // at once: to remove the box takes longer, and is what counts
					}
				}
			}
			a.mu.Unlock()
			return
		}
		a.mu.Unlock()
		select {
		case <-time.After(100 * time.Millisecond):
		case <-end:
			late = true
		}
	}
}

// Drop is how the holder of a run says that it needs the box no more.
func (a *Agent) Drop(id, holder, result, reason string) *api.Fail {
	a.mu.Lock()
	b := a.boxes[id]
	if b != nil {
		if b.strangerLocked("", holder) || b.sharedLocked(holder) {
			closing := b.closing
			a.mu.Unlock()
			if closing {
				return api.Failf("not-found", "%s is gone", id)
			}
			return tookOver(id)
		}
		b.acked = true
	}
	a.mu.Unlock()
	if b == nil {
		if found, f := a.kept.drop(id, holder); found {
			return f
		}
	}
	f := a.Stop(id, result, reason)
	a.kept.drop(id, holder) // it may have been put away already
	return f
}

// Leave is the goodbye of a client that does not stay to the end. A command that has not
// started is taken off, or it would start for nobody.
func (a *Agent) Leave(id, exec, holder string) (*api.Leaving, *api.Fail) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b := a.boxes[id]
	if b == nil || b.closing {
		return nil, api.Failf("not-found", "%s is gone", id)
	}
	if b.strangerLocked(exec, holder) {
		return nil, tookOver(id)
	}
	if i := slices.IndexFunc(b.queue, func(e *execState) bool { return e.id == exec }); i >= 0 {
		a.dropLocked(b.queue[i], "stopped", 0, "its client left before the start")
	} else if e := b.cur; e != nil && e.id == exec {
		if !e.req.Survive {
			return nil, api.Failf("busy", "%s does not outlive its client", exec)
		}
		e.alone = a.Now()
		return &api.Leaving{State: api.LeavingRunning}, nil
	} else if a.logs[exec] != nil || a.kept.get(exec) != nil || b.mine != nil && b.mine.id == exec && b.mine.ran {
		a.putAwayLocked(b, false)
		return &api.Leaving{State: api.LeavingEnded}, nil
	}
	if !b.Keep {
		b.acked = true
		a.closeSoon(id, "stopped", "its client left before the start")
	}
	a.dispatchLocked()
	return &api.Leaving{State: api.LeavingDropped}, nil
}

// Fetch hands a command over to somebody who asks for its result. With mine it only answers
// the one who has it already.
func (a *Agent) Fetch(ctx context.Context, id, holder string, mine bool) (*api.Fetched, *api.Fail) {
	if !api.IDRe.MatchString(id) || holder == "" || len(holder) > 64 {
		return nil, api.Failf("bad-request", "bad task id or no holder")
	}
	box, _, named := strings.Cut(id, ".")
	ctx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	for asked := false; ; {
		a.mu.Lock()
		b := a.boxes[box]
		if b == nil {
			a.mu.Unlock()
			break
		}
		if !b.acked && mine && b.strangerLocked(id, holder) {
			a.mu.Unlock()
			return nil, tookOver(id)
		}
		there := !b.acked && b.mine != nil && b.mine.id == id && a.kept.get(id) != nil // only the box still takes its time
		if there && a.kept.holder(id) != holder {
			// It is put away already, so the new name goes to the disk before it counts here.
			a.mu.Unlock()
			if asked {
				return nil, tookOver(id) // somebody else was faster
			}
			asked = true
			if _, f := a.kept.hold(id, holder, mine); f != nil {
				return nil, f
			}
			continue
		}
		if there {
			b.mine.req.Holder = holder
		}
		if !b.closing && !b.acked {
			k, f := a.handOverLocked(b, id, named || mine, holder) // what is mine is never the last one of somebody else
			a.mu.Unlock()
			return k, f
		}
		a.mu.Unlock()
		if there {
			if r, f := a.kept.hold(id, holder, true); r != nil || f != nil {
				return fetched(r, f)
			}
		}
		select { // its result comes with its end
		case <-b.gone:
		case <-ctx.Done():
			return nil, api.Failf("busy", "%s is just being removed", id)
		}
	}
	if r, f := a.kept.hold(id, holder, mine); r != nil || f != nil {
		return fetched(r, f)
	}
	a.mu.Lock()
	gone := a.logs[id] == nil
	a.mu.Unlock()
	if gone {
		if d, err := a.remembered(id); err != nil {
			return nil, api.Failf("internal", "%v", err)
		} else if d != nil {
			return &api.Fetched{ID: id, Why: outputGone}, nil
		}
		return nil, api.Failf("not-found", "nothing is kept of %s: it was fetched long ago, expired or never existed", id)
	}
	return &api.Fetched{ID: id, Why: "its box is gone, and its files were delivered or not wanted"}, nil
}

// fetched is the answer for a result that has just got its holder.
func fetched(r *keptRun, f *api.Fail) (*api.Fetched, *api.Fail) {
	if f != nil {
		return nil, f
	}
	return &api.Fetched{ID: r.ID, Done: &r.Done, Collect: r.Collect, Files: r.Files, Why: r.Why, FilesSize: r.Size, UntilMS: r.UntilMS}, nil
}

func (a *Agent) handOverLocked(b *boxState, id string, named bool, holder string) (*api.Fetched, *api.Fail) {
	e := b.mine
	if b.execs == 0 {
		return nil, api.Failf("busy", "%s has no command yet", b.ID)
	}
	if b.Keep {
		if !named {
			if id = b.last; (b.cur == nil || strings.HasSuffix(id, ".0")) && len(b.queue) > 0 { // the last one has ended, or was ours
				id = b.queue[0].id
			}
		}
		if !b.named && b.holders[id] != holder {
			// The older client that made the box may still remove it, and gives no name that
			// could be refused: whoever took this over could lose the only copy of the files.
			return nil, api.Failf("busy", "%s belongs to an older berth, which may still remove it: berth logs %s shows the output, berth pull %s PATH brings files", b.ID, id, b.ID)
		}
		if e = b.heldLocked(id); e == nil {
			if a.logs[id] == nil || strings.HasSuffix(id, ".0") {
				return nil, api.Failf("not-found", "nothing is kept of %s", id)
			}
			b.holders[id] = holder
			return &api.Fetched{ID: id, Live: true, Keep: true}, nil // it has ended
		}
		if e.req.Survive {
			b.holders[id] = holder
		} else {
			e = nil
		}
	}
	if e == nil || named && e.id != id {
		return nil, api.Failf("busy", "%s ends with its client: berth logs %s --follow shows its output", b.ID, b.ID)
	}
	e.req.Holder, e.alone = holder, time.Time{}
	if e.own {
		e.expires = a.Now().Add(lease)
	}
	a.touchLocked(b)
	return &api.Fetched{ID: e.id, Live: true, Keep: b.Keep, Collect: e.req.Collect}, nil
}

func (k *keeper) holder(id string) string {
	if k == nil {
		return ""
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if r := k.runs[id]; r != nil {
		return r.Holder
	}
	return ""
}

// hKept sends the archive of a result.
func (a *Agent) hKept(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	k := a.kept.get(id)
	if k == nil || !k.Files {
		return api.Failf("not-found", "no files are kept of %s", id)
	}
	if h := r.Header.Get(api.HolderHeader); h != "" && h != a.kept.holder(id) {
		return tookOver(id)
	}
	f, err := os.Open(a.kept.path(id, "files"))
	if err != nil {
		return api.Failf("not-found", "no files are kept of %s", id)
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Content-Length", fmt.Sprint(k.Size))
	_, _ = io.CopyN(w, f, k.Size) // a short body tells the client
	return nil
}
