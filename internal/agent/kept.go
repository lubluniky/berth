package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// The results that nobody has taken yet: a directory for each command with how it ended, its
// output and one archive of its files. It is made under another name and gets its own in one
// step, so what is there is whole. The disk is only touched without a lock.

const (
	keepFor    = 24 * time.Hour
	keepEach   = 1 << 30 // of one task, output included
	keepAll    = 5 << 30 // of all tasks; less on a small disk
	keepCount  = 1000
	leastRoom  = 1 << 20
	unfinished = ".new-"
)

type keptRun struct {
	ID      string   `json:"id"`
	Holder  string   `json:"holder"`
	Done    api.Done `json:"done"`
	Collect []string `json:"collect,omitempty"`
	Files   bool     `json:"files"`
	Why     string   `json:"why,omitempty"` // there are none
	Size    int64    `json:"size"`          // of the archive
	Output  int64    `json:"output"`
	SavedMS int64    `json:"saved_ms"`
	UntilMS int64    `json:"until_ms"`

	got bool // somebody has it: the first to go when there is no room
	log *execLog
}

type keeper struct {
	dir       string
	all, each int64
	room      func() int64 // what the disk itself still has for this; nil: enough
	noting    sync.Mutex   // held while a result gets another holder
	mu        sync.Mutex
	runs      map[string]*keptRun
	booked    int64 // for archives that are being written
	change    chan struct{}
	looked    time.Time
}

var errNoRoom = errors.New("the server has no room left for the files of tasks that nobody has fetched")

// KeepResults gives the agent a directory for the results of tasks whose client is gone.
// Without it no command outlives its client. dir must be on the same disk as the logs.
func (a *Agent) KeepResults(dir string) error {
	k := &keeper{dir: dir, all: min(keepAll, int64(a.Cfg.DiskGB)<<30/20), each: keepEach, runs: map[string]*keptRun{}, change: make(chan struct{})}
	k.room = func() int64 {
		var st syscall.Statfs_t
		if err := syscall.Statfs(dir, &st); err != nil {
			return 0
		}
		return int64(st.Bavail-min(st.Bavail, st.Blocks/20)) * int64(st.Bsize)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		r, err := k.load(e.Name())
		if err != nil {
			log.Printf("dropping the result %s: %v", e.Name(), err)
			if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
			continue
		}
		k.runs[r.ID] = r
	}
	a.kept = k
	return nil
}

func (k *keeper) path(id string, f ...string) string {
	return filepath.Join(append([]string{k.dir, id}, f...)...)
}

func (k *keeper) load(name string) (*keptRun, error) {
	if !api.IDRe.MatchString(name) {
		return nil, errors.New("not finished")
	}
	b, err := os.ReadFile(k.path(name, "meta.json"))
	if err != nil {
		return nil, err
	}
	r := &keptRun{}
	if err := json.Unmarshal(b, r); err != nil {
		return nil, err
	}
	if r.ID != name {
		return nil, fmt.Errorf("it is about %q", r.ID)
	}
	if r.Files {
		if fi, err := os.Stat(k.path(name, "files")); err != nil || fi.Size() != r.Size {
			return nil, fmt.Errorf("its files are not whole (%v)", err)
		}
	}
	_, err = os.Stat(k.path(name, "got"))
	r.got = err == nil
	if b, err := os.ReadFile(k.path(name, "holder")); err == nil {
		r.Holder = string(b)
	}
	r.log = k.output(r)
	return r, nil
}

// output makes the kept output readable like that of a live command.
func (k *keeper) output(r *keptRun) *execLog {
	exit, _ := json.Marshal(r.Done)
	return &execLog{path: k.path(r.ID, "output"), size: r.Output, done: true, exit: exit, change: make(chan struct{})}
}

func (k *keeper) get(id string) *keptRun {
	if k == nil {
		return nil
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.runs[id]
}

func (k *keeper) usedLocked() (n int64) {
	for _, r := range k.runs {
		n += r.Size + r.Output
	}
	return
}

func (k *keeper) wakeLocked() {
	close(k.change)
	k.change = make(chan struct{})
}

// oldestLocked is the result that is missed the least.
func (k *keeper) oldestLocked(onlyGot bool) (old *keptRun) {
	for _, r := range k.runs {
		if r.got || !onlyGot {
			if old == nil || r.got && !old.got || r.got == old.got && r.SavedMS < old.SavedMS {
				old = r
			}
		}
	}
	return
}

// book sets room aside for one result, before the first byte of it is written. When others
// have booked and may not need it all, it waits for them.
func (k *keeper) book(ctx context.Context) (int64, error) {
	for {
		disk := k.each
		if k.room != nil {
			disk = k.room() // a disk that hangs holds up nobody else
		}
		k.mu.Lock()
		left, drop := k.clearLocked(k.all-k.usedLocked()-k.booked, k.each)
		n := min(k.each, left)
		if k.room != nil {
			n = min(n, disk-k.booked)
		}
		wait := n < k.each && k.booked > 0
		if !wait && n >= leastRoom {
			k.booked += n
		}
		change := k.change
		k.mu.Unlock()
		for _, id := range drop {
			k.delete(id)
		}
		if !wait {
			if n < leastRoom {
				return 0, errNoRoom
			}
			return n, nil
		}
		select {
		case <-change:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// bookOutput sets room aside for output alone, or says no at once: a box may be about to go,
// and nobody waits for those who pack files. What they have booked is the most that they can
// need, and does not count here. Nor is the disk asked, where the output is already.
func (k *keeper) bookOutput(n int64) bool {
	k.mu.Lock()
	left, drop := k.clearLocked(k.all-k.usedLocked(), n)
	fits := n <= left
	if fits {
		k.booked += n
	}
	k.mu.Unlock()
	for _, id := range drop {
		k.delete(id)
	}
	return fits
}

// clearLocked forgets results that somebody has, the oldest first, until there is room for n.
// Their files are for the caller to delete.
func (k *keeper) clearLocked(left, n int64) (int64, []string) {
	var drop []string
	for left < n {
		r := k.oldestLocked(true)
		if r == nil {
			break
		}
		delete(k.runs, r.ID)
		drop = append(drop, r.ID)
		left += r.Size + r.Output
	}
	return left, drop
}

func (k *keeper) unbook(n int64) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.booked -= n
	k.wakeLocked()
}

// save writes one result down. pack, if there is one, writes the archive; the result is kept
// without files when that fails, and Why says so. How a command ended is kept in any case, and
// its output unless others have taken all the room.
//
// own calls its argument while the holder of the command cannot change, with r.Holder up to date.
func (k *keeper) save(ctx context.Context, r *keptRun, output string, pack func(ctx context.Context, w io.Writer) error, own func(func())) error {
	tmp := k.path(unfinished + r.ID)
	defer os.RemoveAll(tmp)
	if err := errors.Join(os.RemoveAll(tmp), os.Mkdir(tmp, 0o700)); err != nil {
		return err
	}
	size := int64(0)
	fi, bad := os.Stat(output)
	if bad == nil {
		size = fi.Size()
	}
	var room int64
	var full error
	if pack != nil {
		if room, full = k.book(ctx); full != nil && !errors.Is(full, errNoRoom) {
			return full
		}
	}
	if room == 0 && k.bookOutput(size) {
		room = size
	}
	defer k.unbook(room)
	r.Output, r.Size, r.Files = 0, 0, false
	if bad == nil && size <= room {
		// A second name for the same file: it costs nothing, and outlives the log.
		if bad = os.Link(output, filepath.Join(tmp, "output")); bad == nil {
			r.Output = size
		}
	}
	if bad != nil {
		log.Printf("%s: its output is not kept: %v", r.ID, bad)
		r.Why = strings.TrimPrefix(r.Why+"; its output could not be kept", "; ")
	} else if r.Output < size {
		r.Why = strings.TrimPrefix(r.Why+"; there was no room for its output", "; ")
	}
	if pack != nil {
		err := full
		if err == nil {
			r.Size, err = writeCapped(ctx, filepath.Join(tmp, "files"), room-r.Output, pack)
		}
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, errCut) {
				return err
			}
			r.Why = cut(strings.TrimPrefix(strings.TrimSpace(err.Error()), "berth: "), 300)
		} else {
			r.Files = true
		}
	}
	if r.Output == 0 {
		if err := os.WriteFile(filepath.Join(tmp, "output"), nil, 0o600); err != nil {
			return err
		}
	}
	var b []byte
	own(func() { b, _ = json.Marshal(r) })
	written := r.Holder
	if err := writeSynced(filepath.Join(tmp, "meta.json"), b); err != nil {
		return err
	}
	if ctx.Err() != nil { // its owner came back for it, or the box is gone
		return ctx.Err()
	}
	if err := errors.Join(syncDir(tmp), os.RemoveAll(k.path(r.ID)), os.Rename(tmp, k.path(r.ID)), syncDir(k.dir)); err != nil {
		return err
	}
	r.log = k.output(r)
	var drop []string
	for found := false; !found; {
		own(func() {
			if r.Holder != written {
				return
			}
			found = true
			k.mu.Lock()
			defer k.mu.Unlock()
			k.runs[r.ID] = r
			for len(k.runs) > keepCount {
				o := k.oldestLocked(false)
				delete(k.runs, o.ID)
				drop = append(drop, o.ID)
			}
		})
		if !found { // somebody has taken it over since: that name has to be on the disk first
			written = r.Holder
			if err := k.write(r.ID, "holder", written); err != nil {
				k.delete(r.ID)
				return err
			}
		}
	}
	for _, id := range drop {
		k.delete(id)
	}
	return nil
}

// writeCapped counts what is really written. The sizes that an archive names are the word of
// a task.
func writeCapped(ctx context.Context, path string, most int64, pack func(ctx context.Context, w io.Writer) error) (int64, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	pctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer time.AfterFunc(packFor, func() { cancel(fmt.Errorf("packing its files took longer than %s", packFor)) }).Stop()
	c := &capped{w: f, left: most, over: func() { cancel(fmt.Errorf("its files are too many to keep: over %d MB packed", most>>20)) }}
	err = pack(pctx, c)
	if pctx.Err() != nil {
		err = context.Cause(pctx)
	}
	if err == nil {
		err = f.Sync()
	}
	if err = cmp.Or(err, f.Close()); err != nil {
		os.Remove(path)
		return 0, err
	}
	return most - c.left, nil
}

type capped struct {
	w    io.Writer
	left int64
	over func()
}

func (c *capped) Write(p []byte) (int, error) {
	if int64(len(p)) > c.left {
		c.over()
		return 0, errNoRoom
	}
	n, err := c.w.Write(p)
	c.left -= int64(n)
	return n, err
}

func writeSynced(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	return errors.Join(err, f.Sync(), f.Close())
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func (k *keeper) delete(id string) {
	if err := os.RemoveAll(k.path(id)); err != nil {
		log.Printf("the result %s is not deleted: %v", id, err)
	}
}

// drop forgets a result, if it is still that of holder. "" speaks for the server.
func (k *keeper) drop(id, holder string) (found bool, f *api.Fail) {
	if k == nil {
		return false, nil
	}
	k.mu.Lock()
	r := k.runs[id]
	if r == nil || holder != "" && r.Holder != holder {
		k.mu.Unlock()
		if r == nil {
			return false, nil
		}
		return true, tookOver(id)
	}
	delete(k.runs, id)
	k.wakeLocked()
	k.mu.Unlock()
	k.delete(id)
	return true, nil
}

// hold gives a result to a new holder, and the one before gets no say in it any more. With mine
// only the one who has it already gets it. Without a result both answers are nil.
//
// The name is on the disk before it counts: after a restart nobody else may be the holder.
func (k *keeper) hold(id, holder string, mine bool) (*keptRun, *api.Fail) {
	if k == nil {
		return nil, nil
	}
	k.noting.Lock() // only who has it changes a holder
	defer k.noting.Unlock()
	r := k.get(id)
	if r == nil {
		return nil, nil
	}
	if who := k.holder(id); who != holder {
		if mine {
			return nil, tookOver(id)
		}
		if err := k.write(id, "holder", holder); err != nil {
			if k.get(id) == nil {
				return nil, nil // deleted meanwhile
			}
			return nil, api.Failf("internal", "the server could not write down who has %s now, so nothing has changed: %v", id, err)
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.runs[id] != r {
		return nil, nil
	}
	r.Holder = holder
	c := *r
	return &c, nil
}

// taken marks a result as delivered. It stays until its time is up or the room is needed.
func (k *keeper) taken(id, holder string) *api.Fail {
	if k == nil {
		return api.Failf("not-found", "nothing is kept of %s", id)
	}
	k.mu.Lock()
	r := k.runs[id]
	switch {
	case r == nil:
		k.mu.Unlock()
		return api.Failf("not-found", "nothing is kept of %s", id)
	case r.Holder != holder:
		k.mu.Unlock()
		return tookOver(id)
	}
	r.got = true
	k.wakeLocked()
	k.mu.Unlock()
	_ = k.write(id, "got", "") // without it the result only stays for longer
	return nil
}

// write puts a small note beside a result, for the next start of the agent.
func (k *keeper) write(id, name, s string) error {
	_, err := WriteFileAtomic(k.path(id, name), []byte(s), 0o600)
	if err != nil {
		log.Printf("%s: %v", id, err)
	}
	return err
}

// sweep deletes what has been there for long enough.
func (k *keeper) sweep(now time.Time) {
	if k == nil {
		return
	}
	k.mu.Lock()
	var old []string
	if now.Sub(k.looked) >= time.Minute || now.Before(k.looked) {
		k.looked = now
		for id, r := range k.runs {
			// The second is for a clock that was wrong when it was written down.
			if now.UnixMilli() >= r.UntilMS || r.UntilMS > now.Add(2*keepFor).UnixMilli() {
				old = append(old, id)
				delete(k.runs, id)
			}
		}
		if len(old) > 0 {
			k.wakeLocked()
		}
	}
	k.mu.Unlock()
	if len(old) > 0 {
		slices.Sort(old)
		log.Printf("nobody has fetched these in time, deleted: %s", strings.Join(old, " "))
		go func() {
			for _, id := range old {
				k.delete(id)
			}
		}()
	}
}
