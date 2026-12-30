package client

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// Exit codes of berth itself. A command's own code passes through unchanged.
const (
	ExitUsage   = 2
	ExitNoRoom  = api.ExitNoRoom // nothing free in time and no fallback
	ExitSecrets = 77             // the tree was refused
	ExitBerth   = 125
)

type RunOptions struct {
	Command  string
	As       string
	CPU      int
	MemMB    int
	DiskGB   int
	Files    string // memory, disk or auto
	Image    string
	Timeout  time.Duration
	Wait     time.Duration
	Boat     string // auto, only, never
	Env      map[string]string
	Exclude  []string
	Allow    []string
	Collect  []string
	Out      string
	MaxTree  int64
	Cwd      string
	Clone    string
	NoTree   bool
	Remember bool // keep Exclude and Allow for this project
	NoCache  bool
	Fresh    bool  // throw the project's cache away first
	MaxPull  int64 // largest set of collected files, bytes
	NoRetry  bool
	GitInit  bool
	Root     bool
	Keep     bool
	Hold     time.Duration
	Own      bool            // nobody else runs on its cores
	Urgent   bool            // in front of what came up to five minutes earlier
	Cores    bool            // from the first command on a kept box keeps its cores
	Prefer   []string        // servers to try first
	Only     []string        // servers to use
	NoExec   bool            // berth up: create and fill the box only
	OnBox    func(id string) // called when a box is ready to use
	Quiet    bool
	Stdin    *Stdin      // the input of the command, or nil
	snapshot *os.File    // the checked tree; it has no name on the disk
	large    []tree.File // what of it is worth keeping on a server
	pieces   []tree.Piece
	project  string
	cacheKey string
	treesKey string // the cache with the pieces of this tree, also when the box does not get it
}

// ExitError carries an exit code to main.
type ExitError struct {
	Code int
	Err  error
	Task string // it may still run, or its result is kept: berth fetch brings it
}

func (e *ExitError) Error() string {
	if e.Err == nil {
		return ""
	}
	return e.Err.Error()
}
func (e *ExitError) Unwrap() error { return e.Err }

func exitf(code int, format string, a ...any) error {
	return &ExitError{Code: code, Err: fmt.Errorf(format, a...)}
}

// note prints one message. Parts of it may come from a task or a server, so nothing in
// it may talk to the terminal or look like another message.
func note(format string, a ...any) {
	fmt.Fprintln(os.Stderr, "berth: "+strings.ReplaceAll(plain(fmt.Sprintf(format, a...)), "\n", "\n       "))
}

// Complain prints an error the way note does: its text may hold words of a task.
func Complain(err error) { note("%v", err) }

type pauses struct {
	rankGrace, spareGrace time.Duration
	preferFor             time.Duration
	retryBase, retryStep  time.Duration
}

func (p pauses) retry(j byte) time.Duration {
	return p.retryBase + time.Duration(j)*p.retryStep
}

type runner struct {
	pauses  pauses
	guest   bool     // the box is on a spare server
	can     []string // features of the server that has the box
	cfg     *Config
	o       *RunOptions
	conns   map[string]*Conn
	bad     map[string]string // server -> why it cannot take this task at all
	avoid   map[string]bool   // servers that lost this task before: only if nothing else is left
	reqID   string
	mu      sync.Mutex
	asked   map[string]bool   // servers with an open question about their state
	silent  map[string]string // server -> why the last question got no answer
	late    map[string]reply  // server -> its answer that came after the round had gone on
	asking  context.Context   // ends with the run
	stop    context.CancelFunc
	bg      sync.WaitGroup   // the open questions; they end with asking
	leaving sync.WaitGroup   // goodbyes to servers that did not get the task
	queued  map[string]*Conn // servers that have this task in their queue, or maybe a box for it
	unsure  map[string]bool  // servers whose answer to the last booking was lost
	stood   bool             // some server had a queue or a box for this run
	brief   time.Duration    // how long a task waits for a fleet that it has never seen alive
	place   time.Time        // when it first asked for room; a command that has run begins anew
	waited  time.Duration    // for room and for cores since then: that comes off --wait
	last    bool             // it has waited long enough: only cores that are free now will do
	told    map[string]bool  // boxes that remind has named
	early   early            // files that go before the task

	tooSmall bool                       // a preferred server in bad refused the size
	pending  map[string]<-chan struct{} // until the late booking there has been withdrawn
}

// remindAfter is how long a kept box may stand idle before its owner hears of it.
const remindAfter = 10 * time.Minute

// remind names the boxes that somebody of this name has kept and does not use. They hold
// memory and the package cache of the project, and are easily forgotten.
func (r *runner) remind(s *api.ServerStatus) {
	if r.o.Quiet {
		return
	}
	now := time.Now()
	for _, b := range s.Boxes {
		idle := now.Sub(time.UnixMilli(b.IdleMS))
		if b.IdleMS == 0 || idle < remindAfter || b.Agent != r.o.As || b.Client != r.cfg.Client || !ownID(b.ID, s.Machine.Name) || r.told[b.ID] {
			continue
		}
		if r.told == nil {
			r.told = map[string]bool{}
		}
		r.told[b.ID] = true
		note("your %s has stood idle for %d minutes and will be removed at %s. Not needed any more: berth rm %s", b.ID, int(idle.Minutes()), time.UnixMilli(b.ExpiresMS).Format("15:04"), b.ID)
	}
}

func newRunner(ctx context.Context, cfg *Config, o *RunOptions) *runner {
	// A measurement is about a particular machine, even in old scripts.
	if len(o.Prefer) > 0 && (o.Own || o.Cores) {
		pinned := *o
		pinned.Only, pinned.Prefer = o.Prefer, nil
		o = &pinned
	}
	r := &runner{cfg: cfg, o: o, conns: map[string]*Conn{}, bad: map[string]string{}, avoid: map[string]bool{}, asked: map[string]bool{}, silent: map[string]string{}, late: map[string]reply{}, queued: map[string]*Conn{}, unsure: map[string]bool{}, brief: 20 * time.Second}
	r.pauses = cmp.Or(cfg.pauses, pauses{rankGrace: rankGrace, spareGrace: spareGrace, retryBase: 1500 * time.Millisecond, retryStep: 4 * time.Millisecond})
	r.asking, r.stop = context.WithCancel(ctx)
	for _, s := range cfg.Servers {
		if o.mayUse(s.Name) {
			r.conns[s.Name] = Dial(s, cfg.Client)
		}
	}
	return r
}

func (o *RunOptions) mayUse(server string) bool {
	return len(o.Only) == 0 || slices.Contains(o.Only, server)
}

// reread follows the list of servers while the task waits: one that was taken off gets no
// task, a new one may. A list that cannot be read changes nothing.
func (r *runner) reread() {
	cfg, err := r.cfg.again()
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for n, c := range r.conns {
		s := cfg.Server(n)
		if s != nil && s.Addr == c.Server.Addr && s.UseShell == c.Server.UseShell && slices.Equal(s.Shell, c.Server.Shell) {
			continue
		}
		delete(r.conns, n)
		delete(r.bad, n)
		delete(r.asked, n)
		delete(r.silent, n)
		delete(r.late, n)
		// With only another way to the same server the place in its queue stays.
		bye := s == nil && r.queued[n] != nil
		if s == nil {
			delete(r.queued, n)
			delete(r.unsure, n)
		}
		id := r.reqID // the next try has another one
		cleaned := r.pending[n]
		r.leaving.Go(func() {
			if cleaned != nil {
				<-cleaned // the probe still needs c for its goodbye
			}
			if bye {
				r.goodbye(c, id)
			}
			c.Close()
		})
	}
	for _, s := range cfg.Servers {
		if r.conns[s.Name] == nil && r.o.mayUse(s.Name) {
			r.conns[s.Name] = Dial(s, r.cfg.Client)
			if r.queued[s.Name] != nil {
				r.queued[s.Name] = r.conns[s.Name]
			}
		}
	}
}

// goodbye takes the task out of the queue of a server, and a box that we never heard of with it.
func (r *runner) goodbye(c *Conn, request string) {
	_ = c.bye(context.WithoutCancel(r.asking), 8*time.Second, "/v1/wait/"+request)
}

func (r *runner) close() {
	r.leaving.Wait()
	r.stop()
	r.bg.Wait()
	for _, c := range r.conns {
		r.leaving.Go(c.Close)
	}
	r.leaving.Wait()
}

// errRetry marks a run that ended through no fault of the command.
type errRetry struct{ why string }

func (e errRetry) Error() string { return e.why }

func noRetry(why string) error {
	if strings.Contains(why, api.MemoryStop) {
		why += ". Berth will not retry automatically."
	}
	return exitf(ExitBerth, "%s", why)
}

// errNoCores ends a try whose files are on a server that had no cores for it in time. The
// server has taken the command off its queue, so it cannot start there any more.
type errNoCores struct{ why string }

func (e errNoCores) Error() string { return e.why }

func randID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Run does the whole job and returns the exit code of the command.
func Run(ctx context.Context, cfg *Config, o *RunOptions) error {
	if len(o.Collect) > 0 {
		// Now, not after half an hour of work.
		if err := checkDest(o.Out); err != nil {
			return exitf(ExitUsage, "%v", err)
		}
	}
	if err := o.prepare(cfg); err != nil {
		return err
	}
	if o.snapshot != nil {
		defer o.snapshot.Close()
	}
	r := newRunner(ctx, cfg, o)
	defer r.close()
	for _, n := range slices.Concat(o.Only, o.Prefer) {
		if r.conns[n] == nil {
			return cfg.unknown(n)
		}
	}
	if o.Boat == "only" {
		return runOnBoat(ctx, o)
	}
	for attempt := 1; ; attempt++ {
		r.reqID = randID()
		ended(ctx, nil)
		named(ctx, "")
		asked := time.Now()
		c, box, err := r.acquire(ctx)
		waitedFor(ctx, time.Since(asked))
		var none errNoCores
		if err == nil {
			err = r.use(ctx, c, box)
			if errors.As(err, &none) && !r.last {
				r.last = true
				note("%s; looking for a server that has some now", none.why)
				continue
			}
		} else if x := (*ExitError)(nil); errors.As(err, &x) && x.Code == ExitNoRoom {
			none.why = x.Error()
		}
		if none.why != "" {
			if r.boatAllowed() {
				note("%s; going to Boat", none.why)
				return runOnBoat(ctx, o)
			}
			return exitf(ExitNoRoom, "%s", none.why)
		}
		var again errRetry
		if !errors.As(err, &again) {
			return err
		}
		if ctx.Err() != nil {
			return exitf(130, "interrupted")
		}
		if o.NoRetry || attempt >= 3 {
			return noRetry(again.why)
		}
		r.avoid[c.Server.Name] = true
		if strings.Contains(again.why, api.MemoryStop) {
			note("%s. Berth will retry automatically.", again.why)
		} else {
			note("%s; starting over", again.why)
		}
	}
}

func (r *runner) boatAllowed() bool {
	return r.o.Boat == "auto" && !r.cfg.NoBoat && !r.o.Keep && !r.o.NoExec
}

func (o *RunOptions) prepare(cfg *Config) error {
	for k, v := range o.Env {
		if !api.EnvRe.MatchString(k) {
			return exitf(ExitUsage, "bad variable name %q", k)
		}
		if what, bad := tree.EnvFinding(k, v); bad {
			return exitf(ExitSecrets, "refusing to send variable %s: %s. Tasks get no credentials; use test values", k, what)
		}
	}
	if what, _, bad := tree.ScanContent([]byte(o.Command + "\n")); bad {
		return exitf(ExitSecrets, "refusing to send the command: it contains a %s", what)
	}
	image := o.Image
	switch {
	case o.Clone != "":
		addr, ref, _ := strings.Cut(o.Clone, "#")
		u, err := url.Parse(addr)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
			return exitf(ExitUsage, "--clone takes a public https:// address without a login, optionally with #branch-or-tag")
		}
		key := tree.CleanURL(u.String())
		o.project = strings.TrimSuffix(filepath.Base(key), ".git")
		// Never the same cache as a checkout of the owner's, and one per branch: a pull
		// request must not leave anything for the main branch to pick up.
		o.cacheKey = tree.CacheKey("clone", key, ref, image)
	case o.NoTree:
		o.project = "-" // no project, so no cache either; that makes the command nobody else's
	default:
		dir := cmp.Or(o.Cwd, ".")
		dir, err := filepath.Abs(dir)
		if err != nil {
			return err
		}
		repo, err := tree.FindRepo(dir)
		if err != nil {
			return exitf(ExitUsage, "%v", err)
		}
		if old := cfg.Trees[repo.Key]; len(old.Exclude)+len(old.Allow) > 0 {
			o.Exclude, o.Allow = union(old.Exclude, o.Exclude), union(old.Allow, o.Allow)
			if !o.Quiet {
				note("remembered for %s: %d left out, %d allowed", repo.Project, len(old.Exclude), len(old.Allow))
			}
		}
		cache, err := cacheDir()
		if err != nil {
			return err
		}
		sweepSnapshots(cache)
		f, err := tempFile()
		if err != nil {
			return err
		}
		sum, err := tree.Snapshot(f, repo.Root, tree.Options{Exclude: o.Exclude, Allow: o.Allow, MaxBytes: o.MaxTree})
		size, _ := f.Seek(0, io.SeekCurrent)
		if err != nil {
			f.Close()
			var s *tree.SecretError
			if errors.As(err, &s) {
				return exitf(ExitSecrets, "%v", err)
			}
			return exitf(ExitBerth, "%v", err)
		}
		o.snapshot, o.large, o.pieces, o.project, o.Cwd = f, sum.Large, sum.Pieces, repo.Project, repo.Sub
		if o.Remember {
			if cfg.Trees == nil {
				cfg.Trees = map[string]Choice{}
			}
			cfg.Trees[repo.Key] = Choice{Exclude: o.Exclude, Allow: o.Allow}
			if err := cfg.Save(); err != nil {
				return err
			}
		}
		o.cacheKey = tree.CacheKey("tree", repo.Key, image)
		o.treesKey = o.cacheKey
		if !o.Quiet {
			note("%s: %d files, %s (%s packed)", o.project, sum.Files, human(sum.Bytes), human(size))
			for _, a := range sum.Allowed {
				note("sending %s although it %s", a.Path, a.What)
			}
			for _, d := range sum.Marked {
				note("left out %s: it holds %s", d, tree.Marker)
			}
		}
	}
	if o.NoCache {
		o.cacheKey = ""
	}
	return nil
}

func union(a, b []string) []string {
	out := slices.Concat(a, b)
	slices.Sort(out)
	return slices.Compact(out)
}

// sweepSnapshots removes what killed clients have left: directories for Boat, which carry
// the number of their process, and trees of older clients, which did not unlink them.
func sweepSnapshots(dir string) {
	old, _ := filepath.Glob(filepath.Join(dir, "tree-*"))
	for _, p := range old {
		var pid int
		if n, _ := fmt.Sscanf(filepath.Base(p), "tree-boat-%d-", &pid); n == 1 && pid > 0 && errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			os.RemoveAll(p)
		} else if fi, err := os.Stat(p); err == nil && time.Since(fi.ModTime()) > 24*time.Hour {
			os.RemoveAll(p)
		}
	}
}

func human(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	}
	return fmt.Sprintf("%d KB", (n+1023)>>10)
}

type candidate struct {
	c     *Conn
	score float64
	guest bool
	can   []string  // its features
	late  bool      // it takes files before it has cores for the command
	now   bool      // and would have them now
	inBox bool      // can take the files while the task waits for cores
	ready bool      // open and reports enough free room, including cores
	no    *api.Fail // asking it for a box is no use now
	nr    int       // its place in the round
}

// atOnce says that a box there comes with cores, and not with a place in the queue for them.
func (c candidate) atOnce() bool { return !c.late || c.now }

const (
	// rankGrace is how long the other servers get once a main one has answered that can
	// take the task.
	rankGrace = 700 * time.Millisecond
	// spareGrace is how long they get when it cannot: the first login to a spare server
	// takes 2 to 3 s. One that needs even longer is not waited for again.
	spareGrace = 4 * time.Second
)

type reply struct {
	name   string
	s      *api.ServerStatus
	err    error
	silent bool // it did not answer last time either, so nobody waits for it
}

// rank asks every server at once and orders those that answered, best first. A server that
// is down must not hold up a task that another one can take: its question stays open in
// the background, and from then on nobody waits for it until it answers.
func (r *runner) rank(ctx context.Context, first ...string) (list []candidate, problems []string) {
	replies := make(chan reply, len(r.conns))
	open := map[string]bool{}
	for n, c := range r.conns {
		if r.bad[n] != "" || len(first) > 0 && !slices.Contains(first, n) {
			continue
		}
		r.mu.Lock()
		silent, asked := r.silent[n], r.asked[n]
		late, came := r.late[n]
		delete(r.late, n)
		r.asked[n] = asked || !came
		r.mu.Unlock()
		if came {
			open[n] = true
			replies <- late
			continue
		}
		if silent != "" {
			problems = append(problems, silent)
		} else {
			open[n] = true
		}
		if asked {
			continue
		}
		r.bg.Go(func() {
			ctx, cancel := context.WithCancel(r.asking)
			defer cancel()
			defer context.AfterFunc(c.gone, cancel)()
			at := time.Now()
			s, err := c.Status(ctx, 6*time.Second, r.o.cacheKey)
			r.mu.Lock()
			if r.conns[n] != c { // taken off the list meanwhile
				r.mu.Unlock()
				return
			}
			// If the round that asked has gone on, the answer is for the next one. Over a slow
			// link every answer comes late, and such a server would never get a task.
			if err == nil {
				r.late[n] = reply{n, s, nil, false}
				r.remind(s)
			}
			r.asked[n] = false
			if errors.Is(err, ErrLink) {
				r.silent[n] = err.Error()
			} else if time.Since(at) < r.pauses.spareGrace {
				r.silent[n] = ""
			}
			r.mu.Unlock()
			replies <- reply{n, s, err, silent != ""}
		})
	}
	var grace, patience, arrived <-chan time.Time
	goOn := func() {
		for _, n := range slices.Sorted(maps.Keys(open)) {
			why := n + " has not answered yet"
			r.mu.Lock()
			if r.asked[n] {
				r.silent[n] = why
			}
			r.mu.Unlock()
			problems = append(problems, why)
		}
		clear(open)
	}
	for len(open) > 0 {
		select {
		case a := <-replies:
			delete(open, a.name)
			r.mu.Lock()
			delete(r.late, a.name) // this round has it
			r.mu.Unlock()
			if a.err != nil {
				if api.CodeOf(a.err) == "denied" {
					r.bad[a.name] = a.err.Error()
				} else if !a.silent {
					problems = append(problems, a.err.Error())
				}
				continue
			}
			guest := a.s.Machine.Class == "guest"
			if guest && r.o.foreign() {
				r.bad[a.name] = a.name + " runs live services and takes no foreign code (--clone, --no-cache)"
				continue
			}
			if guest && r.o.Keep && len(r.o.Only) == 0 {
				// It would hold cores and memory there for hours.
				r.bad[a.name] = a.name + " is a spare server; to keep a box there use --only " + a.name
				continue
			}
			if guest && len(r.o.Prefer) > 0 && !slices.Contains(r.o.Prefer, a.name) {
				r.bad[a.name] = a.name + " is a spare server outside --on"
				continue
			}
			v := score(a.s, r.o)
			if r.avoid[a.name] {
				v -= 50
			}
			no := r.o.useless(a.name, &a.s.Machine)
			if r.unsure[a.name] {
				no = nil // what fills it may be our own box: asking again brings that
			}
			late := !guest && slices.Contains(a.s.Features, api.LateCores)
			now := r.takes(a.s.Machine.Free, true)
			accepts := r.o.open(&a.s.Machine)
			ready := accepts && (now || a.s.Machine.Free == nil)
			room := ready || accepts && r.takes(a.s.Machine.Free, false)
			list = append(list, candidate{r.conns[a.name], v, guest, a.s.Features, late, late && now, late && room, ready, no, 0})
			// A quick answer from a spare server is no reason to pass over a main one.
			if accepts && !guest {
				if grace == nil && room { // older agents do not say
					grace = time.After(r.pauses.rankGrace)
				} else if patience == nil {
					patience = time.After(r.pauses.spareGrace)
				}
			}
		case <-grace:
			goOn()
		case <-patience:
			goOn()
		case x := <-r.early.news:
			if r.early.hear(x) { // the link is free now, so who still says nothing is not just slow
				arrived = time.After(time.Second)
			}
		case <-arrived:
			goOn()
		case <-ctx.Done():
			return nil, nil
		}
	}
	slices.SortFunc(list, func(a, b candidate) int {
		return cmp.Or(cmp.Compare(b.score, a.score), cmp.Compare(a.c.Server.Name, b.c.Server.Name))
	})
	slices.Sort(problems)
	return
}

// foreign code is what nobody here vouches for.
func (o *RunOptions) foreign() bool { return o.NoCache || o.Clone != "" }

func (o *RunOptions) size() *api.BoxRequest {
	return &api.BoxRequest{CPU: o.CPU, MemMB: o.MemMB, DiskGB: o.DiskGB, Files: o.Files, LateCores: true}
}

// takes says whether a server would give the task a box, and with now also cores.
func (r *runner) takes(f *api.Free, now bool) bool {
	if f == nil {
		return false
	}
	q := r.o.size()
	q.RequestID, q.CoresNow = r.reqID, now
	yes, _ := agent.Takes(f, q)
	return yes
}

// open says whether a server takes tasks, or at least this one.
func (o *RunOptions) open(m *api.Machine) bool {
	return m.State == "online" || m.State == "draining" && m.OnlyFor != nil && m.ErrorCode == "" && agent.Belongs(o.As, m.OnlyFor.Agent)
}

// useless says why a booking would bring nothing, not even a place in the queue. A full
// server is no such case: being refused there is how a task queues.
func (o *RunOptions) useless(name string, m *api.Machine) *api.Fail {
	if m.Free == nil || o.Image != agent.BaseName || o.Files == api.FilesMemory || o.CPU > m.CPULimit || o.MemMB > m.MemLimitMB || o.DiskGB > m.DiskLimitGB {
		return nil // an older agent, or one that may have to say that it can never take this
	}
	closed := m.State == "draining" && !o.open(m)
	switch {
	case closed && m.OnlyFor != nil:
		return api.Failf("draining", "%s is kept free for %s", name, m.OnlyFor.Agent)
	case closed && m.Error != "":
		return api.Failf("draining", "%s takes no tasks: %s", name, m.Error)
	case closed:
		return api.Failf("draining", "%s is taken out of work", name)
	case m.State == "pressured":
		return api.Failf("pressured", "%s is busy with its own services: %s", name, m.Error)
	case m.Class == "guest" && o.MemMB > m.Free.MemMB && m.Free.MemMB < m.MemLimitMB-m.MemReserved: // our own say it themselves
		return api.Failf("pressured", "%s needs its memory for its own services: %d MB are free for tasks now", name, m.Free.MemMB)
	}
	return nil
}

// score prefers our own servers to guests, then the most room left after this task, then
// a warm package cache.
func score(s *api.ServerStatus, o *RunOptions) float64 {
	m := s.Machine
	cpu, mem := m.CPULimit-m.CPUReserved, m.MemLimitMB-m.MemReserved
	inMemory := o.Files != api.FilesDisk && mem >= o.MemMB+o.DiskGB<<10 // most likely
	if m.Free != nil {
		cpu, mem = m.Free.CPU, m.Free.MemMB
		_, inMemory = agent.Takes(m.Free, o.size())
	}
	left := func(limit, free, want int) float64 {
		return float64(free-want) / float64(max(limit, 1))
	}
	v := min(left(m.CPULimit, cpu, o.CPU), left(m.MemLimitMB, mem, o.MemMB))
	// A busy machine gives slower cores even when they are not reserved.
	v -= 0.3 * m.CPUUsed / float64(max(m.CPUTotal, 1))
	if s.Cached {
		v += 0.25
	}
	if inMemory {
		v += 0.25
	}
	if m.Class == "guest" {
		v -= 10
	}
	if !o.open(&m) {
		v -= 100
	}
	return v
}

// probe lets the search move on without cancelling the POST. On a slow
// link a DELETE sent at the deadline can arrive before the booking. Hear
// the reply out, then withdraw it before reusing this request on c.
func (r *runner) probe(ctx context.Context, c *Conn, req api.BoxRequest, box *api.Box, wait time.Duration) (error, <-chan struct{}) {
	answer := make(chan error)
	abandoned, cleaned := make(chan struct{}), make(chan struct{})
	r.leaving.Go(func() {
		defer close(cleaned)
		l, done := linger(ctx, parting)
		err := c.Call(l, 15*time.Second, "POST", "/v1/box", req, box)
		done()
		select {
		case answer <- err:
		case <-abandoned:
			_ = c.bye(context.WithoutCancel(ctx), 8*time.Second, "/v1/wait/"+req.RequestID+"?probe=1")
		}
	})
	select {
	case err := <-answer:
		return err, nil
	case <-time.After(wait):
		close(abandoned)
		return nil, cleaned
	}
}

func (r *runner) acquire(ctx context.Context) (*Conn, *api.Box, error) {
	o := r.o
	if r.place.IsZero() {
		r.place = time.Now()
	}
	start, began := r.place, time.Now().Add(-r.waited)
	foreign := o.foreign()
	req := api.BoxRequest{RequestID: r.reqID, Agent: o.As, Project: o.project, Command: cmp.Or(o.Command, api.LongLived), Image: o.Image, CacheKey: o.cacheKey, Foreign: &foreign,
		CPU: o.CPU, MemMB: o.MemMB, DiskGB: o.DiskGB, Files: o.Files, Keep: o.Keep, HoldS: int(o.Hold / time.Second), FreshCache: o.Fresh, Choice: o.choice(),
		LateCores: true, HoldCores: o.Cores, OwnCores: o.Own, Urgent: o.Urgent, Named: true}
	delay := cmp.Or(r.pauses.preferFor, 30*time.Second)
	said, alone := false, false
	sizeFallback := r.tooSmall && !r.hasServer(true)
	if r.pending == nil {
		r.pending = map[string]<-chan struct{}{}
	}
	r.mu.Lock()
	clear(r.queued)
	clear(r.unsure)
	clear(r.late) // of a search that ended long ago
	r.mu.Unlock()
	r.early.begin(r)
	defer r.early.stop()
	var list []candidate
	var problems []string
	again := false // something has arrived: ask at once, and nobody how they are
	leave := func(except string) {
		// Tell the servers that did not get the task, so they do not hold room for it.
		// One of them may be down by now, so the task does not wait for this.
		for n, c := range r.queued {
			if n != except {
				r.leaving.Go(func() { r.goodbye(c, req.RequestID) })
			}
		}
	}
	for {
		if len(r.conns) == 0 {
			if len(o.Only) > 0 {
				return nil, nil, exitf(ExitNoRoom, "no servers left: %s is not on the list of this machine any more", strings.Join(o.Only, ", "))
			}
			return nil, nil, exitf(ExitNoRoom, "no servers are configured on this machine (berth server add)")
		}
		if !again {
			var first []string
			// With a short wait there is no reason to contact others unless
			// every preferred server has definitively refused the task.
			if o.Wait <= delay && !sizeFallback {
				first = o.Prefer
			}
			list, problems = r.rank(ctx, first...)
		}
		again = false
		if ctx.Err() != nil {
			leave("")
			return nil, nil, exitf(130, "interrupted")
		}
		r.reread() // as late as possible: from here on they are asked for room
		var why []string
		fits := false
		r.early.round(list)
		narrow := len(o.Prefer) > 0 && !sizeFallback && (o.Wait <= delay || time.Since(start) < delay)
		order, outside := r.placements(list, narrow, sizeFallback)
		// A slow alternative must not hold up admission to the original queue.
		probeUntil := time.Now().Add(time.Second)
		todo := r.early.order(order)
	asking:
		for len(todo) > 0 {
			cand := todo[0]
			todo = todo[1:]
			c := cand.c
			if ctx.Err() != nil {
				break // the booking before was heard out, and there will be no other
			}
			if r.conns[c.Server.Name] != c {
				continue
			}
			only, skip := r.early.hold(cand)
			if skip {
				continue
			}
			cand.now = cand.now || only
			box := &api.Box{}
			var err error
			if cand.no != nil {
				err = cand.no
			} else {
				n := c.Server.Name
				if cleaned := r.pending[n]; cleaned != nil {
					select {
					case <-cleaned:
						delete(r.pending, n)
					default:
						continue
					}
				}
				req.CoresNow, req.Coming = cand.now, r.early.coming(cand)
				req.Prefer = (outside || only) && cand.now && !r.atOnce()
				req.WaitedMS = time.Since(start).Milliseconds()
				asked := time.Now()
				var cleaned <-chan struct{}
				until := probeUntil // the second for probes is one for all of them, but only for them
				if at, _ := r.early.sending(); cand.ready && !sizeFallback && n != at && len(o.Prefer) > 0 && !slices.Contains(o.Prefer, n) {
					wait := time.Until(probeUntil)
					if wait <= 0 {
						continue
					}
					err, cleaned = r.probe(ctx, c, req, box, wait)
				} else {
					l, done := linger(ctx, parting)
					err = c.Call(l, 15*time.Second, "POST", "/v1/box", req, box)
					done()
					until = time.Now().Add(time.Second)
				}
				if cleaned != nil || err != nil && api.CodeOf(err) == "" {
					if r.early.on() {
						todo, probeUntil = r.early.rest(cand, todo), until
					}
					r.early.turnOff(asked)
				}
				if cleaned != nil {
					r.pending[n] = cleaned
					delete(r.queued, n)
					delete(r.unsure, n)
					why = append(why, n+" was slow to answer")
					continue
				}
				r.unsure[c.Server.Name] = err != nil && api.CodeOf(err) == ""
				if r.unsure[c.Server.Name] {
					r.queued[c.Server.Name] = c
				}
			}
			if err == nil && !ownID(box.ID, c.Server.Name) {
				err = api.Failf("denied", "%s answered with a wrong task id", c.Server.Name)
			}
			if err == nil {
				r.early.stop()
				leave(c.Server.Name)
				w := time.Since(began) - r.early.sent
				if len(o.Prefer) > 0 && !slices.Contains(o.Prefer, c.Server.Name) {
					if sizeFallback {
						note("%s cannot fit this task; using %s instead", strings.Join(o.Prefer, ", "), c.Server.Name)
					} else {
						note("waited %s for %s; using %s instead", time.Since(start).Round(time.Second), strings.Join(o.Prefer, ", "), c.Server.Name)
					}
				} else if w > 3*time.Second {
					note("waited %s", w.Round(time.Second))
				}
				r.guest, r.can, r.stood, r.waited = cand.guest, cand.can, true, w
				if cand.guest && !o.Quiet {
					note("%s is a spare server: its own services come first and may stop the task", c.Server.Name)
				}
				return c, box, nil
			}
			switch api.CodeOf(err) {
			case "bad-request":
				leave("")
				return nil, nil, exitf(ExitUsage, "%v", err)
			case "never-fits", "image", "denied":
				if api.CodeOf(err) == "never-fits" && slices.Contains(o.Prefer, c.Server.Name) {
					r.tooSmall = true
				}
				r.bad[c.Server.Name] = err.Error()
				continue
			case "files":
				r.queued[c.Server.Name] = c
				if r.early.offered(cand) {
					break asking // nobody else would have it sooner
				}
			case "full":
				fits = true
				r.queued[c.Server.Name] = c
				r.early.full(cand, req.Coming)
				if cand.now && !r.atOnce() && !outside {
					continue // it is asked again without that
				}
			case "pressured":
				fits = true // its services usually calm down within a minute or two
			default:
				// No answer, out of work or broken: nothing to queue for.
			}
			why = append(why, err.Error())
		}
		if ctx.Err() != nil {
			leave("")
			return nil, nil, exitf(130, "interrupted")
		}
		if r.early.act(ctx) {
			again = true
			continue
		}
		never := slices.Sorted(maps.Values(r.bad))
		why = slices.Concat(why, problems, never)
		waited := time.Since(began) - r.early.sent
		if len(r.conns) == 0 {
			continue
		}
		namedGone := len(o.Prefer) > 0 && !sizeFallback && !r.hasServer(true)
		if len(r.bad) == len(r.conns) || namedGone && !r.tooSmall {
			leave("")
			return nil, nil, exitf(ExitNoRoom, "no server can take this task: %s", strings.Join(never, "; "))
		}
		if namedGone {
			// A size limit cannot change while we wait. Even --wait 0 gets
			// one immediate try elsewhere, with the original request ID.
			sizeFallback = true
			continue
		}
		// With no server answering there is no queue to stand in: give the link a short
		// chance to come back. One that has stood in a queue knows that there is a fleet:
		// an update of a server takes minutes, and the place there is kept by WaitedMS.
		limit := o.Wait
		if r.last {
			limit = 0
		}
		r.stood = r.stood || fits
		// An unreachable preferred server must not exhaust the brief
		// link timeout before we have tried the rest of the fleet.
		widening := narrow && o.Wait > delay && r.hasServer(false)
		if !r.stood && !widening && !(r.early.on() && r.early.roomOn != "") {
			limit = min(limit, r.brief)
			if sizeFallback {
				limit = 0 // too large on the named servers, no other queue available
			}
		}
		if waited >= limit && !r.early.going() {
			if r.early.giveUp() {
				continue
			}
			leave("")
			if r.last {
				return nil, nil, exitf(ExitNoRoom, "no server has %d cores at once: %s", o.CPU, strings.Join(why, "; "))
			}
			return nil, nil, exitf(ExitNoRoom, "no room after %s: %s", waited.Round(time.Second), strings.Join(why, "; "))
		}
		if r.early.going() {
			// It says itself what it does.
		} else if !said {
			note("waiting for room, up to %s: %s", limit, strings.Join(why, "; "))
			said = true
		} else if !fits && len(r.early.offers) == 0 && r.stood && !alone {
			note("no server takes tasks at the moment, still waiting, up to %s in all: %s", limit, strings.Join(why, "; "))
			alone = true
		}
		// Uneven pauses keep many waiting clients from asking in step.
		var j [1]byte
		_, _ = rand.Read(j[:])
		pause := r.pauses.retry(j[0])
		if widening {
			pause = min(pause, delay-time.Since(start))
		}
		select {
		case <-ctx.Done():
		case x := <-r.early.news:
			again = r.early.hear(x)
		case <-time.After(pause):
		}
	}
}

func (r *runner) hasServer(preferred bool) bool {
	for n := range r.conns {
		if r.bad[n] == "" && slices.Contains(r.o.Prefer, n) == preferred {
			return true
		}
	}
	return false
}

// A command can move only until a server takes its files. Wait outside
// for the preference window only if another main server reports free
// cores. Otherwise join the ordinary queue immediately, like --only.
func (r *runner) placements(list []candidate, narrow, sizeFallback bool) ([]candidate, bool) {
	if len(r.o.Prefer) == 0 || sizeFallback {
		return r.order(list), false
	}
	var preferred, other, inside []candidate
	for _, c := range list {
		if slices.Contains(r.o.Prefer, c.c.Server.Name) {
			preferred = append(preferred, c)
		} else if c.ready && c.no == nil && !c.guest {
			// One attempt for cores now.
			c.now = c.late
			other = append(other, c)
		} else if c.inBox && c.no == nil && !r.atOnce() {
			inside = append(inside, c)
		}
	}
	if narrow {
		// With no time to wait, a status snapshot cannot distinguish
		// "full" from "never-fits". Ask the named server in either case.
		if r.atOnce() || len(other) > 0 && !r.o.NoExec {
			for i := range preferred {
				preferred[i].now = preferred[i].late
			}
			return preferred, true
		}
		return r.order(preferred), false
	}
	// A stale status costs one attempt, not another polling interval.
	return slices.Concat(other, r.order(preferred), inside), false
}

// order is whom to ask for a box: first who has cores now, the main servers and then the
// spare ones. After them the main ones that can only take the files yet, or that have a queue.
func (r *runner) order(list []candidate) (l []candidate) {
	for _, c := range list {
		if !c.late || c.now {
			l = append(l, c)
		}
	}
	for _, c := range list {
		if !c.late || c.now && (r.atOnce() || c.no != nil) {
			continue // it is there already
		}
		if r.atOnce() && c.no == nil {
			c.no = api.Failf("full", "%s has no %d cores free", c.c.Server.Name, r.o.CPU)
		}
		c.now = false
		l = append(l, c)
	}
	return
}

// atOnce says that a server without free cores is of no use: the task cannot wait there.
func (r *runner) atOnce() bool { return r.last || r.o.Wait <= 0 && !r.o.NoExec }

// use fills the box, runs the command and removes the box.
func (r *runner) use(ctx context.Context, c *Conn, box *api.Box) (err error) {
	o := r.o
	id := box.ID
	c = c.as(randID())
	h := &held{c: c, box: id, id: id, survives: slices.Contains(r.can, api.Survive), out: o.Out}
	tight := box.MemoryStep != 0 && box.MemoryStep <= 20
	if tight && o.Files == api.FilesMemory && box.Files == api.FilesMemory {
		note("%s: server memory is low. Keeping files in memory as requested.", id)
	}
	if !o.Quiet {
		where := "of disk"
		if box.Files == api.FilesMemory {
			where = "for files, in memory too"
		} else if o.Files != api.FilesDisk && box.Files == api.FilesDisk {
			where = "for files, on disk"
			if tight {
				where += ": server memory is low"
			} else if !r.guest {
				where += ": there is no memory left for them"
			}
		}
		note("%s: %d cores, %s memory, %d GB %s", id, box.CPU, human(int64(box.MemMB)<<20), box.DiskGB, where)
	}
	keepIt, ran, stays := false, false, false // stays: it goes on without us, or is not ours any more
	defer func() {
		if keepIt && ctx.Err() == nil || stays {
			return
		}
		q := ""
		if ran {
			q = "?done=1"
		} else if ctx.Err() == nil && err != nil {
			q = "?failed=" + url.QueryEscape(short(err.Error(), 300))
		}
		e := c.bye(context.WithoutCancel(ctx), 60*time.Second, "/v1/box/"+id+q)
		if e != nil && api.CodeOf(e) != "not-found" && api.CodeOf(e) != "taken" {
			note("%s was not removed (%v); its lease ends within %d s", id, e, api.LeaseSeconds)
		}
	}()
	hctx, stop := context.WithCancel(ctx)
	defer stop()
	go renew(hctx, c, id, "")

	until := time.Now().Add(25 * time.Minute)
	for box.State == "creating" {
		if time.Now().After(until) {
			return errRetry{id + " was not ready in time"}
		}
		if err := c.Call(ctx, 40*time.Second, "GET", "/v1/box/"+id+"?wait=20", nil, box); err != nil {
			if ctx.Err() != nil {
				return exitf(130, "interrupted")
			}
			if api.CodeOf(err) == "image" {
				return exitf(ExitBerth, "%v", err)
			}
			if errors.Is(err, ErrLink) && time.Until(until) > 0 && r.linkBack(ctx, c, id) {
				continue
			}
			switch api.CodeOf(err) {
			case "", "not-found", "pressured": // a restart, a lost link: that passes
			default:
				r.bad[c.Server.Name] = err.Error()
			}
			return errRetry{err.Error()}
		}
	}
	if !o.Quiet && box.CacheNote != "" {
		note("%s: %s", id, box.CacheNote)
	}
	if err := r.fill(ctx, c, id); err != nil {
		if ctx.Err() != nil {
			return exitf(130, "interrupted")
		}
		if errors.Is(err, ErrLink) || api.CodeOf(err) == "not-found" {
			return errRetry{err.Error()}
		}
		return exitf(ExitBerth, "%v", err)
	}
	if o.Keep {
		// The long hold starts with this answer; before it the box only has a short lease.
		err := resend(ctx, c, id, func(bool) error { return c.Call(ctx, 20*time.Second, "POST", "/v1/box/"+id+"/renew", nil, nil) })
		if err != nil {
			return errRetry{err.Error()}
		}
	}
	o.rememberBox(id)
	if o.OnBox != nil {
		o.OnBox(id)
	}
	if o.Keep && !r.guest && slices.Contains(r.can, api.LateCores) && !o.Cores && !o.Quiet {
		note("%s gets its cores with each command, and what runs on after it has them only until others need them (--hold-cores keeps them)", id)
	}
	if o.NoExec {
		keepIt = true
		return nil
	}
	sent, place, waited := time.Now(), r.place, r.waited
	r.place, r.waited = time.Time{}, 0 // it has its turn, unless we hear that it did not start
	q := o.execRequest(o.Command)
	q.Queue = true
	if !r.last {
		q.WaitS = int(max(0, o.Wait-waited) / time.Second)
	}
	stop() // from here on the command is renewed, not only its box
	q.Collect = o.Collect
	tctx, taken := context.WithCancelCause(ctx)
	defer taken(nil)
	named(ctx, id)
	d, err := h.run(tctx, taken, o.Stdin.wrap(q))
	ran = err == nil
	if err != nil {
		code, away := detaches(ctx)
		switch {
		case errors.Is(context.Cause(tctx), errTaken) || api.CodeOf(err) == "taken":
			stays = true
			return h.taken()
		case away && h.survives:
			stays = true
			return h.part(ctx, code)
		case ctx.Err() != nil:
			return exitf(130, "interrupted")
		case !errors.Is(err, errGone) && api.CodeOf(err) == "":
			stays = h.survives
			return h.unknown(err)
		case api.CodeOf(err) == "bad-request":
			return exitf(ExitUsage, "%v", err)
		}
		return errRetry{fmt.Sprintf("%s: %v", id, err)}
	}
	if d.NeverStarted() {
		ran = false
		r.place = place
		waitedFor(ctx, time.Since(sent))
		named(ctx, "")
		return errNoCores{fmt.Sprintf("%s: %s", id, d.Reason)}
	}
	ended(ctx, d)
	if d.Result == "client-lost" && h.survives && d.Began() { // we slept for longer than it could wait
		stays = true // or the goodbye would take away what we name here
		return h.later(ExitBerth, "%s was stopped: %s. Its files, as far as it came: %s", id, d.Reason, h.retrieve())
	}
	switch d.Result {
	case "evicted", "lost", "client-lost":
		if !d.Began() {
			r.place, r.waited = place, waited+time.Since(sent)
		}
		if strings.HasPrefix(d.Reason, api.MemoryStop) {
			return errRetry{id + ": " + d.Reason}
		}
		return errRetry{fmt.Sprintf("%s was stopped: %s", id, cmp.Or(d.Reason, d.Result))}
	}
	// It has ended. What it made is in the box and maybe nowhere else, so a kept one is from
	// here on for a person to remove, whatever happens to us.
	stays = o.Keep
	// left is how to go when something has cut off what comes after the command.
	left := func(e error, what string) error {
		code, away := detaches(ctx)
		switch {
		case errors.Is(context.Cause(tctx), errTaken) || api.CodeOf(e) == "taken":
			stays = true
			return h.taken()
		case away && h.survives:
			stays = true
			return h.part(ctx, code)
		case ctx.Err() != nil && o.Keep:
			return h.later(130, "interrupted; %s had ended with exit %d, but %s. To go on: %s. To remove its box: berth stop %s", id, d.ExitCode, what, h.retrieve(), id)
		case ctx.Err() != nil:
			return exitf(130, "interrupted")
		case errors.Is(e, errUnknown):
			stays = true
			return h.later(ExitBerth, "%s ended with exit %d, but %s. When %s is back: %s", id, d.ExitCode, what, c.Server.Name, h.retrieve())
		}
		return nil
	}
	if len(o.Collect) > 0 && d.Result != "stopped" {
		pull := func() error { return Pull(ctx, c, id, o.Collect, o.Out, o.MaxPull) }
		if h.survives {
			pull = func() error { return h.gather(tctx, o.Collect, o.MaxPull) }
		}
		if e := pull(); e != nil {
			if err := left(e, "its files did not come"); err != nil {
				return err
			}
			// It has ended, so to start it again is for a person to decide.
			note("%s has ended with exit %d, but its files are not here: %v", id, d.ExitCode, e)
			if d.ExitCode == 0 {
				d.ExitCode = ExitBerth
			}
		}
	}
	if o.Keep {
		var e error
		if keepIt, e = h.stands(tctx); e != nil {
			return left(e, noWord)
		}
	}
	if !o.Quiet {
		report(d, keepIt)
		advise(d)
	}
	if d.ExitCode != 0 {
		return &ExitError{Code: d.ExitCode}
	}
	return nil
}

func report(d *api.Done, kept bool) {
	if d.NeverStarted() {
		note("%s: %s", d.ID, d.Reason)
		return
	}
	s := fmt.Sprintf("%s: exit %d in %s, %.0f s of CPU, peak %s of %s", d.ID, d.ExitCode, (time.Duration(d.DurationMS) * time.Millisecond).Round(100*time.Millisecond),
		d.CPUSeconds, human(int64(d.MemPeakMB)<<20), human(int64(max(d.MemMB, d.MemLargestMB))<<20))
	if d.Files == api.FilesMemory {
		s += " with its files"
	}
	if d.MemGrows > 0 {
		s += fmt.Sprintf(". Memory: asked for %d MB, granted up to %d MB", d.MemMB-d.MemFilesMB, d.MemLargestMB-d.MemFilesMB)
	}
	switch d.Result {
	case "timeout":
		s += ". Stopped at the " + d.Reason
	case "oom":
		s += ". Killed: it " + d.Reason + " (ask for more with --mem)"
	case "stopped":
		s += ". Stopped: " + d.Reason
	default:
		if d.Reason != "" {
			s += ". Note: " + d.Reason
		}
	}
	s += crashNote(d)
	if kept {
		s += ". The box stays, remove it with: berth rm " + strings.SplitN(d.ID, ".", 2)[0]
	}
	note("%s", s)
}

func (o *RunOptions) execRequest(cmd string) api.ExecRequest {
	return api.ExecRequest{Command: cmd, Cwd: o.Cwd, Env: o.Env, TimeoutS: int(o.Timeout / time.Second), Root: o.Root}
}

// renew keeps a box alive, and in it the command that has this id.
func renew(ctx context.Context, c *Conn, id, exec string) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	path := "/v1/box/" + id + "/renew"
	if exec != "" {
		path += "?exec=" + exec
	}
	for {
		err := c.Call(ctx, 10*time.Second, "POST", path, nil, nil)
		if c := api.CodeOf(err); c == "not-found" || c == "taken" {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// linkBack waits for a lost server until the lease there must have ended.
func (r *runner) linkBack(ctx context.Context, c *Conn, id string) bool {
	return waitLink(ctx, c, id) == nil
}

// leaseEnds is how long a box stays that nobody renews.
var leaseEnds = api.LeaseSeconds * time.Second

func waitLink(ctx context.Context, c *Conn, id string) error {
	note("no link to %s, trying for %s", c.Server.Name, leaseEnds)
	end := time.Now().Add(leaseEnds)
	for {
		err := c.Call(ctx, 6*time.Second, "POST", "/v1/box/"+id+"/renew", nil, nil)
		if err == nil {
			note("%s is back", c.Server.Name)
			return nil
		}
		if c := api.CodeOf(err); c != "" && c != "denied" || ctx.Err() != nil || time.Now().After(end) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(3*time.Second, leaseEnds/10)):
		}
	}
}

// sendTries is how often one thing is sent into a box while the link keeps breaking.
const sendTries = 4

// resend sends something that may arrive twice, and sends it again when the link breaks and the
// box is still there. An agent that is replaced takes a second for that, and those whose
// requests it had kept waiting get no answer. If the box is gone the caller hears of the link.
func resend(ctx context.Context, c *Conn, id string, send func(again bool) error) error {
	for try := 1; ; try++ {
		err := send(try > 1)
		if !errors.Is(err, ErrLink) || try == sendTries || ctx.Err() != nil || waitLink(ctx, c, id) != nil {
			return err
		}
	}
}

// fill brings the source into the box.
func (r *runner) fill(ctx context.Context, c *Conn, id string) error {
	o := r.o
	if o.snapshot != nil {
		// Nobody else has put anything there yet, so a second try begins with an empty box.
		if err := resend(ctx, c, id, func(again bool) error { return o.send(ctx, c, id, again) }); err != nil {
			return err
		}
	}
	if o.Clone != "" {
		u, ref, _ := strings.Cut(o.Clone, "#")
		cmd := "git clone -q --depth 1 --recurse-submodules --shallow-submodules"
		if ref != "" {
			cmd += " --branch " + quote(ref)
		}
		if err := helperExec(ctx, c, id, cmd+" -- "+quote(u)+" ."); err != nil {
			return fmt.Errorf("cloning %s: %w", u, err)
		}
	}
	if o.GitInit && o.snapshot != nil {
		if err := helperExec(ctx, c, id, "git init -q . && git add -A && git -c user.name=berth -c user.email=berth@localhost commit -q -m tree"); err != nil {
			return fmt.Errorf("git init: %w", err)
		}
	}
	return o.Stdin.put(ctx, c, id) // last, so that it gets into no commit
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// helperExec runs a preparing command whose output only matters when it fails.
func helperExec(ctx context.Context, c *Conn, id, cmd string) error {
	_, err := helperOutput(ctx, c, id, cmd)
	return err
}

func helperOutput(ctx context.Context, c *Conn, id, cmd string) (string, error) {
	eid, _, err := startExec(ctx, c, id, api.ExecRequest{Command: cmd, TimeoutS: 900, Prep: true})
	if err != nil {
		return "", err
	}
	var out strings.Builder
	d, err := Follow(ctx, c, id, eid, &out, &out)
	if err != nil {
		return "", err
	}
	if d.Result == "lost" || d.Result == "evicted" {
		// The step is not to blame. Its caller begins again, as after a box that is gone.
		return "", api.Failf("not-found", "%s was stopped: %s", id, cmp.Or(d.Reason, d.Result))
	}
	if d.ExitCode != 0 {
		s := strings.TrimSpace(out.String())
		return "", errors.New(cmp.Or(s[max(0, len(s)-800):], fmt.Sprintf("exit %d", d.ExitCode)))
	}
	return out.String(), nil
}

func pushFile(ctx context.Context, c *Conn, id, where, more string, f io.Reader, clean bool) error {
	q := "?clean=0"
	if clean {
		q = "?clean=1"
	}
	q += more
	res, err := c.do(ctx, "PUT", "/v1/box/"+id+"/"+where+q, f)
	if err != nil {
		return err
	}
	return res.Body.Close()
}

// startExec starts a command once, even if the reply to the request is lost.
// It also says whether the command outlives us.
func startExec(ctx context.Context, c *Conn, id string, q api.ExecRequest) (string, bool, error) {
	q.RequestID = randID()
	for {
		if ctx.Err() != nil {
			return "", false, ctx.Err()
		}
		var e api.ExecReply
		l, done := linger(ctx, parting)
		err := c.Call(l, 30*time.Second, "POST", "/v1/box/"+id+"/exec", q, &e)
		done()
		if err == nil {
			if !api.IDRe.MatchString(e.ID) || e.ID != id && !strings.HasPrefix(e.ID, id+".") {
				return "", false, fmt.Errorf("%s answered with a wrong task id", c.Server.Name)
			}
			return e.ID, e.Survives, nil
		}
		if !errors.Is(err, ErrLink) {
			return "", false, err
		}
		if err := waitLink(ctx, c, id); err != nil {
			return "", false, err
		}
	}
}

// ownID tells whether a box id is one that this server may hand out.
func ownID(id, server string) bool {
	return api.IDRe.MatchString(id) && id[:strings.LastIndex(id, "-")] == server
}

// run starts the command and follows it to the end. It is renewed until ctx ends, for its
// files are still to come.
func (h *held) run(ctx context.Context, taken context.CancelCauseFunc, q api.ExecRequest) (*api.Done, error) {
	if err := h.start(ctx, q); err != nil {
		return nil, err
	}
	go h.keep(ctx, taken)
	follow := h.follow
	if !h.survives {
		follow = func(ctx context.Context, out, errw io.Writer) (*api.Done, error) {
			return Follow(ctx, h.c, h.box, h.id, out, errw)
		}
	}
	d, err := follow(ctx, stdout(), stderr())
	if c := api.CodeOf(err); c != "" && c != "not-found" && c != "taken" {
		err = errors.New(err.Error()) // it has started: any other refusal says nothing of the command
	}
	return d, err
}

// Follow prints the output of a command from its start and returns how it ended. A
// broken connection is picked up again at the byte where it stopped.
func Follow(ctx context.Context, c *Conn, box, id string, out, errw io.Writer) (*api.Done, error) {
	pos := &logPos{id: id, exact: true}
	for empty := 0; ; {
		before := pos.offset
		d, err := followOnce(ctx, c, pos, out, errw, true)
		if d != nil || ctx.Err() != nil {
			return d, err
		}
		if c := api.CodeOf(err); c != "" && c != "denied" { // that passes: the server could not ask who we are
			return nil, err
		}
		if errors.Is(err, io.EOF) {
			// The server closed a complete stream that has no result in it.
			if empty++; pos.offset > before {
				empty = 0
			}
			if empty >= 5 {
				return nil, fmt.Errorf("%s has no result for %s", c.Server.Name, id)
			}
			select {
			case <-ctx.Done():
			case <-time.After(c.eofPause):
			}
			continue
		}
		if err := waitLink(ctx, c, box); err != nil {
			// The box may be gone, or on its way out, while its output is still kept: the
			// final word is in there or comes in a moment.
			if api.CodeOf(err) == "not-found" {
				return followOnce(ctx, c, pos, out, errw, true)
			}
			return nil, err
		}
	}
}

var followSilence = 20 * time.Second

// logPos is a place in the output of one command.
type logPos struct {
	id     string
	exact  bool // id names a command; otherwise a box, whose latest command is meant
	offset int64
}

func followOnce(ctx context.Context, c *Conn, pos *logPos, out, errw io.Writer, follow bool) (*api.Done, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The agent sends something every 5 s; silence means the link is dead.
	dog := time.AfterFunc(followSilence, cancel)
	defer dog.Stop()
	path := "/v1/log/" + pos.id + "?offset=" + strconv.FormatInt(pos.offset, 10)
	if follow {
		path += "&follow=1"
	}
	if pos.exact {
		path += "&exact=1"
	}
	res, err := c.do(ctx, "GET", path, nil)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if id := res.Header.Get(api.ExecHeader); !pos.exact && api.IDRe.MatchString(id) {
		pos.id, pos.exact = id, true // a later command in the box has another output
	}
	br := bufio.NewReaderSize(res.Body, 128<<10)
	for {
		k, p, err := api.ReadFrame(br)
		if err != nil {
			return nil, fmt.Errorf("%w to %s: %w", ErrLink, c.Server.Name, err)
		}
		dog.Reset(followSilence)
		if k != api.FramePing {
			pos.offset += int64(5 + len(p))
		}
		switch k {
		case api.FrameStdout:
			_, _ = out.Write(p)
		case api.FrameStderr:
			_, _ = errw.Write(p)
		case api.FrameNote:
			note("%s", strings.TrimSpace(string(p)))
		case api.FrameExit:
			d := &api.Done{}
			if err := json.Unmarshal(p, d); err != nil {
				return nil, err
			}
			return d, nil
		}
	}
}

// DefaultPull is how much one task may bring back unless told otherwise.
const DefaultPull = 1 << 30

// A transfer may be silent for pullSilence, and after pullGrace must have come at pullRate.
var (
	pullSilence         = time.Minute
	pullGrace           = 10 * time.Minute
	pullRate    float64 = 256 << 10
)

// checkDest finds out whether collected files can be put into dest, before there are any.
// It refuses links on the way: a checkout of somebody else's branch may bring its own
// berth-out. An absolute path is the caller's own choice, only its end is looked at.
func checkDest(dest string) error {
	dest = filepath.Clean(cmp.Or(dest, "berth-out"))
	steps := []string{dest}
	if !filepath.IsAbs(dest) {
		for d := filepath.Dir(dest); d != "."; d = filepath.Dir(d) {
			steps = append(steps, d)
		}
	}
	for _, d := range steps {
		if fi, err := os.Lstat(d); err == nil && !fi.IsDir() {
			return fmt.Errorf("%s is not a plain directory: name another with --out", d)
		}
	}
	for d := dest; ; d = filepath.Dir(d) {
		fi, err := os.Stat(d)
		if errors.Is(err, os.ErrNotExist) && d != filepath.Dir(d) {
			continue
		}
		if err == nil && !fi.IsDir() {
			err = errors.New("not a directory")
		}
		if err == nil {
			var f *os.File
			if f, err = os.CreateTemp(d, ".berth-"); err == nil {
				f.Close()
				err = os.Remove(f.Name())
			}
		}
		if err != nil {
			return fmt.Errorf("cannot write to %s (%w): name another place with --out", d, err)
		}
		return nil
	}
}

// watched reports what comes through it.
type watched struct {
	r    io.Reader
	pace *api.Pace
	err  error // that is not the end
}

func (w *watched) Read(p []byte) (int, error) {
	n, err := w.r.Read(p)
	w.pace.Moved(n)
	if err != nil && err != io.EOF {
		w.err = err
	}
	return n, err
}

// Pull copies files out of the box. They come from untrusted code, so they only ever
// land in a directory of their own, without links or special files, and only under the
// names that were asked for.
func Pull(ctx context.Context, c *Conn, id string, paths []string, dest string, limit int64) error {
	return pullFrom(ctx, c, "/v1/box/"+id+"/tree?"+url.Values{"path": paths}.Encode(), id, paths, dest, limit)
}

func pullFrom(ctx context.Context, c *Conn, from, id string, paths []string, dest string, limit int64) error {
	if !api.IDRe.MatchString(id) {
		return fmt.Errorf("%q is not a task id", id)
	}
	if dest == "" {
		dest = filepath.Join("berth-out", id)
	}
	if err := checkDest(dest); err != nil {
		return err
	}
	if limit <= 0 {
		limit = DefaultPull
	}
	outer := ctx
	ctx, cancel := context.WithCancelCause(outer)
	defer cancel(nil)
	pace := api.NewPace(pullSilence, pullGrace, pullRate, func(why error) { cancel(why) })
	defer pace.Stop()
	// why finds the reason behind the errors that a cancelled transfer gives.
	why := func(err error) error {
		if outer.Err() != nil {
			return exitf(130, "interrupted")
		}
		if slow := context.Cause(ctx); slow != nil { // or this Mac has slept
			return fmt.Errorf("%w to %s: %v", ErrLink, c.Server.Name, slow)
		}
		return err
	}
	res, err := c.do(ctx, "GET", from, nil)
	if err != nil {
		return why(err)
	}
	defer res.Body.Close()
	body := &watched{r: res.Body, pace: pace}
	if _, err := os.Lstat(dest); errors.Is(err, os.ErrNotExist) {
		defer os.Remove(dest) // works only while it is empty
	}
	_, err = os.Lstat("berth-out")
	fresh := errors.Is(err, os.ErrNotExist) && filepath.Clean(dest) == filepath.Join("berth-out", id)
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}
	if fresh { // what a task has made is no part of the project, for Git and for the next tree
		_ = os.WriteFile(filepath.Join("berth-out", ".gitignore"), []byte("*\n"), 0o644)
	}
	files, left, size := 0, 0, int64(0)
	err = tree.Unpack(body, dest, tree.UnpackOptions{MaxBytes: limit, MaxFiles: 200_000,
		Accept: func(n string) bool { return tree.Matches(paths, n) },
		Skipped: func(n, why string) {
			if left++; left <= 20 {
				note("left out %s: %s", n, why)
			}
		},
		Written: func(_ string, n int64) { files++; size += n }})
	if left > 20 {
		note("left out %d more", left-20)
	}
	if err == nil {
		// The error, if any, comes after the body.
		if n, _ := io.Copy(io.Discard, io.LimitReader(body, 1<<20)); n == 1<<20 {
			return errors.New("the server sends more than an archive")
		}
	}
	if ctx.Err() != nil {
		return why(err)
	}
	if body.err != nil {
		return fmt.Errorf("%w to %s: %v", ErrLink, c.Server.Name, body.err)
	}
	if t := res.Trailer.Get("Berth-Error"); t != "" {
		s, _ := strconv.Unquote(t)
		return errors.New(strings.TrimPrefix(strings.TrimSpace(s), "berth: "))
	}
	if err != nil {
		return err
	}
	note("%d files, %s in %s", files, human(size), dest)
	return nil
}
