package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// site is a server whose state a test changes while clients talk to it.
type site struct {
	Server
	mu       sync.Mutex
	machine  api.Machine
	slow     time.Duration // before the next answer about its state; then it is quick
	dead     bool          // it breaks every connection
	refuse   *api.Fail     // the answer to a booking
	lose     func(*site)   // the next booking succeeds, this happens, and the reply is lost
	booked   bool          // so there is a box
	asked    int           // questions about its state
	knocks   int           // bookings
	goodbye  int
	waited   []int64 // what the bookings said
	open     map[net.Conn]bool
	changed  chan struct{}
	onKnock  func()
	onStatus func(*site, http.ResponseWriter)
	onDead   func(*site)
}

func (s *site) set(f func(s *site)) { s.mu.Lock(); defer s.mu.Unlock(); f(s) }

func (s *site) count(n *int) int { s.mu.Lock(); defer s.mu.Unlock(); return *n }

func full(s *site) {
	s.refuse = api.Failf("full", "%s is full", s.Name)
	s.machine.Free = &api.Free{MemMB: 8192, DiskGB: 100}
}

func roomy(s *site) {
	s.refuse = nil
	s.machine.State, s.machine.Free = "online", &api.Free{CPU: 4, MemMB: 8192, DiskGB: 100}
}

// newSite makes a server with room, a spare one if its name says so.
func newSite(t *testing.T, name string, change ...func(*site)) *site {
	s := &site{open: map[net.Conn]bool{}, changed: make(chan struct{}, 1), machine: api.Machine{Name: name, Class: "primary", CPUTotal: 4, CPULimit: 4, MemLimitMB: 8192, DiskLimitGB: 100}}
	s.Name = name
	if strings.HasPrefix(name, "spare") {
		s.machine.Class = "guest"
	}
	roomy(s)
	for _, f := range change {
		f(s)
	}
	signal := func() {
		select {
		case s.changed <- struct{}{}:
		default:
		}
	}
	h := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var after func()
		func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.dead {
				if s.onDead != nil {
					s.onDead(s)
				}
				panic(http.ErrAbortHandler)
			}
			switch {
			case r.URL.Path == "/v1/status":
				s.asked++
				if d := s.slow; d > 0 {
					s.slow = 0
					s.mu.Unlock()
					select {
					case <-time.After(d):
					case <-r.Context().Done():
					}
					s.mu.Lock()
				}
				if s.onStatus != nil {
					s.onStatus(s, w)
				} else {
					_ = json.NewEncoder(w).Encode(api.ServerStatus{Machine: s.machine})
				}
			case r.Method == "DELETE":
				s.goodbye++
				signal()
			default:
				var q api.BoxRequest
				_ = json.NewDecoder(r.Body).Decode(&q)
				s.knocks++
				s.waited = append(s.waited, q.WaitedMS)
				if f := s.lose; f != nil {
					s.lose, s.booked = nil, true
					f(s)
					panic(http.ErrAbortHandler)
				}
				after = s.onKnock
				if s.refuse != nil && !s.booked {
					w.WriteHeader(409)
					_ = json.NewEncoder(w).Encode(s.refuse)
					return
				}
				_ = json.NewEncoder(w).Encode(api.Box{ID: s.Name + "-abcdef", CPU: 1})
			}
		}()
		if after != nil {
			after()
		}
	}))
	h.Config.ConnState = func(c net.Conn, st http.ConnState) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if st == http.StateNew {
			s.open[c] = true
		} else if st == http.StateClosed {
			delete(s.open, c)
			signal()
		}
	}
	h.Start()
	t.Cleanup(h.Close)
	s.Addr = strings.TrimPrefix(h.URL, "http://")
	return s
}

func sites(l ...*site) *Config {
	c := &Config{Client: "me"}
	for _, s := range l {
		c.Servers = append(c.Servers, s.Server)
	}
	return c
}

func small(wait time.Duration) *RunOptions {
	return &RunOptions{CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Wait: wait, NoTree: true}
}

// got is where the task went, or why it did not.
func got(t *testing.T, r *runner) string {
	t.Helper()
	c, _, err := r.acquire(t.Context())
	if err != nil {
		return err.Error()
	}
	return c.Server.Name
}

func start(t *testing.T, cfg *Config, o *RunOptions) *runner {
	r := newRunner(t.Context(), cfg, o)
	r.pauses = shortPauses()
	r.reqID = "mine"
	t.Cleanup(r.close)
	return r
}

func startCtx(ctx context.Context, cfg *Config, o *RunOptions) *runner {
	r := newRunner(ctx, cfg, o)
	r.pauses = shortPauses()
	r.reqID = "mine"
	return r
}

func gotCtx(ctx context.Context, r *runner) string {
	c, _, err := r.acquire(ctx)
	if err != nil {
		return err.Error()
	}
	return c.Server.Name
}

// fanOut runs every case concurrently under one t.Parallel() parent so -parallel=N does
// not serialize independent subtests, then reports each case under its exact t.Run name.
func fanOut(t *testing.T, names []string, run func(ctx context.Context, name string) []string) {
	t.Helper()
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	errs := make([][]string, len(names))
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	for i, name := range names {
		wg.Go(func() {
			errs[i] = run(ctx, name)
		})
	}
	wg.Wait()
	for i, name := range names {
		t.Run(name, func(t *testing.T) {
			for _, msg := range errs[i] {
				t.Error(msg)
			}
		})
	}
}

// ---- what a server says is free ----

// The first ssh to a spare server takes two or three seconds. With a full main server there
// is nothing better to do than to wait for it.
func TestASpareServerIsAwaitedWhileTheMainOneIsFull(t *testing.T) {
	cases := map[string]func(*site){
		"no cores":             full,
		"kept for another one": func(s *site) { full(s); s.machine.Free.CPU, s.machine.Free.KeptFor = 4, "older" },
		"little memory": func(s *site) {
			full(s)
			s.machine.MemReserved, s.machine.Free = 7936, &api.Free{CPU: 4, MemMB: 256, DiskGB: 100}
		},
	}
	fanOut(t, []string{"kept for another one", "little memory", "no cores"}, func(ctx context.Context, name string) []string {
		m, spare := newSite(t, "main", cases[name]), newSite(t, "spare", func(s *site) { s.slow = 300 * time.Millisecond })
		r := startCtx(ctx, sites(m, spare), small(20*time.Second))
		defer r.close()
		if g := gotCtx(ctx, r); g != "spare" || m.count(&m.knocks) != 1 {
			return []string{fmt.Sprintf("%s after %d rounds, want the spare one in the first", g, m.count(&m.knocks))}
		}
		return nil
	})
}

func TestAMainServerWithRoomWaitsForNobody(t *testing.T) {
	cases := map[string]func(*site){
		"room":           roomy,
		"kept for me":    func(s *site) { s.machine.Free.KeptFor = "mine" },
		"an older agent": func(s *site) { s.machine.Free = nil },
	}
	fanOut(t, []string{"an older agent", "kept for me", "room"}, func(ctx context.Context, name string) []string {
		m, spare := newSite(t, "main", cases[name]), newSite(t, "spare", func(s *site) { s.slow = time.Hour })
		r := startCtx(ctx, sites(m, spare), small(20*time.Second))
		defer r.close()
		at := time.Now()
		if g := gotCtx(ctx, r); g != "main" || time.Since(at) > 500*time.Millisecond {
			return []string{fmt.Sprintf("%s after %s", g, time.Since(at))}
		}
		return nil
	})
}

func TestASilentServerIsAwaitedOnce(t *testing.T) {
	t.Parallel()
	r := start(t, sites(newSite(t, "main", full), newSite(t, "spare", func(s *site) { s.slow = time.Hour })), small(time.Minute))
	at := time.Now()
	r.rank(t.Context())
	if elapsed := time.Since(at); elapsed < r.pauses.spareGrace || elapsed > 2*time.Second {
		t.Fatalf("first round waited %s", elapsed)
	}
	for range 2 {
		at := time.Now()
		if list, _ := r.rank(t.Context()); len(list) != 1 || time.Since(at) > 300*time.Millisecond {
			t.Fatalf("%d servers after %s", len(list), time.Since(at))
		}
	}
}

// Where a booking would not even get a place in the queue, nobody asks for one.
func TestNoKnockWhereThereIsNothing(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		change func(*site)
		knocks bool
	}{
		"its services have the memory": {func(s *site) { s.refuse = api.Failf("pressured", "no"); s.machine.Free.MemMB = 300 }, false},
		"out of work": {func(s *site) {
			s.refuse = api.Failf("draining", "no")
			s.machine.State, s.machine.Free = "draining", &api.Free{}
		}, false},
		"no cores: that is a queue": {full, true},
		"tasks have the memory":     {func(s *site) { full(s); s.machine.MemReserved = 7900; s.machine.Free.MemMB = 292 }, true},
		"an older agent":            {func(s *site) { full(s); s.machine.Free = nil }, true},
		"too big for ever": {func(s *site) {
			s.refuse = api.Failf("never-fits", "no")
			s.machine.MemLimitMB, s.machine.Free.MemMB = 400, 300
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSite(t, "spare", c.change)
			r := start(t, sites(s), small(0))
			if g := got(t, r); !strings.Contains(g, "no ") || s.count(&s.knocks) > 0 != c.knocks {
				t.Errorf("%d knocks, %s", s.count(&s.knocks), g)
			}
		})
	}
}

// A spare server never keeps files in memory, and has to be asked to say so.
func TestFilesOnlyInMemoryAreAskedFor(t *testing.T) {
	s := newSite(t, "spare", func(s *site) { s.refuse = api.Failf("never-fits", "never"); s.machine.Free.MemMB = 300 })
	o := small(time.Minute)
	o.Files = api.FilesMemory
	if g := got(t, start(t, sites(s), o)); !strings.Contains(g, "no server can take this task") {
		t.Fatal(g)
	}
}

func TestTheOrderFollowsWhatIsFree(t *testing.T) {
	t.Parallel()
	s := func(class string, f *api.Free) float64 {
		return score(&api.ServerStatus{Machine: api.Machine{Class: class, State: "online", CPUTotal: 8, CPULimit: 8, MemLimitMB: 16384, Free: f}}, small(0))
	}
	much, little := &api.Free{CPU: 8, MemMB: 16384, DiskGB: 50}, &api.Free{CPU: 8, MemMB: 600, DiskGB: 50}
	if s("guest", much) <= s("guest", little) {
		t.Error("two spare servers alike, although the services of one leave no memory")
	}
	if s("primary", little) <= s("guest", much) {
		t.Error("a spare server before a main one")
	}
}

// ---- long-lived boxes ----

func TestLongLivedBoxesStayOffSpareServers(t *testing.T) {
	t.Parallel()
	keep := func(o *RunOptions, only ...string) *RunOptions { o.Keep, o.Only = true, only; return o }
	never := func(s *site) { s.refuse = api.Failf("never-fits", "%s is too small", s.Name) }
	for name, c := range map[string]struct {
		main  func(*site) // nil: there is none
		o     *RunOptions
		want  string
		quick bool // it says so at once
	}{
		"a short task":         {full, small(time.Second), "spare", true},
		"with room":            {roomy, keep(small(time.Second)), "main", true},
		"the main one is full": {full, keep(small(0)), "--only spare", false},
		"named":                {full, keep(small(time.Second), "spare"), "spare", true},
		"no main server":       {nil, keep(small(time.Minute)), "--only spare", true},
		"it never fits there":  {never, keep(small(time.Minute)), "main is too small; spare", true},
	} {
		spare := newSite(t, "spare")
		cfg := sites(spare)
		if c.main != nil {
			cfg = sites(newSite(t, "main", c.main), spare)
		}
		at := time.Now()
		g := got(t, start(t, cfg, c.o))
		if g != c.want && !(strings.Contains(c.want, " ") && strings.Contains(g, c.want)) || c.quick && time.Since(at) > 1500*time.Millisecond {
			t.Errorf("%s: %q after %s", name, g, time.Since(at))
		}
	}
}

// ---- the list of servers ----

func writeFile(path string, c *Config) error {
	b, _ := json.Marshal(c)
	if err := os.WriteFile(path+".new", b, 0o600); err != nil {
		return err
	}
	return os.Rename(path+".new", path)
}

func write(t *testing.T, path string, c *Config) {
	t.Helper()
	if err := writeFile(path, c); err != nil {
		t.Fatal(err)
	}
}

func TestAWaitingTaskFollowsTheList(t *testing.T) {
	// The task waits at a and b; then the list changes, and both have room.
	type listCase struct {
		only   []string
		wait   time.Duration
		change func(path string, a, b, added *site) error
		want   string
		gone   bool // b hears a goodbye, and nothing is left open to it
	}
	cases := map[string]listCase{
		"one is taken off": {nil, 200 * time.Millisecond, func(p string, a, b, _ *site) error {
			if err := writeFile(p, sites(a)); err != nil {
				return err
			}
			b.set(roomy)
			return nil
		}, "no room", true},
		"one is added": {nil, 7 * time.Second, func(p string, a, b, n *site) error {
			return writeFile(p, sites(a, b, n))
		}, "added", false},
		// 400ms lets round 2 run reread() and round 3 run rank() so a broken mayUse() check
		// would still query added.
		"only named ones": {[]string{"a", "b"}, 400 * time.Millisecond, func(p string, a, b, n *site) error {
			return writeFile(p, sites(a, n))
		}, "no room", true},
		"the file is broken": {nil, 7 * time.Second, func(p string, a, b, _ *site) error {
			_ = os.WriteFile(p, []byte(`{"servers":[`), 0o600)
			b.set(roomy)
			return nil
		}, "b", false},
		"the file is gone": {nil, 7 * time.Second, func(p string, a, b, _ *site) error {
			_ = os.Remove(p)
			b.set(roomy)
			return nil
		}, "b", false},
		"all are taken off": {nil, 7 * time.Second, func(p string, a, b, _ *site) error {
			if err := writeFile(p, sites()); err != nil {
				return err
			}
			b.set(roomy)
			return nil
		}, "no servers", true},
		"another way in": {nil, 7 * time.Second, func(p string, a, b, n *site) error {
			b.set(func(s *site) { s.dead = true })
			n.set(func(s *site) { s.Name = "b" })
			return writeFile(p, sites(a, n))
		}, "b", false},
	}
	names := []string{"all are taken off", "another way in", "one is added", "one is taken off", "only named ones", "the file is broken", "the file is gone"}
	dirs := make(map[string]string, len(names))
	for _, name := range names {
		dirs[name] = t.TempDir()
	}
	fanOut(t, names, func(ctx context.Context, name string) []string {
		c := cases[name]
		a, b, added := newSite(t, "a", full), newSite(t, "b", full), newSite(t, "added")
		path := filepath.Join(dirs[name], "config.json")
		if err := writeFile(path, sites(a, b)); err != nil {
			return []string{err.Error()}
		}
		cfg, err := load(path)
		if err != nil {
			return []string{err.Error()}
		}
		var aKnocked, bKnocked atomic.Bool
		var once sync.Once
		var changeErr atomic.Value
		trigger := func() {
			if aKnocked.Load() && bKnocked.Load() {
				once.Do(func() {
					if err := c.change(path, a, b, added); err != nil {
						changeErr.Store(err)
					}
				})
			}
		}
		a.set(func(s *site) { s.onKnock = func() { aKnocked.Store(true); trigger() } })
		b.set(func(s *site) { s.onKnock = func() { bKnocked.Store(true); trigger() } })
		o := small(c.wait)
		o.Only = c.only
		r := startCtx(ctx, cfg, o)
		defer r.close()
		if g := gotCtx(ctx, r); g != c.want && !(strings.HasPrefix(c.want, "no ") && strings.HasPrefix(g, c.want)) {
			return []string{fmt.Sprintf("%s, want %s", g, c.want)}
		}
		if err, _ := changeErr.Load().(error); err != nil {
			return []string{err.Error()}
		}
		if !c.gone {
			return nil
		}
		r.leaving.Wait()
		var errs []string
		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		for {
			ok := false
			b.set(func(s *site) { ok = s.goodbye == 1 && len(s.open) == 0 })
			if ok {
				break
			}
			select {
			case <-b.changed:
			case <-deadline.C:
				b.set(func(s *site) {
					errs = append(errs, fmt.Sprintf("%d goodbyes, %d connections open", s.goodbye, len(s.open)))
				})
				goto checkAdded
			}
		}
	checkAdded:
		if n := added.count(&added.asked); n != 0 {
			errs = append(errs, fmt.Sprintf("a server that was not named got %d questions", n))
		}
		return errs
	})
}

// ---- an update of the server ----

func TestAWaitingTaskOutlivesAnUpdate(t *testing.T) {
	t.Parallel()
	var readyAt atomic.Int64
	phase := 0 // 0: full, 1: draining, 2: dead, 3: roomy
	s := newSite(t, "main", full)
	s.set(func(s *site) {
		s.onKnock = func() {
			s.set(func(s *site) {
				if phase == 0 {
					phase = 1
					s.machine.State, s.machine.Free, s.refuse = "draining", &api.Free{}, api.Failf("draining", "out of work")
				}
			})
		}
		s.onStatus = func(s *site, w http.ResponseWriter) {
			if phase == 1 {
				// Close the keep-alive connection so the dead phase hits a fresh dial and
				// delivers ErrLink instead of being retried transparently by http.Transport.
				w.Header().Set("Connection", "close")
			}
			_ = json.NewEncoder(w).Encode(api.ServerStatus{Machine: s.machine})
			if phase == 1 {
				phase = 2
				s.dead = true
			}
		}
		s.onDead = func(s *site) {
			if phase == 2 {
				phase = 3
				readyAt.Store(time.Now().UnixNano())
				s.dead = false
				roomy(s)
			}
		}
	})
	startAt := time.Now()
	r := start(t, sites(s), small(time.Minute))
	r.brief = r.pauses.retryBase / 2
	if g := got(t, r); g != "main" {
		t.Fatal(g)
	}
	if readyAt.Load() == 0 {
		t.Fatal("server never went through the dead phase")
	}
	need := time.Unix(0, readyAt.Load()).Sub(startAt).Milliseconds()
	s.set(func(s *site) {
		if w := s.waited[len(s.waited)-1]; w < max(3*r.pauses.retryBase.Milliseconds(), need) || w > 2000 {
			t.Fatalf("it said that it had waited %d ms (ready after %d ms)", w, need)
		}
	})
}

func TestAFleetNeverSeenAliveIsGivenUpSoon(t *testing.T) {
	cases := map[string]func(*site){
		"dead": func(s *site) { s.dead = true },
		"out of work": func(s *site) {
			s.machine.State, s.machine.Free, s.refuse = "draining", &api.Free{}, api.Failf("draining", "out of work")
		},
	}
	fanOut(t, []string{"dead", "out of work"}, func(ctx context.Context, name string) []string {
		r := startCtx(ctx, sites(newSite(t, "main", cases[name])), small(time.Minute))
		defer r.close()
		r.brief = 150 * time.Millisecond
		at := time.Now()
		if g := gotCtx(ctx, r); !strings.Contains(g, "no room") || time.Since(at) < r.brief || time.Since(at) > time.Second {
			return []string{fmt.Sprintf("%s after %s", g, time.Since(at))}
		}
		return nil
	})
}

// ---- a lost reply to a booking ----

// The box that nobody told us about makes its server look full. Asking again brings it.
func TestABoxWhoseReplyWasLostIsFound(t *testing.T) {
	cases := map[string]func(*site){
		"it took the memory":   func(s *site) { s.machine.Free.MemMB = 100 },
		"taken out of work":    func(s *site) { s.machine.State, s.machine.Free = "draining", &api.Free{} },
		"its services want it": func(s *site) { s.machine.State, s.machine.Free = "pressured", &api.Free{} },
	}
	fanOut(t, []string{"it took the memory", "its services want it", "taken out of work"}, func(ctx context.Context, name string) []string {
		s := newSite(t, "spare", func(s *site) { s.lose, s.refuse = cases[name], api.Failf("pressured", "no") })
		r := startCtx(ctx, sites(s), small(5*time.Second))
		defer r.close()
		if g := gotCtx(ctx, r); g != "spare" || s.count(&s.knocks) != 2 {
			return []string{fmt.Sprintf("%s after %d knocks", g, s.count(&s.knocks))}
		}
		return nil
	})
}

// Another server took the task: the first one hears that its box is not wanted.
func TestALostBoxIsGivenBack(t *testing.T) {
	t.Parallel()
	m, spare := newSite(t, "main", func(s *site) { s.lose = func(*site) {} }), newSite(t, "spare")
	r := start(t, sites(m, spare), small(5*time.Second))
	if g := got(t, r); g != "spare" {
		t.Fatal(g)
	}
	r.leaving.Wait()
	if m.count(&m.goodbye) != 1 || spare.count(&spare.goodbye) != 0 {
		t.Fatalf("%d goodbyes to the one with the lost box, %d to the one with the task", m.count(&m.goodbye), spare.count(&spare.goodbye))
	}
}

// ---- the end of a connection ----

func TestNoDialAfterTheEnd(t *testing.T) {
	t.Parallel()
	s := newSite(t, "main")
	c := Dial(s.Server, "me")
	c.Close()
	if _, err := c.Status(t.Context(), time.Second, ""); err == nil || s.count(&s.asked) != 0 {
		t.Fatalf("a closed connection asked %d times: %v", s.count(&s.asked), err)
	}
}

// Only -race sees this one: a question in the background begins to dial while the server is
// taken off the list.
func TestTheEndMeetsADial(t *testing.T) {
	t.Parallel()
	for range 50 {
		c := Dial(Server{Name: "s", Shell: []string{"false"}}, "me")
		done := make(chan struct{})
		go func() { defer close(done); _, _ = c.Status(t.Context(), time.Second, "") }()
		c.Close()
		<-done
	}
}

// ---- what the app sees ----

func TestAServerOfflineHasNothingFree(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	s, old := newSite(t, "main"), newSite(t, "old", func(s *site) { s.machine.Free = nil })
	cfg := sites(s, old)
	v := newView(cfg)
	poll := func() {
		for _, x := range cfg.Servers {
			v.poll(t.Context(), Dial(x, "me"), 2*time.Second)
		}
	}
	check := func(when, state string, want api.Free) {
		t.Helper()
		if m := v.seen["main"]; m.State != state || m.Free == nil || *m.Free != want {
			t.Errorf("%s: %s, free %+v", when, m.State, m.Free)
		}
		if f := v.seen["old"].Free; f != nil {
			t.Errorf("%s: an older agent, free %+v", when, f)
		}
	}
	poll()
	check("up", "online", api.Free{CPU: 4, MemMB: 8192, DiskGB: 100})
	v.remember()
	s.set(func(s *site) { s.dead = true })
	old.set(func(s *site) { s.dead = true })
	poll()
	check("down", "offline", api.Free{})
	v = newView(cfg)
	check("from the last run", "offline", api.Free{})
}

func TestTheReasonOfAnIdleServerIsTold(t *testing.T) {
	m := &api.Machine{State: "draining", Error: "it has not passed its self-test yet", CPULimit: 4, MemLimitMB: 8192, DiskLimitGB: 100, Free: &api.Free{}}
	if f := small(0).useless("main", m); f == nil || f.Code != "draining" || !strings.Contains(f.Msg, "self-test") {
		t.Fatal(f)
	}
}

// A server whose status request is still in flight is not asked again on later rounds.
func TestASilentServerIsNotAskedAgain(t *testing.T) {
	t.Parallel()
	m := newSite(t, "main", roomy)
	var asked atomic.Int32
	first := make(chan struct{}, 1)
	spare := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			if asked.Add(1) == 1 {
				first <- struct{}{}
			}
			<-r.Context().Done()
		}
	}))
	t.Cleanup(spare.Close)
	cfg := &Config{Client: "me", Servers: []Server{m.Server, {Name: "spare", Addr: strings.TrimPrefix(spare.URL, "http://")}}}
	r := start(t, cfg, small(time.Minute))
	if list, _ := r.rank(t.Context()); len(list) != 1 {
		t.Fatalf("round 1: %d servers, want 1", len(list))
	}
	select {
	case <-first:
	case <-time.After(5 * time.Second):
		t.Fatal("spare never received initial status request")
	}
	for range 4 {
		if list, _ := r.rank(t.Context()); len(list) != 1 {
			t.Fatalf("later round: %d servers, want 1", len(list))
		}
	}
	deadline := time.Now().Add(200 * time.Millisecond)
	for asked.Load() == 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := asked.Load(); n != 1 {
		t.Fatalf("silent server asked %d times while first status was still open, want 1", n)
	}
}
