package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// While the files of a task travel it has no box: its memory and its cores are free for others,
// and one of them gets in.
func TestNothingIsHeldWhileFilesTravel(t *testing.T) {
	w := newWireTo(t, "main", "primary", 8192, 1000) // one box of 6 GB at a time
	repo := w.repo(t)
	var got api.ServerStatus
	var other error
	w.sixth = func() {
		got = w.a.Status()
		o := &RunOptions{Command: "small", As: "y", CPU: 16, MemMB: 6000, DiskGB: 1, Files: api.FilesDisk, Image: "base", NoTree: true, Timeout: time.Minute, Boat: "never", NoRetry: true, Quiet: true}
		other = Run(t.Context(), w.cfg, o) // --wait 0: now or never
	}
	err := errors.Join(w.start(t, 1, repo, func(_ int, o *RunOptions) context.Context {
		o.CPU, o.MemMB, o.Files = 16, 6000, api.FilesDisk
		return t.Context()
	})...)
	if err != nil {
		t.Error(err)
	}
	if len(got.Boxes) != 0 || got.Machine.MemReserved != 0 || got.Machine.CPUReserved != 0 || len(got.Queue) != 1 || !got.Queue[0].Coming {
		t.Errorf("%d boxes, %d MB, %d cores are taken; %+v", len(got.Boxes), got.Machine.MemReserved, got.Machine.CPUReserved, got.Queue)
	}
	if other != nil {
		t.Error("a task beside it did not get in:", other)
	}
	if w.mb() > 13 {
		t.Errorf("%.1f MB on the wire for 12", w.mb())
	}
}

// A tree that is there holds nobody up, wherever it is sent from.
func TestAKnownTreeGoesStraightIn(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		w := newWire(t)
		repo := w.repo(t)
		how := func(_ int, o *RunOptions) context.Context { o.NoCache = foreign; return t.Context() }
		if err := errors.Join(w.start(t, 1, repo, how)...); err != nil {
			t.Fatal(err)
		}
		if !foreign { // for others another directory without an origin is another project
			to := filepath.Join(t.TempDir(), "other")
			if err := os.CopyFS(to, os.DirFS(repo)); err != nil {
				t.Fatal(err)
			}
			repo = to
		}
		before := w.mb()
		if err := errors.Join(w.start(t, 1, repo, how)...); err != nil {
			t.Fatal(err)
		}
		if w.mb()-before > 0.1 || time.Duration(w.gap.Load()) > time.Second { // two rounds are at least 1.5 s apart
			t.Errorf("no cache %v: %.1f MB, %s", foreign, w.mb()-before, time.Duration(w.gap.Load()))
		}
	}
}

// Whatever breaks on the way, the tree arrives and what has come does not travel again.
func TestFilesFirstGoOn(t *testing.T) {
	again := func(w *wire) { // the agent starts anew and knows nobody
		b, err := agent.New(w.a.Cfg, w.rt, w.host, t.TempDir(), t.TempDir(), []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
		if err == nil {
			err = b.KeepTrees(w.trees)
		}
		if err != nil {
			t.Error(err)
			return
		}
		t.Cleanup(func() { b.Shutdown("end of test") })
		h := b.Handler(true, nil)
		w.a = b
		w.serve.Store(&h)
	}
	for name, c := range map[string]struct {
		sixth func(w *wire)
		box   bool // the rest comes into the box
	}{
		"the link breaks":             {func(w *wire) { w.drop() }, false},
		"the agent forgets everybody": {func(w *wire) { again(w); w.drop() }, false},
		"it is turned off":            {func(w *wire) { w.off(); w.drop() }, true},
		"the server is in want": {func(w *wire) {
			w.host.want.Store(true)
			w.a.Tick()
			time.AfterFunc(3*time.Second, func() { w.host.want.Store(false); w.later.Store(int64(61 * time.Second)); w.a.Tick() })
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWire(t)
			w.a.Now = func() time.Time { return time.Now().Add(time.Duration(w.later.Load())) }
			w.cut, w.sixth = 6<<20, func() { c.sixth(w) }
			if err := errors.Join(w.start(t, 1, w.repo(t), nil)...); err != nil {
				t.Error(err)
			}
			if t.Logf("%.1f MB", w.mb()); w.mb() > 14 || w.mb() < 11 {
				t.Errorf("%.1f MB on the wire for 12", w.mb())
			}
			if n := w.inBox.Load(); (n > 1<<20) != c.box {
				t.Errorf("%d KB came while a box waited", n>>10)
			}
		})
	}
}

func (w *wire) off() { _ = os.WriteFile(filepath.Join(w.a.Dir, "files-first-off"), nil, 0o600) }

// Who is called off while his files travel leaves nothing but them.
func TestCalledOffBeforeTheBox(t *testing.T) {
	w := newWire(t)
	ctx, cancel := context.WithCancel(t.Context())
	w.sixth = cancel
	err := errors.Join(w.start(t, 1, w.repo(t), func(int, *RunOptions) context.Context { return ctx })...)
	var x *ExitError
	if !errors.As(err, &x) || x.Code != 130 {
		t.Error(err)
	}
	if s := w.a.Status(); len(s.Boxes)+len(s.Queue) != 0 {
		t.Errorf("%+v %+v", s.Boxes, s.Queue)
	}
	if w.mb() > 9 {
		t.Errorf("%.1f MB, and nobody waits for them", w.mb())
	}
}

// A store that cannot keep the tree is no reason to wait: the box comes first, as before.
func TestNoRoomForFilesFirst(t *testing.T) {
	w := newWire(t)
	dir := t.TempDir()
	busy := filepath.Join(dir, "ab", "ab"+strings.Repeat("0", 62)) // fresh, so it stays
	err := errors.Join(os.Mkdir(filepath.Dir(busy), 0o755), os.WriteFile(busy, nil, 0o644), os.Truncate(busy, 46<<20))
	disk := w.a.Cfg.DiskGB
	w.a.Cfg.DiskGB = 1 // a store of 51 MB
	if err = errors.Join(err, w.a.KeepTrees(dir)); err != nil {
		t.Fatal(err)
	}
	w.a.Cfg.DiskGB = disk
	if err := errors.Join(w.start(t, 1, w.repo(t), nil)...); err != nil {
		t.Error(err)
	}
	if t.Logf("%.1f MB", w.mb()); w.mb() > 14 {
		t.Errorf("%.1f MB for 12", w.mb())
	}
}

// --wait is about room. Files that travel to a server with room take nothing off it, and a full
// server is not waited for any longer because of them.
func TestTheSendingIsNoWait(t *testing.T) {
	w := newWire(t)
	w.rate = 5 << 20 // 2.4 s
	if err := errors.Join(w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context { o.Wait = time.Second; return t.Context() })...); err != nil {
		t.Error("there was room all the time:", err)
	}
	// Not even one that waits for next to nothing, and it has no box before they are there.
	w = newWire(t)
	boxes := -1
	w.sixth = func() { boxes = len(w.a.Status().Boxes) }
	if err := errors.Join(w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context { o.Wait = time.Millisecond; return t.Context() })...); err != nil {
		t.Error("there was room at once:", err)
	}
	if boxes != 0 {
		t.Errorf("%d boxes while the files travel", boxes)
	}
	// The room is gone while they travel, 3 s of 6. What they took so far is not taken off then.
	w = newWireTo(t, "main", "primary", 8192, 1000)
	w.rate = 2 << 20
	w.sixth = func() { time.AfterFunc(4*time.Second, w.fills(t)) }
	if err := errors.Join(w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context {
		o.Wait, o.MemMB, o.Files = 5*time.Second, 6000, api.FilesDisk
		return t.Context()
	})...); err != nil {
		t.Error("it has waited for no more than 3 s:", err)
	}
	w = newWireTo(t, "main", "primary", 8192, 1000)
	w.rate = 1 << 20
	hold := &RunOptions{As: "y", CPU: 1, MemMB: 6000, DiskGB: 1, Files: api.FilesDisk, Image: "base", NoTree: true, Boat: "never", Quiet: true, NoExec: true, Keep: true}
	if err := Run(t.Context(), w.cfg, hold); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	err := errors.Join(w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context {
		o.Wait, o.MemMB, o.Files = 2*time.Second, 6000, api.FilesDisk
		return t.Context()
	})...)
	var x *ExitError
	if !errors.As(err, &x) || x.Code != ExitNoRoom || time.Since(at) > 8*time.Second {
		t.Errorf("%v after %s", err, time.Since(at))
	}
}

// --wait 0 is for who wants room now: it is taken before the files travel, and nobody else gets
// it meanwhile. That goes for up too, though it may take a box without cores.
func TestNowOrNeverTakesTheBoxFirst(t *testing.T) {
	for _, up := range []bool{false, true} {
		w := newWireTo(t, "main", "primary", 8192, 1000) // one box of 6 GB at a time
		boxes, other := 0, (*api.Box)(nil)
		w.sixth = func() {
			boxes = len(w.a.Status().Boxes)
			other, _ = w.a.Reserve("y", api.BoxRequest{RequestID: "other", Agent: "y", CPU: 1, MemMB: 6000, DiskGB: 1, Files: api.FilesDisk, Image: "base", Keep: true, HoldS: 3600, Foreign: new(bool), LateCores: true})
		}
		o := &RunOptions{Command: "x", As: "x", CPU: 1, MemMB: 6000, DiskGB: 1, Files: api.FilesDisk, Image: "base", Timeout: time.Minute, Cwd: w.repo(t), Boat: "never", NoRetry: true, Quiet: true, NoExec: up, Keep: up}
		if up {
			o.Command = ""
		}
		if err := Run(t.Context(), w.cfg, o); err != nil || boxes != 1 || other != nil {
			t.Errorf("up %v: %v, %d boxes while the files travel, the other one gets %v", up, err, boxes, other)
		}
	}
}

// Whoever looks at a server, or sends there, can end without a listener, however many they are.
func TestAsManyServersAsYouLike(t *testing.T) {
	h := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusServiceUnavailable) }))
	defer h.Close()
	var e early
	e.begin(&runner{o: &RunOptions{}})
	for i := range cap(e.news) + 5 {
		c := Dial(Server{Name: strconv.Itoa(i), Addr: strings.TrimPrefix(h.URL, "http://")}, "me")
		defer c.Close()
		e.start(t.Context(), c, false)
	}
	for at := time.Now(); len(e.news) < cap(e.news) && time.Since(at) < 10*time.Second; {
		time.Sleep(time.Millisecond)
	}
	done := make(chan struct{})
	go func() { e.stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("it hangs")
		for range 5 {
			<-e.news
		}
	}
}

// fills books a server until free is called.
func (w *wire) fills(t *testing.T) (free func()) {
	t.Helper()
	b, f := w.a.Reserve("y", api.BoxRequest{RequestID: "full", Agent: "y", CPU: 1, MemMB: 6000, DiskGB: 1, Files: api.FilesDisk, Image: "base", Keep: true, HoldS: 3600, Foreign: new(bool), LateCores: true})
	if f != nil {
		t.Fatal(f)
	}
	return sync.OnceFunc(func() { w.a.Close(b.ID, "stopped", "") })
}

// two are a server that is full and one more, for the same client.
func two(t *testing.T) (full, other *wire, free func()) {
	full, other = newWireTo(t, "a", "primary", 8192, 1000), newWireTo(t, "b", "primary", 8192, 1000)
	full.cfg.Servers = append(full.cfg.Servers, other.cfg.Servers...)
	return full, other, full.fills(t)
}

// The files are on a full server. When another one has room they go there too: at once if it has
// cores, and after a while if the task would wait for them there as well.
func TestAnotherServerHasRoom(t *testing.T) {
	old := moveAfter
	defer func() { moveAfter = old }()
	for name, c := range map[string]struct {
		cores bool
		after time.Duration
		moves bool
	}{
		"cores":             {true, time.Hour, true},
		"no cores":          {false, time.Hour, false},
		"no cores, a while": {false, 200 * time.Millisecond, true},
	} {
		moveAfter = c.after
		a, b, freeA := two(t)
		if !c.cores {
			for _, w := range []*wire{a, b} {
				w.knocks(t, func(q api.BoxRequest) *api.Fail {
					if q.CoresNow {
						return api.Failf("full", "its cores have just gone")
					}
					return nil
				})
			}
		}
		freeB := b.fills(t)
		first, second := a, b
		var once sync.Once
		has := func(x, y *wire, freeX, freeY func()) func() {
			return func() {
				once.Do(func() {
					first, second = x, y
					time.AfterFunc(time.Second, freeY)
					if !c.moves {
						time.AfterFunc(6*time.Second, freeX)
					}
				})
			}
		}
		a.sixth, b.sixth = has(a, b, freeA, freeB), has(b, a, freeB, freeA)
		var id string
		o := &RunOptions{As: "x", CPU: 1, MemMB: 6000, Files: api.FilesDisk, DiskGB: 1, Image: "base", Wait: 20 * time.Second, Cwd: a.repo(t), Boat: "never", NoRetry: true, Quiet: true, NoExec: true, Keep: true, OnBox: func(s string) { id = s }}
		at := time.Now()
		if err := Run(t.Context(), a.cfg, o); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if took := time.Since(at); c.moves && took > o.Wait {
			t.Errorf("%s: only after %s, when the time to wait was over", name, took)
		}
		in, most := first, 0.1
		if c.moves {
			in, most = second, 13
		}
		boxes := slices.DeleteFunc(in.a.Status().Boxes, func(b api.Box) bool { return b.Agent != "x" })
		if len(boxes) != 1 || first.mb() < 11 || first.mb() > 13 || second.mb() > most {
			t.Errorf("%s: %s, %.1f MB to the first and %.1f MB to the other", name, id, first.mb(), second.mb())
		}
	}
}

// Two servers that both know the tree are two queues, as always: whoever has room first.
func TestAKnownTreeWaitsEverywhere(t *testing.T) {
	a, b, freeA := two(t)
	repo := a.repo(t)
	for _, w := range []*wire{a, b} { // each gets it from a small task
		o := &RunOptions{As: "z", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 20 * time.Second, Cwd: repo, Boat: "never", Quiet: true, NoExec: true, Only: []string{w.cfg.Servers[0].Name}}
		if err := Run(t.Context(), a.cfg, o); err != nil {
			t.Fatal(err)
		}
	}
	defer freeA()
	freeB := b.fills(t)
	before := a.mb() + b.mb()
	var stood atomic.Bool
	go func() {
		for range 100 { // until it stands in both queues with its files there
			time.Sleep(50 * time.Millisecond)
			x, y := a.a.Status().Queue, b.a.Status().Queue
			if len(x) == 1 && len(y) == 1 && !x[0].Coming && !y[0].Coming {
				stood.Store(true)
				break
			}
		}
		freeB()
	}()
	var id string
	o := &RunOptions{As: "x", CPU: 1, MemMB: 6000, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 20 * time.Second, Cwd: repo, Boat: "never", Quiet: true, NoExec: true, OnBox: func(s string) { id = s }}
	at := time.Now()
	if err := Run(t.Context(), a.cfg, o); err != nil || !strings.HasPrefix(id, "b-") || a.mb()+b.mb()-before > 0.1 || time.Since(at) > 12*time.Second {
		t.Errorf("%v: %s, %.1f MB, %s", err, id, a.mb()+b.mb()-before, time.Since(at))
	}
	if !stood.Load() {
		t.Error("it has no place in one of the queues")
	}
}

// Who waits for long says now and then that the files are still needed, and keeps its place.
func TestFilesStayFresh(t *testing.T) {
	old := stayFresh
	stayFresh = 300 * time.Millisecond
	defer func() { stayFresh = old }()
	w := newWireTo(t, "main", "primary", 8192, 1000)
	free := w.fills(t)
	var mu sync.Mutex
	var freed atomic.Bool
	asks, stood, back := 0, false, false
	w.asked = func() {
		mu.Lock()
		defer mu.Unlock()
		asks++
		q := w.a.Status().Queue
		stands := len(q) == 1 && !q[0].Coming || len(q) == 0 && freed.Load() // it has its box
		stood, back = stood || stands, back || stood && !stands
	}
	time.AfterFunc(9*time.Second, func() { freed.Store(true); free() })
	err := errors.Join(w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context {
		o.MemMB, o.Files = 6000, api.FilesDisk
		return t.Context()
	})...)
	mu.Lock()
	defer mu.Unlock()
	if err != nil || asks < 5 || !stood || back || w.mb() > 13 {
		t.Errorf("%v: %d questions, stood %v, lost its place %v, %.1f MB", err, asks, stood, back, w.mb())
	}
}

// A task that waits on several servers sends its files only as long as none has them.
func TestStatusSaysWhoSendsFiles(t *testing.T) {
	is := func(coming bool) *api.ServerStatus {
		return &api.ServerStatus{Queue: []api.Waiter{{RequestID: "r", Agent: "x", Coming: coming}}}
	}
	cfg := &Config{Servers: []Server{{Name: "a"}, {Name: "b"}}}
	for want, l := range map[bool][2]bool{true: {true, true}, false: {true, false}} {
		v := &view{seen: map[string]api.Machine{}, last: map[string]*api.ServerStatus{"a": is(l[0]), "b": is(l[1])}}
		s := v.snapshot(cfg, api.Machine{Name: "me"}, nil, time.Second)
		var b strings.Builder
		Print(&b, s, 0)
		if len(s.Queue) != 1 || s.Queue[0].Coming != want || strings.Contains(b.String(), "sending files") != want {
			t.Errorf("%v: %+v\n%s", l, s.Queue, b.String())
		}
	}
}
