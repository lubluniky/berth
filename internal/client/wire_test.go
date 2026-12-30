package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
)

// uneasy is a server whose own services may get into want.
type uneasy struct {
	quiet
	want atomic.Bool
}

func (u *uneasy) Strain() (string, bool) {
	if u.want.Load() {
		return "its services wait for CPU 30% of the time", false
	}
	return "", false
}

// wire is a real agent behind a link of about 40 MB/s, on which every byte is counted.
type wire struct {
	rt     *unpacker
	host   *uneasy
	a      *agent.Agent
	cfg    *Config
	trees  string
	bytes  atomic.Int64 // of pieces and trees
	sixth  func()       // called once after 6 MB, or at the cut
	passed sync.Once
	cut    int64         // the sending ends in an error after so many bytes
	asked  func()        // called at every question about the store
	hold   chan struct{} // nothing comes before it is closed
	rate   int64         // bytes a second
	later  atomic.Int64  // the clock of the agent is ahead by so much, where a test wants that
	serve  atomic.Pointer[http.Handler]
	drop   func()       // breaks all connections
	inBox  atomic.Int64 // of bytes, those that came while a box waited for them
	gap    atomic.Int64 // between the last question about the store and the next one for a box
	last   atomic.Int64
}

func newWire(t *testing.T) *wire { return newWireTo(t, "main", "primary", 65536, 1000) }

func newWireTo(t *testing.T, name, class string, memMB, diskGB int) *wire {
	if os.Getenv(oneHome) == "" {
		t.Setenv("HOME", t.TempDir())
	}
	t.Setenv("BERTH_SEND_ALL", "")
	w := &wire{rt: &unpacker{engine: engine{gone: map[string]chan struct{}{}}, dir: t.TempDir()}, host: &uneasy{}, trees: t.TempDir(), rate: 40 << 20}
	if err := os.Mkdir(filepath.Join(w.rt.dir, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(&agent.Config{Name: name, Class: class, CPU: 16, MemMB: memMB, DiskGB: diskGB}, w.rt, w.host, t.TempDir(), t.TempDir(), []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	if err == nil {
		err = a.KeepTrees(w.trees)
	}
	if err != nil {
		t.Fatal(err)
	}
	w.a = a
	t.Cleanup(func() { a.Shutdown("end of test") }) // its record is written before its directories go
	serve := a.Handler(true, nil)
	w.serve.Store(&serve)
	h := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if w.asked != nil && r.URL.Path == "/v1/trees/ask" {
			w.asked()
		}
		switch now := time.Now().UnixNano(); {
		case r.URL.Path == "/v1/trees/ask":
			w.last.Store(now)
		case r.URL.Path == "/v1/box" && w.last.Load() > 0:
			w.gap.Store(now - w.last.Swap(0))
		}
		if r.Method == "PUT" {
			r.Body = &onWire{r.Body, w, r.URL.Query().Get("request") == ""}
		}
		(*w.serve.Load()).ServeHTTP(rw, r)
	}))
	t.Cleanup(h.Close)
	w.drop = h.CloseClientConnections
	w.cfg = &Config{Client: "me", Servers: []Server{{Name: name, Addr: strings.TrimPrefix(h.URL, "http://")}}}
	return w
}

type onWire struct {
	io.ReadCloser
	w   *wire
	box bool
}

func (o *onWire) Read(p []byte) (int, error) {
	if o.w.hold != nil {
		<-o.w.hold
	}
	if o.w.cut > 0 && o.w.bytes.Load() > o.w.cut {
		o.w.cut = 0
		if o.w.sixth != nil {
			o.w.passed.Do(o.w.sixth)
		}
		return 0, errors.New("broken")
	}
	n, err := o.ReadCloser.Read(p[:min(len(p), 64<<10)])
	time.Sleep(time.Duration(n) * time.Second / time.Duration(o.w.rate))
	if o.box {
		o.w.inBox.Add(int64(n))
	}
	if o.w.bytes.Add(int64(n)) > 6<<20 && o.w.sixth != nil {
		o.w.passed.Do(o.w.sixth)
	}
	return n, err
}

// repo has 12 MB that do not pack.
func (w *wire) repo(t *testing.T) string {
	dir := t.TempDir()
	if out, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	for i := range 12 {
		if err := os.WriteFile(filepath.Join(dir, string(rune('a'+i))), []byte(big(byte(i), 1<<20)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// start runs n tasks with the same tree at once and checks what each has got.
func (w *wire) start(t *testing.T, n int, repo string, more func(i int, o *RunOptions) context.Context) []error {
	ends := make([]error, n)
	var all sync.WaitGroup
	for i := range n {
		all.Go(func() {
			o := &RunOptions{Command: "", As: "x", CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Wait: time.Minute, Timeout: time.Minute, Cwd: repo, Boat: "never", NoRetry: true, Quiet: true, NoExec: true, Keep: true}
			o.OnBox = func(id string) {
				got, _ := filepath.Glob(filepath.Join(w.rt.work(id), "?"))
				for _, p := range got {
					if b, _ := os.ReadFile(p); string(b) != big(filepath.Base(p)[0]-'a', 1<<20) {
						t.Error(p, "is not what was sent")
					}
				}
				if len(got) != 12 {
					t.Error(id, "has", len(got), "files")
				}
			}
			ctx := t.Context()
			if more != nil {
				ctx = more(i, o)
			}
			ends[i] = Run(ctx, w.cfg, o)
		})
	}
	all.Wait()
	return ends
}

// boxFirst makes the server one that wants no files before a task.
func (w *wire) boxFirst(t *testing.T) {
	if err := os.WriteFile(filepath.Join(w.a.Dir, "files-first-off"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (w *wire) mb() float64 { return float64(w.bytes.Load()) / (1 << 20) }

// However many tasks bring a tree at once, it goes over the wire one time.
func TestOneTreeOnTheWire(t *testing.T) {
	for _, n := range []int{2, 4, 8} {
		w := newWire(t)
		at := time.Now()
		if err := errors.Join(w.start(t, n, w.repo(t), nil)...); err != nil {
			t.Error(err)
		}
		t.Logf("%d tasks: %.1f MB in %s", n, w.mb(), time.Since(at).Round(10*time.Millisecond))
		if w.mb() > 13 {
			t.Errorf("%d tasks bring 12 MB: %.1f MB on the wire", n, w.mb())
		}
	}
}

// The services of the server get into want in the middle of a sending. What has arrived by
// then is used, and does not travel again.
func TestWantDoesNotSendATreeTwice(t *testing.T) {
	w := newWire(t)
	w.boxFirst(t)
	w.sixth = func() { w.host.want.Store(true); w.a.Tick() }
	if err := errors.Join(w.start(t, 1, w.repo(t), nil)...); err != nil {
		t.Error(err)
	}
	if t.Logf("%.1f MB", w.mb()); w.mb() > 13 {
		t.Errorf("%.1f MB on the wire for 12", w.mb())
	}
}

// Tasks without the shared cache take no part in it: each brings its own.
func TestNoCacheWaitsForNobody(t *testing.T) {
	w := newWire(t)
	w.hold = make(chan struct{})
	var asks atomic.Int32
	w.asked = func() {
		if asks.Add(1) == 2 { // else the second one may find what the first has brought
			close(w.hold)
		}
	}
	if err := errors.Join(w.start(t, 2, w.repo(t), func(_ int, o *RunOptions) context.Context { o.NoCache = true; return t.Context() })...); err != nil {
		t.Error(err)
	}
	if t.Logf("%.1f MB", w.mb()); w.mb() < 23 {
		t.Errorf("only %.1f MB on the wire", w.mb())
	}
}

// The same when only a part has arrived by then: the rest comes along with the tree.
func TestWantKeepsThePartThatCame(t *testing.T) {
	w := newWire(t)
	w.boxFirst(t)
	w.sixth = func() { w.host.want.Store(true); w.a.Tick() }
	w.cut = 4 << 20
	if err := errors.Join(w.start(t, 1, w.repo(t), nil)...); err != nil {
		t.Error(err)
	}
	if t.Logf("%.1f MB", w.mb()); w.mb() > 14.5 || w.mb() < 11 {
		t.Errorf("%.1f MB on the wire for 12", w.mb())
	}
}

// A store that has little of a tree and takes nothing is no reason to pass over the cache of the
// project, which has all of it.
func TestWantLeavesTheCacheOfTheProject(t *testing.T) {
	w := newWire(t)
	w.boxFirst(t)
	repo, off := w.repo(t), filepath.Join(w.a.Dir, "trees-off")
	if err := os.WriteFile(off, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(w.start(t, 1, repo, nil)...); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(off)
	some := t.TempDir()
	if out, err := exec.Command("git", "-C", some, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	for _, i := range []byte{0, 1} {
		if err := os.WriteFile(filepath.Join(some, string(rune('a'+i))), []byte(big(i, 1<<20)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	o := &RunOptions{As: "x", CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Wait: time.Minute, Timeout: time.Minute, Cwd: some, Boat: "never", Quiet: true, NoExec: true}
	if err := Run(t.Context(), w.cfg, o); err != nil {
		t.Fatal(err)
	}
	before := w.mb()
	w.asked = func() { w.host.want.Store(true); w.a.Tick() }
	if err := errors.Join(w.start(t, 1, repo, nil)...); err != nil {
		t.Error(err)
	}
	if t.Logf("%.1f MB", w.mb()-before); w.mb()-before > 1 {
		t.Errorf("%.1f MB on the wire, and the cache has it all", w.mb()-before)
	}
}

// ownLink is a link of its own to the same agent.
type ownLink struct {
	io.ReadCloser
	rate  float64              // MB/s
	stall func() time.Duration // before each read
	bytes *atomic.Int64
}

func (l *ownLink) Read(p []byte) (int, error) {
	if l.stall != nil {
		time.Sleep(l.stall())
	}
	n, err := l.ReadCloser.Read(p[:min(len(p), 64<<10, max(4<<10, int(l.rate*(1<<20)/20)))])
	time.Sleep(time.Duration(float64(n) / (l.rate * (1 << 20)) * float64(time.Second)))
	l.bytes.Add(int64(n))
	return n, err
}

// lane gives a client named so. It says how long a task took and how much it sent.
func (w *wire) lane(t *testing.T, name string, rate float64, stall func() time.Duration) func(repo string) (time.Duration, float64) {
	run, _ := w.laneTold(t, name, rate, stall)
	return run
}

func (w *wire) laneTold(t *testing.T, name string, rate float64, stall func() time.Duration) (func(repo string) (time.Duration, float64), *atomic.Int64) {
	var bytes, whole atomic.Int64
	h := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" {
			r.Body = &ownLink{r.Body, rate, stall, &bytes}
			if strings.HasPrefix(r.URL.Path, "/v1/box/") {
				whole.Store(time.Now().UnixNano())
			}
		}
		(*w.serve.Load()).ServeHTTP(rw, r)
	}))
	t.Cleanup(h.Close)
	cfg := &Config{Client: name, Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
	return func(repo string) (time.Duration, float64) {
		want := look(t, repo)
		for p := range want {
			if p == ".git" || strings.HasPrefix(p, ".git/") {
				delete(want, p)
			}
		}
		o := &RunOptions{As: "x", CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Wait: time.Minute, Timeout: time.Minute, Cwd: repo, Boat: "never", NoRetry: true, Quiet: true, NoExec: true}
		o.OnBox = func(id string) { same(t, look(t, w.rt.work(id)), want) }
		at := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := Run(ctx, cfg, o); err != nil {
			t.Error(name, err)
		}
		return time.Since(at), float64(bytes.Load()) / (1 << 20)
	}, &whole
}

// file is a tree of one file of so many MB that does not pack.
func file(t *testing.T, seed byte, mb int) string {
	dir := t.TempDir()
	if out, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	if err := os.WriteFile(filepath.Join(dir, "f"), []byte(big(seed, mb<<20)), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// One with a slow link has begun. Another machine with a fast one does not wait for it, and then
// the slow one has nothing left to bring.
func TestAFastOneWaitsForNoSlowOne(t *testing.T) {
	w := newWire(t)
	repo := w.repo(t)
	slow, fast := w.lane(t, "slow", .25, nil), w.lane(t, "fast", 40, nil)
	var all sync.WaitGroup
	all.Go(func() {
		took, mb := slow(repo)
		t.Logf("slow: %s, %.1f MB", took.Round(100*time.Millisecond), mb)
		if took > 35*time.Second {
			t.Error("the slow one took", took)
		}
	})
	time.Sleep(time.Second)
	took, mb := fast(repo)
	t.Logf("fast: %s, %.1f MB", took.Round(100*time.Millisecond), mb)
	if took > 15*time.Second { // 48 for the slow one
		t.Error("the fast one took", took)
	}
	all.Wait()
}

// Of many files the fast one lays each a moment before the slow one gets to it. The slow one is
// cut off each time, and still does not bring them all beside him.
func TestASlowOneStopsForAFastOne(t *testing.T) {
	w := newWire(t)
	repo := w.repo(t)
	for i := range 24 {
		if err := os.WriteFile(filepath.Join(repo, fmt.Sprintf("more%02d", i)), []byte(big(byte(100+i), 1<<20)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	slow, fast := w.lane(t, "slow", 1, nil), w.lane(t, "fast", 8, nil)
	var all sync.WaitGroup
	all.Go(func() {
		took, mb := slow(repo)
		t.Logf("slow: %s, %.1f MB", took.Round(100*time.Millisecond), mb)
		if mb > 20 {
			t.Errorf("the slow one brings %.1f MB of 36", mb)
		}
	})
	time.Sleep(3 * time.Second)
	took, mb := fast(repo)
	t.Logf("fast: %s, %.1f MB", took.Round(100*time.Millisecond), mb)
	all.Wait()
}

// Two of one machine bring a large file, and their link stops for 6 seconds after every 3.
func TestALinkThatStops(t *testing.T) {
	w := newWire(t)
	repo, from := file(t, 1, 16), time.Now()
	stall := func() time.Duration {
		if in := time.Since(from) % (9 * time.Second); in > 3*time.Second {
			return 9*time.Second - in
		}
		return 0
	}
	var all sync.WaitGroup
	for i := range 2 {
		run := w.lane(t, "me", 4, stall)
		all.Go(func() {
			time.Sleep(time.Duration(i) * 200 * time.Millisecond)
			took, mb := run(repo)
			t.Logf("%d: %s, %.1f MB", i, took.Round(100*time.Millisecond), mb)
			if took > 40*time.Second { // 11 for one alone
				t.Error("took", took)
			}
		})
	}
	all.Wait()
}

// A guest takes from two at a time. Six with the same tree get no turn for ten seconds, and then
// all of them go the old way at once.
func TestSixWithoutATurn(t *testing.T) {
	w := newWireTo(t, "main", "guest", 65536, 1000)
	var all, before sync.WaitGroup
	over := make(chan struct{})
	for i := range 2 {
		run, repo := w.lane(t, "other", 40, func() time.Duration { <-over; return 0 }), file(t, byte(50+i), 9)
		before.Go(func() { run(repo) })
	}
	time.Sleep(1500 * time.Millisecond)
	repo := w.repo(t)
	var went [6]*atomic.Int64
	for i := range 6 {
		run, off := w.laneTold(t, "me", 40, nil)
		went[i] = off
		all.Go(func() {
			took, mb := run(repo)
			t.Logf("%d: %s, %.1f MB", i, took.Round(100*time.Millisecond), mb)
		})
	}
	all.Wait()
	close(over)
	before.Wait()
	first, last := went[0].Load(), went[0].Load()
	for _, w := range went {
		first, last = min(first, w.Load()), max(last, w.Load())
	}
	if apart := time.Duration(last - first); first == 0 || apart > 8*time.Second {
		t.Error("the last tree went off so long after the first:", apart)
	}
}
