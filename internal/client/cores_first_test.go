package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// busy gives all cores of a server away. It still takes tasks that wait for them inside.
func (w *wire) busy(t *testing.T) (free func()) {
	t.Helper()
	b, f := w.a.Reserve("y", api.BoxRequest{RequestID: "busy", Agent: "y", Command: "busy", CPU: 16, MemMB: 1024, DiskGB: 1, Files: api.FilesDisk, Image: "base", Foreign: new(bool), LateCores: true, Keep: true, HoldS: 3600})
	if f != nil {
		t.Fatal(f)
	}
	free = sync.OnceFunc(func() { w.a.Close(b.ID, "stopped", "") })
	t.Cleanup(free)
	return free
}

// knocks shows each request for a box to f, which may answer it.
func (w *wire) knocks(t *testing.T, f func(api.BoxRequest) *api.Fail) {
	old := *w.serve.Load()
	var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/v1/box" {
			data, _ := io.ReadAll(r.Body)
			var q api.BoxRequest
			if err := json.Unmarshal(data, &q); err != nil {
				t.Error(err)
			}
			if no := f(q); no != nil {
				rw.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(rw).Encode(no)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(data))
		}
		old.ServeHTTP(rw, r)
	})
	w.serve.Store(&h)
}

// hears makes a round wait until all servers have said how they are, however busy this machine is.
// It is for tests where none is silent on purpose.
func (r *runner) hears() { r.pauses.rankGrace, r.pauses.spareGrace = time.Minute, time.Minute }

// Where the files are decides among equals only. A has them and could take the task into its
// queue for cores; B has cores now. The task goes to B, with --on a after its 30 seconds and
// without any --on at once, and is never tied to A before B has said no, or says nothing at all.
func TestCoresNowBeforeFiles(t *testing.T) {
	old := moveSoon
	defer func() { moveSoon = old }()
	const all = 11.0 // MB of the 12
	for name, c := range map[string]struct {
		soft, off bool
		soon      time.Duration // moveSoon
		rate      int64         // MB a second to B, 0: as ever
		refuses   bool          // B has no cores after all
		frees     bool          // A has some while the files go to B
		silent    bool          // B does not say how it is while they come
		slow      bool          // or takes long to answer
		atEnd     bool          // or that once, and they have all come when it does
		late      bool          // A says nothing at the end of its way
		want      string
		a, b      [2]float64 // MB sent
	}{
		"--on":                             {soft: true, soon: time.Hour, want: "b", a: [2]float64{all, 13}, b: [2]float64{all, 13}},
		"--on, the box first":              {soft: true, off: true, want: "b", b: [2]float64{0, 13}},
		"--on, B refuses":                  {soft: true, soon: time.Hour, refuses: true, want: "a", a: [2]float64{all, 13}, b: [2]float64{0, 0.1}},
		"--on, A has cores sooner":         {soft: true, soon: time.Hour, rate: 3, frees: true, want: "a", a: [2]float64{all, 13}, b: [2]float64{5, 11}},
		"--on, B is silent under the load": {soft: true, soon: time.Hour, rate: 6, silent: true, want: "a", a: [2]float64{all, 13}, b: [2]float64{0.5, 13}}, // whoever says nothing is not waited for
		"--on, B is slow to answer":        {soft: true, soon: time.Hour, rate: 4, slow: true, want: "b", a: [2]float64{all, 13}, b: [2]float64{all, 13}},
		"--on, B is slow at the end":       {soft: true, soon: time.Hour, atEnd: true, want: "b", a: [2]float64{all, 13}, b: [2]float64{all, 13}},
		"any":                              {soon: time.Hour, want: "b", a: [2]float64{all, 13}, b: [2]float64{all, 13}},
		"any, B refuses":                   {soon: time.Hour, refuses: true, want: "a", a: [2]float64{all, 13}, b: [2]float64{0, 0.1}},
		"any, B refuses, A is silent":      {soon: time.Hour, refuses: true, late: true, want: "a", a: [2]float64{all, 13}, b: [2]float64{0, all}},
		"any, A has cores sooner":          {soon: time.Hour, rate: 3, frees: true, want: "a", a: [2]float64{all, 13}, b: [2]float64{5, 11}},
		"any, half of it is there":         {soon: time.Second, want: "b", a: [2]float64{5, 10}, b: [2]float64{all, 13}},
	} {
		t.Run(name, func(t *testing.T) {
			moveSoon = c.soon
			a, b := newWireTo(t, "a", "primary", 65536, 1000), newWireTo(t, "b", "primary", 65536, 1000)
			a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
			if c.off {
				a.boxFirst(t)
				b.boxFirst(t)
			}
			if c.rate > 0 {
				b.rate = c.rate << 20
			}
			freeA := a.busy(t)
			o := late(time.Minute)
			o.NoTree, o.Cwd, o.As, o.Files, o.Quiet = false, a.repo(t), "check", api.FilesDisk, true
			if c.soft {
				o.Prefer = []string{"a"}
			} else { // both are busy until the files are on their way to A
				freeB := b.busy(t)
				a.rate = 12 << 20
				if c.late {
					a.rate = 4 << 20
					a.mute(t, 9)
				}
				a.sixth = freeB
				if c.soon == time.Second {
					a.sixth = func() { a.rate = 512 << 10; freeB() } // twelve seconds are left when B has cores
				}
			}
			inside, kept := 0, 0 // requests that would have tied it to A, and that kept a place there
			a.knocks(t, func(q api.BoxRequest) *api.Fail {
				if !q.CoresNow && !q.Coming && q.RequestID != "busy" {
					inside++
				}
				if q.CoresNow && q.Prefer && b.mb() > 0.1 {
					kept++
				}
				return nil
			})
			asked := make(chan struct{})
			slowly := sync.OnceFunc(func() { close(asked); time.Sleep(1200 * time.Millisecond) })
			if c.atEnd { // the rest waits for that request: the next one has only the second of a probe
				b.sixth = func() {
					select {
					case <-asked:
					case <-t.Context().Done():
					}
				}
			}
			b.knocks(t, func(q api.BoxRequest) *api.Fail {
				if c.atEnd && b.mb() > 6 {
					slowly()
				}
				if c.refuses && q.CoresNow {
					return api.Failf("full", "b has 0 cores free")
				}
				if c.slow && b.mb() > 0.1 && b.mb() < 11 {
					time.Sleep(1200 * time.Millisecond) // others get a second
				}
				return nil
			})
			if c.frees {
				b.sixth = freeA
			}
			if c.silent {
				b.mute(t, 0.5)
			}
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := start(t, a.cfg, o)
			if !c.silent && !c.late {
				r.hears()
			}
			if c.soft {
				r.place = time.Now().Add(-28 * time.Second)
			}
			ctx, stop := context.WithTimeout(t.Context(), 25*time.Second)
			defer stop()
			conn, _, err := r.acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got := conn.Server.Name; got != c.want || a.mb() < c.a[0] || a.mb() > c.a[1] || b.mb() < c.b[0] || b.mb() > c.b[1] {
				t.Errorf("%s, %.1f MB to a and %.1f MB to b", got, a.mb(), b.mb())
			}
			if c.want == "b" && c.rate > 0 && kept == 0 {
				t.Error("it gave up its place at A while the files went to B")
			}
			if c.want == "b" && inside > 0 {
				t.Errorf("it stood in the queue inside A %d times", inside)
			}
		})
	}
}

// A has the tree from an earlier task. Nobody sends it to B while A has cores as well, and when
// A has none the task runs where that is sooner: at B when the files are there, or at A.
func TestCoresNowAndAnOldTree(t *testing.T) {
	for name, c := range map[string]struct {
		busy, frees bool
		want        string
		most        float64 // MB to B
	}{
		"both have cores":     {false, false, "a", 0.1},
		"only B":              {true, false, "b", 13},
		"only B, then A does": {true, true, "a", 10},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := newWireTo(t, "a", "primary", 65536, 1000), newWireTo(t, "b", "primary", 131072, 1000) // B is asked first
			a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
			repo := a.repo(t)
			o := &RunOptions{As: "z", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 20 * time.Second, Cwd: repo, Boat: "never", Quiet: true, NoExec: true, Only: []string{"a"}}
			if err := Run(t.Context(), a.cfg, o); err != nil {
				t.Fatal(err)
			}
			b.rate = 4 << 20
			if c.busy {
				free := a.busy(t)
				if c.frees {
					b.sixth = free
				}
			}
			o = late(time.Minute)
			o.NoTree, o.Cwd, o.As, o.Files, o.Quiet = false, repo, "check", api.FilesDisk, true
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := start(t, a.cfg, o)
			conn, _, err := r.acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if got := conn.Server.Name; got != c.want || b.mb() > c.most || a.mb() > 13 {
				t.Errorf("%s, %.1f MB to a and %.1f MB to b", got, a.mb(), b.mb())
			}
		})
	}
}

// Both have cores, and A has the tree, so it is asked first; without that B would have been, with
// --on a after its 30 seconds. A breaks off after more than the second that B has for its answer.
// B has that second all the same, and the time to wait is over after it.
func TestALostAnswerAndTheSecondOfB(t *testing.T) {
	a, b := newWireTo(t, "a", "primary", 65536, 1000), newWireTo(t, "b", "primary", 65536, 1000)
	a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
	repo := a.repo(t)
	o := &RunOptions{As: "z", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 20 * time.Second, Cwd: repo, Boat: "never", Quiet: true, NoExec: true, Only: []string{"a"}}
	if err := Run(t.Context(), a.cfg, o); err != nil {
		t.Fatal(err)
	}
	var lost atomic.Int32
	a.knocks(t, func(q api.BoxRequest) *api.Fail {
		if !q.Coming {
			lost.Add(1)
			time.Sleep(1200 * time.Millisecond)
			panic(http.ErrAbortHandler)
		}
		return nil
	})
	n := late(time.Second)
	n.NoTree, n.Cwd, n.As, n.Files, n.Quiet, n.Prefer = false, repo, "check", api.FilesDisk, true, []string{"a"}
	if err := n.prepare(a.cfg); err != nil {
		t.Fatal(err)
	}
	defer n.snapshot.Close()
	r := start(t, a.cfg, n)
	r.hears()
	r.pauses.preferFor = time.Millisecond
	r.place = time.Now().Add(-time.Second)
	conn, _, err := r.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if conn.Server.Name != "b" || lost.Load() != 1 {
		t.Errorf("%s, and A was asked %d times", conn.Server.Name, lost.Load())
	}
}

// A takes nothing, and after the 30 seconds of --on a the others are asked, each for a second. B
// is the better one, and its answer is lost or late. From then on C gets the box first and the
// files with it, as without all this: it may take nothing any more a moment later. The second is
// one for all of them, so after a late answer it is over and C waits for the next round.
func TestALostAnswerToAProbe(t *testing.T) {
	for name, late := range map[string]time.Duration{"lost": 0, "late": 1500 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			a, b, c := newWireTo(t, "a", "primary", 65536, 1000), newWireTo(t, "b", "primary", 4096, 1000), newWireTo(t, "c", "primary", 2048, 1000)
			a.cfg.Servers = append(append(a.cfg.Servers, b.cfg.Servers...), c.cfg.Servers...)
			a.a.SetDrain(true)
			var lost, first atomic.Int32
			var askedB, askedC atomic.Int64
			b.knocks(t, func(api.BoxRequest) *api.Fail {
				if lost.Add(1) == 1 {
					askedB.Store(time.Now().UnixMilli())
					time.Sleep(late)
					panic(http.ErrAbortHandler)
				}
				return api.Failf("full", "not any more")
			})
			c.knocks(t, func(q api.BoxRequest) *api.Fail {
				askedC.CompareAndSwap(0, time.Now().UnixMilli())
				if q.Coming {
					first.Add(1)
				}
				return nil
			})
			o := &RunOptions{As: "z", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 45 * time.Second, Cwd: a.repo(t), Boat: "never", Quiet: true, Prefer: []string{"a"}}
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := start(t, a.cfg, o)
			r.hears()
			r.pauses.preferFor, r.pauses.retryBase = time.Millisecond, time.Second
			r.place = time.Now().Add(-time.Second)
			conn, _, err := r.acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if conn.Server.Name != "c" || lost.Load() == 0 || first.Load() != 0 {
				t.Errorf("%s, B was asked %d times, C was to get the files first %d times", conn.Server.Name, lost.Load(), first.Load())
			}
			if after := askedC.Load() - askedB.Load(); late > 0 && after < 1300 {
				t.Errorf("C was asked %d ms after B, in a second of its own", after)
			}
		})
	}
}

// A spare server is for when no main one can take the task. What it has of the files changes
// nothing about that.
func TestAMainServerBeforeASpareOne(t *testing.T) {
	old := moveSoon
	defer func() { moveSoon = old }()
	for name, c := range map[string]struct {
		has     bool // the spare one has the tree from an earlier task
		full    bool // the main one is, until the task waits or the files are on their way
		refuses bool // it has no cores after all
		silent  bool // it does not say how it is while the files come
		off     bool // both want the box first
		want    string
		a, b    [2]float64 // MB sent
	}{
		"both have room":                    {has: true, want: "a", a: [2]float64{11, 13}, b: [2]float64{0, 0.1}},
		"the main one is free first":        {has: true, full: true, want: "a", a: [2]float64{11, 13}, b: [2]float64{0, 0.1}},
		"the same, the box first":           {has: true, full: true, off: true, want: "a", b: [2]float64{0, 0.1}},
		"files are on their way to a spare": {full: true, want: "a", a: [2]float64{11, 13}, b: [2]float64{5, 11}},
		"the main one is silent":            {has: true, silent: true, want: "b", a: [2]float64{0.5, 13}, b: [2]float64{0, 0.1}}, // then it is as if it were not there
		"the main one refuses":              {has: true, refuses: true, want: "b", a: [2]float64{0, 0.1}, b: [2]float64{0, 0.1}},
	} {
		t.Run(name, func(t *testing.T) {
			moveSoon = time.Second
			a, b := newWireTo(t, "a", "primary", 8192, 1000), newWireTo(t, "b", "guest", 8192, 1000)
			a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
			repo := a.repo(t)
			if c.has {
				o := &RunOptions{As: "z", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 20 * time.Second, Cwd: repo, Boat: "never", Quiet: true, NoExec: true, Only: []string{"b"}}
				if err := Run(t.Context(), a.cfg, o); err != nil {
					t.Fatal(err)
				}
			}
			before := b.mb()
			if c.off {
				a.boxFirst(t)
				b.boxFirst(t)
			}
			a.rate = 6 << 20
			if c.silent { // for longer than anybody waits for its answer
				a.rate = 2 << 20
				a.mute(t, 0.5)
			}
			if c.refuses {
				a.knocks(t, func(q api.BoxRequest) *api.Fail { return api.Failf("full", "a has 0 cores free") })
			}
			if c.full {
				freeA := a.fills(t)
				defer freeA()
				if !c.has {
					b.rate = 6 << 20
					b.sixth = func() { b.rate = 512 << 10; freeA() } // twelve seconds are left when the main one has room
				} else {
					freeB := b.fills(t)
					defer freeB()
					go func() {
						for range 1000 { // until it waits for both, and the spare one is known to have its files
							if x, y := a.a.Status().Queue, b.a.Status().Queue; len(x) == 1 && len(y) == 1 && !y[0].Coming {
								break
							}
							time.Sleep(10 * time.Millisecond)
						}
						freeA()
						time.Sleep(500 * time.Millisecond)
						freeB()
					}()
				}
			}
			o := late(20 * time.Second)
			o.NoTree, o.Cwd, o.As, o.Files, o.MemMB, o.Quiet = false, repo, "check", api.FilesDisk, 6000, true
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := start(t, a.cfg, o)
			if !c.silent {
				r.hears()
			}
			conn, _, err := r.acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			toB := b.mb() - before
			if got := conn.Server.Name; got != c.want || a.mb() < c.a[0] || a.mb() > c.a[1] || toB < c.b[0] || toB > c.b[1] {
				t.Errorf("%s, %.1f MB to the main one and %.1f MB to the spare one", got, a.mb(), toB)
			}
		})
	}
}

// While the files go to B another server gets cores that wants no files before the task. All of
// them would travel anew into its box, so B stays first.
func TestWhoGetsTheFilesStaysFirst(t *testing.T) {
	a, b := newWireTo(t, "a", "primary", 131072, 1000), newWireTo(t, "b", "primary", 65536, 1000) // A is asked first
	a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
	a.boxFirst(t)
	b.rate = 4 << 20
	b.sixth = a.busy(t)
	o := late(time.Minute)
	o.NoTree, o.Cwd, o.As, o.Files, o.Quiet = false, a.repo(t), "check", api.FilesDisk, true
	if err := o.prepare(a.cfg); err != nil {
		t.Fatal(err)
	}
	defer o.snapshot.Close()
	r := start(t, a.cfg, o)
	conn, _, err := r.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := conn.Server.Name; got != "b" || b.mb() < 11 || b.mb() > 13 {
		t.Errorf("%s, %.1f MB to b", got, b.mb())
	}
}

// mute lets the server say nothing about itself while files come to it, once it has so many MB.
func (w *wire) mute(t *testing.T, from float64) {
	old := *w.serve.Load()
	var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" && w.mb() > from && w.mb() < 11.99 {
			for w.mb() < 11.99 && r.Context().Err() == nil {
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(300 * time.Millisecond) // and a little after the last of them
		}
		old.ServeHTTP(rw, r)
	})
	w.serve.Store(&h)
}
