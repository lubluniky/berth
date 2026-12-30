package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// These are of who reviewed the files that go first, as they were when they showed what was
// wrong. "off" and "false" are how it was without that.

// A has the files and is busy, B has cores: after its 30 seconds --on a goes to B.
func TestReviewFilesSoftOn(t *testing.T) {
	for _, mode := range []string{"on", "off"} {
		t.Run(mode, func(t *testing.T) {
			a, b := newWireTo(t, "a", "primary", 65536, 1000), newWireTo(t, "b", "primary", 65536, 1000)
			a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
			if mode == "off" {
				a.boxFirst(t)
				b.boxFirst(t)
			}
			busy, f := a.a.Reserve("y", api.BoxRequest{RequestID: "busy", Agent: "y", Command: "busy", CPU: 16, MemMB: 1024, DiskGB: 1, Files: api.FilesDisk, Image: "base", Foreign: new(bool), LateCores: true})
			if f != nil {
				t.Fatal(f)
			}
			defer a.a.Close(busy.ID, "stopped", "")
			for _, w := range []*wire{a, b} {
				old := *w.serve.Load()
				var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
					if req.Method == "POST" && req.URL.Path == "/v1/box" {
						var q api.BoxRequest
						data, _ := io.ReadAll(req.Body)
						if err := json.Unmarshal(data, &q); err != nil {
							t.Error(err)
						}
						req.Body = io.NopCloser(bytes.NewReader(data))
						t.Logf("%s age=%dms coresNow=%t coming=%t", w.cfg.Servers[0].Name, q.WaitedMS, q.CoresNow, q.Coming)
					}
					old.ServeHTTP(rw, req)
				})
				w.serve.Store(&h)
			}
			o := late(time.Minute)
			o.NoTree, o.Cwd, o.As, o.Prefer, o.Files, o.Quiet = false, a.repo(t), "check", []string{"a"}, api.FilesDisk, true
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := start(t, a.cfg, o)
			fa, fb := a.a.Status().Machine.Free, b.a.Status().Machine.Free
			if r.takes(fa, true) || !r.takes(fa, false) || !r.takes(fb, true) {
				t.Fatalf("bad setup a=%+v b=%+v", fa, fb)
			}
			r.place = time.Now().Add(-28 * time.Second)
			c, box, err := r.acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			srv := c.Server.Name
			if srv == "a" {
				defer a.a.Close(box.ID, "stopped", "")
			} else {
				defer b.a.Close(box.ID, "stopped", "")
			}
			t.Logf("box=%s sent a=%.1f b=%.1f MiB", srv, a.mb(), b.mb())
			if srv != "b" {
				t.Errorf("got %s with no cores while b had room through the preference deadline", srv)
			}
		})
	}
}

// The spare server has the files, and the main one was free first.
func TestReviewSpare(t *testing.T) {
	for _, mode := range []string{"on", "off"} {
		t.Run(mode, func(t *testing.T) {
			a, b := newWireTo(t, "a", "primary", 8192, 1000), newWireTo(t, "b", "guest", 8192, 1000)
			defer a.a.Shutdown("end")
			defer b.a.Shutdown("end")
			a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
			repo := a.repo(t)
			o := &RunOptions{As: "z", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 20 * time.Second, Cwd: repo, Boat: "never", Quiet: true, NoExec: true, Only: []string{"b"}}
			if err := Run(t.Context(), a.cfg, o); err != nil {
				t.Fatal(err)
			}
			if b.mb() < 11 {
				t.Fatalf("guest not warm %.2f", b.mb())
			}
			if mode == "off" {
				a.boxFirst(t)
				b.boxFirst(t)
			}
			freeA, freeB := a.fills(t), b.fills(t)
			defer freeA()
			defer freeB()
			o = late(10 * time.Second)
			o.NoTree, o.Cwd, o.As, o.Files, o.MemMB, o.Quiet = false, repo, "check", api.FilesDisk, 6000, true
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := start(t, a.cfg, o)
			both := make(chan bool, 1)
			go func() {
				for range 300 {
					x, y := a.a.Status().Queue, b.a.Status().Queue
					if len(x) == 1 && len(y) == 1 && !y[0].Coming {
						freeA()
						time.Sleep(500 * time.Millisecond)
						if !r.takes(a.a.Status().Machine.Free, true) && len(a.a.Status().Boxes) == 0 {
							break
						}
						freeB()
						both <- true
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
				freeA()
				freeB()
				both <- false
			}()
			c, box, err := r.acquire(t.Context())
			if !<-both {
				t.Fatal("did not see both queued")
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Log("selected", c.Server.Name, "guest warm, primary freed 500ms earlier", a.mb(), b.mb())
			if c.Server.Name == "b" {
				defer b.a.Close(box.ID, "stopped", "")
				if !r.takes(a.a.Status().Machine.Free, true) {
					t.Fatal("main cannot take task")
				}
				t.Error("selected spare while primary has free resources")
			} else {
				defer a.a.Close(box.ID, "stopped", "")
			}
		})
	}
}

// With --wait 0 a box is there while the files travel.
func TestReviewNow(t *testing.T) {
	for _, up := range []bool{true, false} {
		t.Run(fmt.Sprint(up), func(t *testing.T) {
			w := newWire(t)
			defer w.a.Shutdown("end of test")
			repo := w.repo(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w.sixth = cancel
			o := &RunOptions{Command: "example", As: "foo", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Timeout: time.Minute, Cwd: repo, Boat: "never", NoRetry: true, Quiet: true, NoExec: up, Keep: up}
			if up {
				o.Command = ""
			}
			err := Run(ctx, w.cfg, o)
			t.Logf("up=%v sent while box existed=%d err=%v", up, w.inBox.Load(), err)
			if w.inBox.Load() == 0 {
				t.Error("--wait 0 sends before taking a box")
			}
		})
	}
}

// And nobody else gets its room.
func TestReviewUpRace(t *testing.T) {
	for _, active := range []bool{true, false} {
		t.Run(fmt.Sprint(active), func(t *testing.T) {
			w := newWireTo(t, "main", "primary", 8192, 1000)
			defer w.a.Shutdown("end")
			if !active {
				w.boxFirst(t)
			}
			var other atomic.Bool
			w.sixth = func() {
				b, _ := w.a.Reserve("y", api.BoxRequest{RequestID: "neighbour", Agent: "y", CPU: 1, MemMB: 6000, DiskGB: 1, Files: api.FilesDisk, Image: "base", Keep: true, HoldS: 3600, Foreign: new(bool), LateCores: true})
				other.Store(b != nil)
			}
			err := errors.Join(w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context {
				o.Wait = 0
				o.MemMB = 6000
				o.Files = api.FilesDisk
				return t.Context()
			})...)
			t.Logf("active=%v other=%v sent=%.1f MiB err=%v", active, other.Load(), w.mb(), err)
			if other.Load() || err != nil {
				t.Error("up --wait 0 lost the room")
			}
		})
	}
}

// oneHome says that the tests beside each other have a home already.
const oneHome = "BERTH_TEST_ONE_HOME"

// together is for parts of a test that mostly wait: they run beside each other. t.Parallel does not
// go with the t.Setenv of newWire. What that sets is the same for all, or nobody here reads it.
func together(t *testing.T) (beside func(name string, f func(*testing.T)), wait func()) {
	t.Setenv("HOME", t.TempDir()) // for all of them: one that ends would remove what the others write to
	t.Setenv(oneHome, "1")
	t.Setenv("BERTH_SEND_ALL", "")
	var all sync.WaitGroup
	few := make(chan struct{}, 6)
	return func(name string, f func(*testing.T)) {
		all.Go(func() {
			few <- struct{}{}
			defer func() { <-few }()
			t.Run(name, f)
		})
	}, all.Wait
}

// The look whether the files are there ends in an error, and later than a round waits for it.
// They are sent all the same.
func TestReviewSlowLook(t *testing.T) {
	beside, wait := together(t)
	defer wait()
	for name, c := range map[string]struct {
		second bool
		takes  time.Duration
	}{"late": {false, 3350 * time.Millisecond}, "late, another one is free": {true, 3350 * time.Millisecond}, "never": {false, time.Hour}, "at once": {}} {
		beside(name, func(t *testing.T) {
			a := newWire(t)
			if c.second {
				a.cfg.Servers = append(a.cfg.Servers, newWireTo(t, "second", "primary", 8192, 1000).cfg.Servers...)
			}
			var looks, puts atomic.Int32
			old := *a.serve.Load()
			var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
				if q.URL.Path == "/v1/trees" {
					puts.Add(1)
				}
				if q.URL.Path == "/v1/trees/ask" && q.URL.Query().Get("who") == "" && q.URL.Query().Get("request") != "" {
					looks.Add(1)
					io.Copy(io.Discard, q.Body) // or the server does not notice that nobody waits
					select {
					case <-time.After(c.takes):
						rw.WriteHeader(http.StatusServiceUnavailable)
					case <-q.Context().Done():
					}
					return
				}
				old.ServeHTTP(rw, q)
			})
			a.serve.Store(&h)
			o := late(11 * time.Second)
			o.NoTree, o.Cwd, o.As, o.Files, o.Quiet = false, a.repo(t), "r2", api.FilesDisk, true
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := newRunner(t.Context(), a.cfg, o) // with the pauses of real life
			defer r.close()
			r.reqID = "mine"
			at := time.Now()
			conn, _, err := r.acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if took := time.Since(at); looks.Load() != 1 || puts.Load() != 1 || took > 8*time.Second {
				t.Errorf("%s after %s, %d looks and %d sendings", conn.Server.Name, took, looks.Load(), puts.Load())
			}
		})
	}
}

// silence is a main server, a, that says nothing from some moment on, and another one beside it.
type silence struct {
	class  string
	early  bool // from the sixth MB on
	hangs  bool // it takes the question and never answers
	slow   bool // the rest takes 8 s from then on, with leaves a minute
	leaves bool // the task does not wait for the end of that
	ends   bool // it does not speak again
	known  bool // the other one has the tree from before, but no cores until a has it too
	old    bool // or wants the box first
	wait   time.Duration
	want   string
	till   time.Duration // the other one gets its box so long after the last MB
}

// A server has just got all the files, or almost all, and then nothing more is heard from it: it
// says so at once, or it hangs. Whoever loses an answer to a request for a box goes on as if no
// files were ever sent first, and so the other server has the task as soon as it would have had
// it then: at once, or after the 15 s that every answer has. How little time to wait there is
// changes nothing about that. Nobody waits for one that does not say how it is, either.
func TestReviewSilence(t *testing.T) {
	const soon, one = 9 * time.Second, 30 * time.Second // wide, for busy machines
	silences(t, map[string]silence{
		"spare, muted early":      {class: "guest", early: true, ends: true, wait: 40 * time.Second, want: "b", till: soon},
		"spare":                   {class: "guest", ends: true, wait: 40 * time.Second, want: "b", till: soon},
		"main, muted early":       {class: "primary", early: true, ends: true, wait: 40 * time.Second, want: "b", till: soon},
		"main":                    {class: "primary", ends: true, wait: 40 * time.Second, want: "b", till: soon},
		"main, older":             {class: "primary", old: true, ends: true, wait: 40 * time.Second, want: "b", till: soon},
		"main, has them":          {class: "primary", known: true, ends: true, wait: 12 * time.Second, want: "b", till: soon},
		"spare, little time":      {class: "guest", ends: true, wait: 2 * time.Second, want: "b", till: soon},
		"main, little time":       {class: "primary", ends: true, wait: 2 * time.Second, want: "b", till: soon},
		"spare, a long way":       {class: "guest", early: true, slow: true, leaves: true, wait: 20 * time.Second, want: "b", till: 20 * time.Second},
		"main, a long way":        {class: "primary", early: true, slow: true, leaves: true, wait: 20 * time.Second, want: "b", till: 20 * time.Second},
		"spare, a long way, late": {class: "guest", early: true, slow: true, leaves: true, wait: 3 * time.Second, want: "b", till: 20 * time.Second},
		"main, a long way, late":  {class: "primary", early: true, slow: true, leaves: true, wait: 3 * time.Second, want: "b", till: 20 * time.Second},
		"spare, hangs after":      {class: "guest", hangs: true, ends: true, wait: 14 * time.Second, want: "b", till: one},
		"main, hangs after":       {class: "primary", hangs: true, ends: true, wait: 14 * time.Second, want: "b", till: one},
		"spare, hangs, much time": {class: "guest", hangs: true, ends: true, wait: time.Minute, want: "b", till: one},
		"main, hangs, much time":  {class: "primary", hangs: true, ends: true, wait: time.Minute, want: "b", till: one},
		"spare, hangs, no time":   {class: "guest", hangs: true, ends: true, wait: 2 * time.Second, want: "b", till: one},
		"spare, hangs":            {class: "guest", early: true, hangs: true, ends: true, wait: 40 * time.Second, want: "b", till: one},
		"main, hangs":             {class: "primary", early: true, hangs: true, ends: true, wait: 40 * time.Second, want: "b", till: one},
	})
}

func silences(t *testing.T, cases map[string]silence) {
	beside, wait := together(t)
	defer wait()
	for name, c := range cases {
		beside(name, func(t *testing.T) {
			a, b := newWireTo(t, "a", "primary", 131072, 1000), newWireTo(t, "b", c.class, 65536, 1000)
			repo := a.repo(t)
			if c.known {
				o := &RunOptions{As: "z", CPU: 1, MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: 20 * time.Second, Cwd: repo, Boat: "never", Quiet: true, NoExec: true}
				if err := Run(t.Context(), b.cfg, o); err != nil {
					t.Fatal(err)
				}
			}
			before, free := b.mb(), func() {}
			if c.known {
				free = sync.OnceFunc(b.busy(t))
			}
			if c.old {
				b.boxFirst(t)
			}
			a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
			a.rate = 6 << 20
			var early, gone atomic.Bool
			var came atomic.Int64
			a.sixth = func() {
				if early.Store(c.early); c.slow {
					if a.rate = 768 << 10; c.leaves {
						a.rate = 96 << 10
					}
				}
			}
			old := *a.serve.Load()
			var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
				switch {
				case gone.Load() && c.ends,
					!gone.Load() && early.Load() && (q.URL.Path == "/v1/status" || q.URL.Path == "/v1/box"):
					if c.hangs {
						io.Copy(io.Discard, q.Body)
						<-q.Context().Done()
						return
					}
					rw.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				old.ServeHTTP(rw, q)
				switch {
				case q.URL.Path == "/v1/trees":
					came.Store(time.Now().UnixNano())
				case q.URL.Path == "/v1/trees/ask" && came.Load() != 0: // the last that the client has to know
					gone.Store(true)
					free()
				}
			})
			a.serve.Store(&h)
			o := late(c.wait)
			o.NoTree, o.Cwd, o.As, o.Files, o.Quiet = false, repo, "r2", api.FilesDisk, true
			if err := o.prepare(a.cfg); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			r := newRunner(t.Context(), a.cfg, o) // with the pauses of real life
			defer r.close()
			if c.old {
				r.hears() // while a is slow to say how it is, b may take the box, and the files come later
			}
			r.reqID = "mine"
			at := time.Now()
			conn, _, err := r.acquire(t.Context())
			if c.leaves && came.Load() == 0 {
				came.Store(at.UnixNano())
			}
			took := time.Since(time.Unix(0, came.Load())).Round(time.Millisecond)
			if err != nil || gone.Load() == c.leaves {
				t.Fatal(err, "after", took, "all came:", gone.Load())
			}
			mb := b.mb() - before
			if got := conn.Server.Name; got != c.want || mb > 13 || c.till > 0 && took > c.till {
				t.Errorf("%s, %s after the files, %.1f MB to b", got, took, mb)
			}
			t.Logf("%s, %s after the files, %.1f MB to b", conn.Server.Name, took, mb)
		})
	}
}

// It is not our turn to send yet: we come again, and take no box for that. But not for ever.
func TestReviewNotOurTurn(t *testing.T) {
	for name, c := range map[string]struct{ turns, puts int32 }{"it comes": {2, 3}, "it never comes": {1000, 4}} {
		w := newWire(t)
		var puts atomic.Int32
		old := *w.serve.Load()
		var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
			if q.URL.Path == "/v1/trees" && puts.Add(1) <= c.turns && q.URL.Query().Get("request") != "" {
				rw.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(rw).Encode(api.Failf("again", "others are sending"))
				return
			}
			old.ServeHTTP(rw, q)
		})
		w.serve.Store(&h)
		if err := errors.Join(w.start(t, 1, w.repo(t), nil)...); err != nil {
			t.Fatal(err)
		}
		if n, box := puts.Load(), w.inBox.Load() > 64<<10; n != c.puts || box != (c.turns > 2) || w.mb() < 11 || w.mb() > 13 {
			t.Errorf("%s: %d sendings, %.1f MB, %d bytes of it while a box waited", name, n, w.mb(), w.inBox.Load())
		}
	}
}

// Tasks of another machine that have no box send to a spare server, slowly. One that has a box
// there gets its files all the same.
func TestReviewGuestTurns(t *testing.T) {
	w := newWireTo(t, "spare", "guest", 65536, 1000)
	for _, id := range []string{"slow1", "slow2"} {
		if _, f := w.a.Reserve("other", api.BoxRequest{RequestID: id, CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Agent: "x", Foreign: new(bool), Coming: true}); f == nil || f.Code != "files" {
			t.Fatal(f)
		}
		pr, pw := io.Pipe()
		q, _ := http.NewRequestWithContext(t.Context(), "PUT", "http://"+w.cfg.Servers[0].Addr+"/v1/trees?request="+id+"&key="+strings.Repeat("0", 32), pr)
		q.Host = "spare"
		q.Header.Set(api.Header, "1")
		q.Header.Set(api.ClientHeader, "other")
		go func() {
			if res, err := http.DefaultClient.Do(q); err == nil {
				res.Body.Close()
			}
		}()
		go pw.Write([]byte{0x1f, 0x8b, 8})
		t.Cleanup(func() { pw.CloseWithError(io.ErrUnexpectedEOF) })
	}
	time.Sleep(300 * time.Millisecond)
	at := time.Now()
	if err := errors.Join(w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context {
		o.Only, o.Wait = []string{"spare"}, 0 // the box first
		return t.Context()
	})...); err != nil {
		t.Error(err)
	}
	if took := time.Since(at); took > 9*time.Second {
		t.Error("it is held up for", took)
	}
}

// What news there is of a look that fails, of files that arrive, and of files that are still there.
func TestReviewNews(t *testing.T) {
	r := &runner{o: &RunOptions{Quiet: true, Wait: time.Minute}, conns: map[string]*Conn{"a": {Server: Server{Name: "a"}}, "b": {Server: Server{Name: "b"}}}}
	e := &r.early
	e.begin(r)
	look := &sendJob{}
	e.jobs["b"] = look
	e.hear(arrival{server: "b", job: look, at: time.Now(), err: ErrLink})
	if e.no["b"] != 0 || e.asked["b"].IsZero() {
		t.Error("a look that fails is not a sending, and is not asked for again:", e.no, e.asked)
	}
	j := &sendJob{send: true}
	e.jobs["a"] = j
	if !e.hear(arrival{server: "a", job: j, at: time.Now().Add(-2 * time.Second)}) {
		t.Fatal("nothing has arrived")
	}
	got, again := e.gotAt, &sendJob{}
	e.jobs["a"] = again // it is looked at once more whether they are there
	if e.hear(arrival{server: "a", job: again, at: time.Now()}) || e.gotAt != got {
		t.Error("that they are still there is no news, and gives no new time")
	}
}

// The last files arrive while a round asks the servers how they are. It does not wait to the end
// for one that says nothing: that is not the load on the link any more.
func TestReviewNewsEndsTheRound(t *testing.T) {
	r := newRunner(t.Context(), sites(newSite(t, "a", func(s *site) { s.slow = time.Hour })), small(time.Minute))
	defer r.close()
	r.early.begin(r)
	j := &sendJob{send: true}
	r.early.jobs["a"] = j
	r.early.news <- arrival{server: "a", job: j, at: time.Now()}
	at := time.Now()
	if _, why := r.rank(t.Context()); time.Since(at) > 3*time.Second || len(why) != 1 {
		t.Error("it waits for", time.Since(at), why)
	}
}

// The files are on their way to one that has lost its cores, and another one has some. That one is
// left alone for a few seconds, and so there is one more round when the time to wait is over: it
// goes as if no files were ever sent first.
func TestReviewSlowOneHoldsOthers(t *testing.T) {
	r := &runner{o: &RunOptions{Quiet: true, Wait: time.Minute}, conns: map[string]*Conn{"a": {Server: Server{Name: "a"}}, "b": {Server: Server{Name: "b"}}}}
	e := &r.early
	e.begin(r)
	e.off = false
	ctx, stop := context.WithCancel(t.Context())
	j := &sendJob{send: true, slow: time.Now().Add(-time.Second), stop: stop, drop: make(chan struct{}), end: make(chan struct{})}
	go func() { <-ctx.Done(); close(j.end) }()
	e.jobs["a"] = j
	e.asked["a"], e.asked["b"] = time.Now(), time.Now()
	l := []candidate{{c: r.conns["a"], late: true, can: []string{api.FilesFirst}}, {c: r.conns["b"], late: true, now: true}}
	e.round(l)
	for _, c := range l {
		e.offered(c)
	}
	if e.act(t.Context()); e.jobs["a"] != j || !e.giveUp() {
		t.Error("it is given up at once, or the other one never asked")
	}
	if ctx.Err() == nil || len(e.jobs) > 0 || e.on() || e.coming(l[0]) || e.giveUp() {
		t.Error("there is one such round and no more, and the files are not sent first any more")
	}
}
