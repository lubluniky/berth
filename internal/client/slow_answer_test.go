package client

import (
	"cmp"
	"context"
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

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// answers makes the server take so long for each request for a box, by its number from 1 on. The
// count is of those.
func (w *wire) answers(after func(n int32) time.Duration) *atomic.Int32 {
	calls, old := &atomic.Int32{}, *w.serve.Load()
	var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
		if q.Method == "POST" && q.URL.Path == "/v1/box" {
			d := after(calls.Add(1))
			if d > 15*time.Second { // nobody waits for that: read it, or we do not hear when he goes
				_, _ = io.Copy(io.Discard, q.Body)
				<-q.Context().Done()
				return
			}
			time.Sleep(d)
		}
		old.ServeHTTP(rw, q)
	})
	w.serve.Store(&h)
	return calls
}

func takesLong(int32) time.Duration { return 1350 * time.Millisecond }

func onlyOnce(n int32) time.Duration {
	if n > 1 {
		return time.Hour
	}
	return 0
}

func slowsDown(n int32) time.Duration {
	if n > 1 {
		return 6 * time.Second
	}
	return 0
}

// These two are of who reviewed it for the third time. The server that --on names is free and
// needs 1.35 s for an answer. That there is another one on the list, which nobody asks, took the
// task its place.
func TestR3Full(t *testing.T) {
	w := newWire(t)
	calls := w.answers(takesLong)
	var other atomic.Int32
	b := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		other.Add(1)
		http.Error(rw, "not preferred", http.StatusServiceUnavailable)
	}))
	defer b.Close()
	w.cfg.Servers = append(w.cfg.Servers, Server{Name: "b", Addr: strings.TrimPrefix(b.URL, "http://")})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	at := time.Now()
	errs := w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context {
		o.Wait, o.Prefer = 2*time.Second, []string{"main"}
		return ctx
	})
	if errs[0] != nil || other.Load() != 0 || calls.Load() == 0 {
		t.Error(errs[0], "after", time.Since(at), calls.Load(), "requests, and to the other one", other.Load())
	}
}

func TestR3Slow(t *testing.T) {
	beside, wait := together(t)
	defer wait()
	for mode, c := range map[string]struct {
		wait     time.Duration
		one, off bool
		after    func(int32) time.Duration
		lost     bool
		rate     int64 // MB a second, 0: as ever
	}{
		"slow": {wait: 2 * time.Second, after: takesLong},
		"long": {wait: 10 * time.Second, after: takesLong},
		"one":  {wait: 2 * time.Second, after: takesLong, one: true},
		"off":  {wait: 2 * time.Second, after: takesLong, off: true},
		// Slower than one that others could stand in for may be. Nobody can here.
		"slower":    {wait: 10 * time.Second, after: slowsDown},
		"lost-late": {wait: 2 * time.Second, after: onlyOnce, lost: true},
		// The files take so long that it is asked again while they travel, and that request hangs.
		"lost-between": {wait: 2 * time.Second, after: onlyOnce, lost: true, rate: 3},
		"lost-long":    {wait: 10 * time.Second, after: onlyOnce, lost: true},
	} {
		beside(mode, func(t *testing.T) {
			a := newWire(t)
			if !c.one {
				a.cfg.Servers = append(a.cfg.Servers, newWireTo(t, "b", "primary", 65536, 1000).cfg.Servers...)
			}
			if c.off {
				a.boxFirst(t)
			}
			calls := a.answers(c.after)
			o := late(c.wait)
			o.Prefer = []string{"main"}
			if c.rate > 0 {
				a.rate = c.rate << 20
			}
			got, took, err := a.place(t, o)
			switch {
			case c.lost && (got != "" || took > 43*time.Second || calls.Load() > 3): // as ever: a main server is asked for cores and then for a place, 15 s each
				t.Errorf("%q %s after the files, with %d requests", got, took, calls.Load())
			case !c.lost && got != "main":
				t.Errorf("%q after %s: %v", got, took, err)
			}
		})
	}
}

// place asks for a box for a new tree. It says where that is, and how long it took once this
// server had the files.
func (w *wire) place(t *testing.T, o *RunOptions) (string, time.Duration, error) {
	o.NoTree, o.Cwd, o.As, o.Files, o.Quiet = false, w.repo(t), "slow", api.FilesDisk, true
	if err := o.prepare(w.cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.snapshot.Close() })
	r := newRunner(t.Context(), w.cfg, o) // with the pauses of real life
	t.Cleanup(r.close)
	r.reqID = "mine"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var got atomic.Pointer[time.Time]
	old := *w.serve.Load()
	var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
		old.ServeHTTP(rw, q)
		if now := time.Now(); q.Method == "PUT" && q.URL.Path == "/v1/trees" {
			got.Store(&now)
		}
	})
	w.serve.Store(&h)
	at := time.Now()
	c, _, err := r.acquire(ctx)
	if p := got.Load(); p != nil {
		at = *p
	}
	if err != nil {
		return "", time.Since(at), err
	}
	return c.Server.Name, time.Since(at), nil
}

// A free server that is slow to answer gets the task, whatever else is on the list. What cannot
// take the task changes nothing, and what could take it gets no second copy of the files.
func TestReviewSlowAnswer(t *testing.T) {
	beside, wait := together(t)
	defer wait()
	for name, c := range map[string]struct {
		class string
		mem   int
		o     func(*RunOptions)
		b     func(*testing.T, *wire)
	}{
		"alone":                          {},
		"another one is free":            {class: "primary", mem: 16384},
		"a spare one is free":            {class: "guest", mem: 65536},
		"--on leaves it out":             {class: "primary", mem: 65536, o: func(o *RunOptions) { o.Prefer = []string{"main"} }},
		"--only leaves it out":           {class: "primary", mem: 65536, o: func(o *RunOptions) { o.Only = []string{"main"} }},
		"a spare one, for a kept box":    {class: "guest", mem: 65536, o: func(o *RunOptions) { o.Keep = true }},
		"a spare one, for foreign code":  {class: "guest", mem: 65536, o: func(o *RunOptions) { o.NoCache = true }},
		"it is too small":                {class: "primary", mem: 1024},
		"a spare one, and too small too": {class: "guest", mem: 1024},
		"it is out of work":              {class: "primary", mem: 65536, b: func(_ *testing.T, b *wire) { b.a.SetDrain(true) }},
		"it is full":                     {class: "primary", mem: 8192, b: func(t *testing.T, b *wire) { b.fills(t) }},
	} {
		beside(name, func(t *testing.T) {
			a, o := newWire(t), late(2*time.Second)
			o.MemMB = 6000
			var b *wire
			if c.class != "" {
				b = newWireTo(t, "b", c.class, c.mem, 1000)
				a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
				if c.b != nil {
					c.b(t, b)
				}
			}
			if c.o != nil {
				c.o(o)
			}
			calls := a.answers(takesLong)
			got, took, err := a.place(t, o)
			if got != "main" || b != nil && b.mb() > 0.1 {
				t.Errorf("%q after %s and %d requests: %v", got, took, calls.Load(), err)
			}
		})
	}
}

// Two servers that say nothing: each has 15 seconds for its answer, as ever. Then it is over.
func TestReviewAllSilent(t *testing.T) {
	a, b := newWireTo(t, "a", "guest", 65536, 1000), newWireTo(t, "b", "guest", 65536, 1000)
	a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
	a.answers(onlyOnce)
	b.answers(onlyOnce)
	if got, took, err := a.place(t, late(2*time.Second)); got != "" || took > 42*time.Second {
		t.Errorf("%q after %s: %v", got, took, err)
	}
}

// boxTakes makes every answer with a box so late. All others come at once.
func (w *wire) boxTakes(d time.Duration) {
	old := *w.serve.Load()
	var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
		if q.Method != "POST" || q.URL.Path != "/v1/box" {
			old.ServeHTTP(rw, q)
			return
		}
		out := httptest.NewRecorder()
		if old.ServeHTTP(out, q); out.Code == 200 {
			time.Sleep(d)
		}
		rw.WriteHeader(out.Code)
		_, _ = rw.Write(out.Body.Bytes())
	})
	w.serve.Store(&h)
}

// neverRead leaves the files of a request standing in line for ever.
func (w *wire) neverRead(t *testing.T) {
	old, over := *w.serve.Load(), make(chan struct{})
	t.Cleanup(func() { close(over) }) // who does not read does not hear that he is gone
	var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
		if q.Method == "PUT" && q.URL.Path == "/v1/trees" && q.URL.Query().Get("request") != "" {
			<-over
			return
		}
		old.ServeHTTP(rw, q)
	})
	w.serve.Store(&h)
}

// A server has taken all the time that there is for an answer. From then on the task goes on as
// if no files were ever sent first, and gets its box where it would have had it then.
func TestReviewHeSaidNothing(t *testing.T) {
	beside, wait := together(t)
	defer wait()
	for name, c := range map[string]struct {
		wait  time.Duration
		a, b  func(int32) time.Duration
		box   time.Duration // so long a takes for one
		rate  int64         // to a, so that the other one has said again how it is
		class string        // of b
		line  bool          // the files stand in line there
		want  string
		till  time.Duration
	}{
		"it speaks again": {wait: time.Minute, want: "main", till: 25 * time.Second, a: func(n int32) time.Duration {
			if n == 2 {
				return time.Hour
			}
			return 0
		}},
		"and the other one takes long": {wait: 2 * time.Second, box: 8 * time.Second, rate: 4 << 20, class: "primary", b: func(int32) time.Duration { return time.Hour }, want: "main", till: 36 * time.Second},
		"and there is a line":          {wait: 2 * time.Second, a: func(int32) time.Duration { return time.Hour }, class: "guest", line: true, want: "b", till: 29 * time.Second},
	} {
		beside(name, func(t *testing.T) {
			w := newWire(t)
			if c.a != nil {
				w.answers(c.a)
			}
			if c.rate > 0 {
				w.rate = c.rate
			}
			if c.box > 0 {
				w.boxTakes(c.box)
			}
			if c.class != "" {
				b := newWireTo(t, "b", c.class, 65536, 1000)
				w.cfg.Servers = append(w.cfg.Servers, b.cfg.Servers...)
				if c.b != nil {
					b.answers(c.b)
				}
				if c.line {
					b.neverRead(t)
				}
			}
			at := time.Now()
			got, _, err := w.place(t, late(c.wait))
			if took := time.Since(at); got != c.want || took > c.till {
				t.Errorf("%q after %s: %v", got, took, err)
			} else {
				t.Log(got, took)
			}
		})
	}
}

// The turn of the files does not come. That is waiting, and at its end the box comes first.
func TestReviewNoTurnInTheLine(t *testing.T) {
	w := newWire(t)
	w.neverRead(t)
	at := time.Now()
	if got, _, err := w.place(t, late(2*time.Second)); got != "main" || time.Since(at) > 8*time.Second {
		t.Errorf("%q after %s: %v", got, time.Since(at), err)
	}
}

// The answer to a request for a box is lost. From then on it is as if no files were ever sent
// first: the others are asked in the order of old, those that were left out too, and what was
// asked only for cores or for the files is asked for the box. The time in which a server had room
// for the task and only the files were missing was no waiting.
func TestReviewTheOldWay(t *testing.T) {
	file, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	o := &RunOptions{Quiet: true, Wait: time.Minute, snapshot: file, treesKey: "x", pieces: []tree.Piece{{Sum: "x", Size: minFirst}}}
	r := &runner{o: o, conns: map[string]*Conn{}}
	var l []candidate
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		r.conns[n] = &Conn{Server: Server{Name: n}}
		l = append(l, candidate{c: r.conns[n], late: true, now: true, can: []string{api.FilesFirst}})
	}
	l[4].now = false
	l = append(l, candidate{c: r.conns["d"], late: true})
	e := &r.early
	e.begin(r)
	if e.round([]candidate{{c: l[0].c}}); e.on() {
		t.Error("nobody takes files first, and yet it is on")
	}
	if e.round(l); !e.on() {
		t.Error("it is not on")
	}
	e.there["d"] = time.Now()
	todo := e.order(l)
	names := func(l []candidate) (s string) {
		for _, c := range l {
			s += c.c.Server.Name
		}
		return
	}
	if names(todo) != "dabcde" {
		t.Error("the files count for nothing:", names(todo))
	}
	e.offered(l[0])                     // a has room
	e.asked["b"] = time.Now()           // b does not have them
	if _, skip := e.hold(l[1]); !skip { // so it is left out
		t.Error("b is asked")
	}
	if only, skip := e.hold(l[5]); !only || skip {
		t.Error("d has them, and is not asked for cores only")
	}
	e.roomAt = time.Now().Add(-time.Minute)
	lost := time.Now().Add(-10 * time.Second)
	e.turnOff(lost)
	if got := names(e.rest(l[5], []candidate{l[4], l[2]})); got != "abce" { // d has just been asked
		t.Error("asked after that:", got)
	}
	if got := names(e.order(l)); got != "abcded" || e.on() || e.coming(l[0]) {
		t.Error("and in the next round:", got)
	}
	if only, skip := e.hold(l[1]); only || skip || e.act(t.Context()) || e.going() || e.giveUp() {
		t.Error("it goes on all the same")
	}
	if e.sent < 49*time.Second || e.sent > 51*time.Second {
		t.Error("no waiting was", e.sent)
	}
	was := e.sent
	if e.turnOff(time.Now()); e.sent != was {
		t.Error("it ends a second time")
	}
	if e.begin(r); e.on() {
		t.Error("the task begins with it once more")
	}

	// Nobody takes files first, and the time is over. Then that is so for good, whoever comes later.
	var none early
	none.begin(r)
	if none.round([]candidate{{c: l[0].c}}); none.giveUp() {
		t.Error("there is one more round, though nothing was other than ever")
	}
	if none.round(l); none.on() {
		t.Error("it is on once more")
	}

	// The server with room has none after all: then the task waits like any other.
	var full, last early
	full.begin(r)
	full.round(l)
	full.offered(l[0])
	full.roomAt = time.Now().Add(-time.Minute)
	full.full(l[0], true)
	if full.turnOff(time.Now()); full.on() || full.sent != 0 {
		t.Error("no waiting was", full.sent)
	}
	r.last = true // the last try has no time to wait
	last.begin(r)
	if last.round(l); last.on() {
		t.Error("the files are to go first in the last try")
	}
}

// Only what travels is no waiting, not to stand in line for that, and not what comes after it.
func TestReviewLineIsWaiting(t *testing.T) {
	r := &runner{o: &RunOptions{Quiet: true, Wait: time.Minute}}
	e := &r.early
	e.begin(r)
	j := &sendJob{send: true, end: make(chan struct{})}
	e.jobs["a"], e.free = j, true
	is := func(what string, going bool, want time.Duration) {
		t.Helper()
		if e.count(); e.going() != going || (e.sent-want).Abs() > 40*time.Millisecond {
			t.Errorf("%s: %v, %s counted and not %s", what, e.going(), e.sent, want)
		}
	}
	const step = 100 * time.Millisecond
	j.moves.still = time.Now()
	time.Sleep(step)
	is("it has just been asked", true, 0)
	j.moves.still = time.Now().Add(-inLine)
	is("in line", false, 0)
	j.moves.set(true)
	at := time.Now()
	time.Sleep(step)
	is("on its way", true, time.Since(at))
	j.moves.set(false)
	was := e.sent
	j.moves.still = time.Now().Add(-inLine)
	is("in line again", false, was)
	j.moves.set(true)
	at = time.Now()
	time.Sleep(step)
	was += time.Since(at)
	j.moves.set(false)
	close(j.end)
	time.Sleep(step)
	is("it is there, and nobody has heard it", true, was)
	e.free = false
	is("there is no room any more", false, was)
	last := &sendJob{send: true, end: make(chan struct{})}
	e.jobs["a"], e.free = last, true
	last.moves.set(true)
	at = time.Now()
	time.Sleep(step)
	was += time.Since(at)
	last.moves.set(false)
	e.hear(arrival{server: "a", job: last, at: time.Now()})
	is("we hear of it before anybody has counted", false, was)
}

// To make a box takes longer than to say that the files may come. Who took that for a measure left
// when his box was there. This is of the fourth review.
func TestR4Jump(t *testing.T) {
	beside, wait := together(t)
	defer wait()
	for name, c := range map[string]struct {
		class         string
		run, only     bool
		another, slow bool
		wait          time.Duration
	}{
		"up":                        {class: "primary"},
		"run":                       {class: "primary", run: true},
		"up, --only":                {class: "primary", only: true},
		"run, --only":               {class: "primary", run: true, only: true},
		"a spare one, little time":  {class: "guest", only: true, wait: 2 * time.Second},
		"another one is free":       {class: "primary", another: true},
		"it takes longer than that": {class: "primary", slow: true},
	} {
		beside(name, func(t *testing.T) {
			w, target := newWireTo(t, "main", c.class, 65536, 1000), http.Handler(nil)
			target = *w.serve.Load()
			var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
				if q.Method != "POST" || q.URL.Path != "/v1/box" {
					target.ServeHTTP(rw, q)
					return
				}
				out := httptest.NewRecorder()
				target.ServeHTTP(out, q)
				switch {
				case out.Code != 200 && !c.slow:
					time.Sleep(950 * time.Millisecond)
				case out.Code == 200 && c.slow:
					time.Sleep(9 * time.Second)
				case out.Code == 200:
					time.Sleep(2450 * time.Millisecond)
				}
				rw.WriteHeader(out.Code)
				_, _ = rw.Write(out.Body.Bytes())
			})
			w.serve.Store(&h)
			var other *wire
			if c.another {
				other = newWireTo(t, "b", "primary", 16384, 1000)
				w.cfg.Servers = append(w.cfg.Servers, other.cfg.Servers...)
			}
			errs := w.start(t, 1, w.repo(t), func(_ int, o *RunOptions) context.Context {
				if o.Wait = cmp.Or(c.wait, 3*time.Second); c.run {
					o.NoExec, o.Keep, o.Command = false, false, "true"
				}
				if o.MemMB = 6000; c.only {
					o.Only = []string{"main"}
				} else if !c.another {
					o.Prefer = []string{"main"}
				}
				return t.Context()
			})
			if errs[0] != nil || other != nil && other.mb() > 0.1 {
				t.Error(errs[0])
			}
		})
	}
}

// A has made the box, and its answer takes 8 s. B is free when A is asked, and says nothing or
// closes after that. The task gets the box that is there, however short its time to wait is, and
// runs once. This is of the fifth review: who left A after 5 s for B had none in the end.
func TestR5TheBoxIsThere(t *testing.T) {
	beside, wait := together(t)
	defer wait()
	for name, c := range map[string]struct {
		a, b   string
		closes bool
		wait   time.Duration
	}{
		"b says nothing":                 {a: "primary", b: "primary", wait: 10 * time.Second},
		"b closes":                       {a: "primary", b: "primary", closes: true, wait: 3 * time.Second},
		"both are spare, b says nothing": {a: "guest", b: "guest", wait: 10 * time.Second},
		"both are spare, b closes":       {a: "guest", b: "guest", closes: true, wait: 3 * time.Second},
		"b is spare, and says nothing":   {a: "primary", b: "guest", wait: 10 * time.Second},
		"b is spare, and closes":         {a: "primary", b: "guest", closes: true, wait: 3 * time.Second},
	} {
		beside(name, func(t *testing.T) {
			a, b := newWireTo(t, "a", c.a, 65536, 1000), newWireTo(t, "b", c.b, 4096, 1000)
			a.cfg.Servers = append(a.cfg.Servers, b.cfg.Servers...)
			var boxes, asked atomic.Int32
			atA, atB := *a.serve.Load(), *b.serve.Load()
			var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
				if q.Method != "POST" || q.URL.Path != "/v1/box" {
					atA.ServeHTTP(rw, q)
					return
				}
				out := httptest.NewRecorder()
				if atA.ServeHTTP(out, q); out.Code == 200 && boxes.Add(1) == 1 {
					b.a.SetDrain(c.closes)
					select {
					case <-time.After(8 * time.Second):
					case <-q.Context().Done():
						return
					}
				}
				rw.WriteHeader(out.Code)
				_, _ = rw.Write(out.Body.Bytes())
			})
			a.serve.Store(&h)
			var g http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
				if q.URL.Path == "/v1/status" {
					asked.Add(1)
				}
				if boxes.Load() > 0 && !c.closes {
					_, _ = io.Copy(io.Discard, q.Body) // or we do not hear when he goes
					<-q.Context().Done()
					return
				}
				atB.ServeHTTP(rw, q)
			})
			b.serve.Store(&g)
			var id string
			errs := a.start(t, 1, a.repo(t), func(_ int, o *RunOptions) context.Context {
				files := o.OnBox
				o.OnBox = func(got string) { id = got; files(got) }
				o.Wait, o.NoExec, o.Keep, o.Command, o.NoRetry = c.wait, false, false, "make it", false
				return t.Context()
			})
			runs := append(a.rt.began(), b.rt.began()...)
			if errs[0] != nil || !strings.HasPrefix(id, "a-") || boxes.Load() != 1 || len(a.rt.began()) != 1 || len(runs) != 1 || asked.Load() == 0 {
				t.Errorf("%v: box %q, %d were made there, commands %q, and b was asked %d times how it is", errs[0], id, boxes.Load(), runs, asked.Load())
			}
			if b.mb() > 0.1 {
				t.Errorf("%.1f MB went to b", b.mb())
			}
		})
	}
}

// Two sendings stand still. The other tasks of the machine do not wait for that, whatever their
// time to wait is: the next ones take the turns, or the box comes first. This too is of the fourth
// review. The two go on when the others are done, so a busy machine changes nothing, or after 25 s:
// those who wait for them in vain take the box first after 30.
func TestR4Jam(t *testing.T) {
	beside, wait := together(t)
	defer wait()
	const n = 14
	for name, c := range map[string]struct {
		class string
		wait  time.Duration
		jams  int32
	}{
		"up, little time":    {class: "primary", wait: 2 * time.Second, jams: 2},
		"up":                 {class: "primary", wait: time.Minute, jams: 2},
		"more than may pass": {class: "primary", wait: time.Minute, jams: 6},
		"a spare one":        {class: "guest", wait: time.Minute, jams: 1},
	} {
		beside(name, func(t *testing.T) {
			w := newWireTo(t, "main", c.class, 65536, 1000)
			target, puts, goOn := *w.serve.Load(), atomic.Int32{}, make(chan struct{})
			release := sync.OnceFunc(func() { close(goOn) })
			var late atomic.Bool
			stands := sync.OnceFunc(func() { time.AfterFunc(25*time.Second, func() { late.Store(true); release() }) })
			var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, q *http.Request) {
				if q.Method == "PUT" && q.URL.Path == "/v1/trees" {
					q.Body = &frozen{ReadCloser: q.Body, n: &puts, most: c.jams, stands: stands, goOn: goOn}
				}
				target.ServeHTTP(rw, q)
			})
			w.serve.Store(&h)
			var quick atomic.Int32
			var all sync.WaitGroup
			for i := range n {
				dir := t.TempDir()
				if out, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput(); err != nil {
					t.Fatalf("%s", out)
				}
				if err := os.WriteFile(filepath.Join(dir, "a"), []byte(big(byte(40+i), 5<<20)), 0o644); err != nil {
					t.Fatal(err)
				}
				all.Go(func() {
					o := &RunOptions{As: "x", CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Wait: c.wait, Timeout: time.Minute, Cwd: dir, Boat: "never", NoRetry: true, Quiet: true, NoExec: true, Keep: true, Only: []string{"main"}}
					if err := Run(t.Context(), w.cfg, o); err != nil {
						t.Error(i, err)
					}
					if !late.Load() && quick.Add(1) == n-c.jams {
						release()
					}
				})
			}
			all.Wait()
			if got := quick.Load(); got < n-c.jams {
				t.Errorf("%d of %d were done before the sendings went on, and %d stood still", got, n, min(puts.Load(), c.jams))
			}
		})
	}
}

// frozen stands still at its first byte if it is one of the first, until the others may go on.
type frozen struct {
	io.ReadCloser
	n      *atomic.Int32
	most   int32
	stands func()
	goOn   chan struct{}
	begun  bool
}

func (f *frozen) Read(p []byte) (int, error) {
	if !f.begun {
		if f.begun = true; f.n.Add(1) <= f.most {
			f.stands()
			<-f.goOn
		}
	}
	return f.ReadCloser.Read(p)
}
