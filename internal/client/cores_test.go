package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// depot is a server that takes files before it has cores. Each command of a task ends the
// way that is next in ends.
type depot struct {
	Server
	mu       sync.Mutex
	status   api.ServerStatus
	refuse   func(q api.BoxRequest) *api.Fail
	ends     []api.Done
	bookings []api.BoxRequest
	execs    []api.ExecRequest
	calls    []string
	hang     chan struct{} // commands do not end before this closes
	vanish   int           // so many boxes are gone before they are ready
	renewed  chan struct{} // closed when a command is renewed
}

func newDepot(t *testing.T, name string, free *api.Free, change ...func(*depot)) *depot {
	d := &depot{status: api.ServerStatus{Features: []string{api.LateCores, api.OneAgent}, Machine: api.Machine{Name: name, Class: "primary", State: "online",
		CPUTotal: 8, CPULimit: 8, MemLimitMB: 8192, DiskLimitGB: 100, Free: free}}}
	d.Name = name
	d.refuse = func(q api.BoxRequest) *api.Fail {
		if q.CPU <= d.status.Machine.Free.CPU || !q.CoresNow && q.CPU <= d.status.Machine.Free.LateCPU {
			return nil
		}
		return api.Failf("full", "%s is full", name)
	}
	if strings.HasPrefix(name, "spare") {
		d.status.Machine.Class, d.status.Features = "guest", []string{api.OneAgent}
	}
	for _, f := range change {
		f(d)
	}
	h := httptest.NewServer(http.HandlerFunc(d.serve))
	t.Cleanup(h.Close)
	d.Addr = strings.TrimPrefix(h.URL, "http://")
	return d
}

func (d *depot) serve(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	say := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	path := r.URL.RequestURI()
	if path != "/v1/status?cache=" {
		d.calls = append(d.calls, r.Method+" "+path)
	}
	if d.renewed != nil && strings.Contains(path, "/renew?exec=") {
		close(d.renewed)
		d.renewed = nil
	}
	switch {
	case strings.HasPrefix(path, "/v1/status"):
		say(d.status)
	case r.Method == "POST" && path == "/v1/box":
		var q api.BoxRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		d.bookings = append(d.bookings, q)
		if f := d.refuse(q); f != nil {
			w.WriteHeader(409)
			say(f)
			return
		}
		b := api.Box{ID: d.Name + "-abcdef", CPU: q.CPU, State: "idle"}
		if d.vanish > 0 {
			b.State = "creating"
		}
		say(b)
	case strings.HasSuffix(path, "?wait=20") && d.vanish > 0:
		d.vanish--
		w.WriteHeader(404)
		say(api.Failf("not-found", "%s-abcdef is gone", d.Name))
	case r.Method == "POST" && strings.HasSuffix(path, "/exec"):
		var q api.ExecRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		d.execs = append(d.execs, q)
		say(api.ExecReply{ID: d.Name + "-abcdef"})
	case strings.HasPrefix(path, "/v1/log/"):
		if d.hang != nil {
			_ = http.NewResponseController(w).Flush()
			d.mu.Unlock()
			select {
			case <-d.hang:
			case <-r.Context().Done():
			}
			d.mu.Lock()
		}
		e := d.ends[min(len(d.execs), len(d.ends))-1]
		e.ID = d.Name + "-abcdef"
		j, _ := json.Marshal(e)
		_, _ = api.WriteFrame(w, api.FrameExit, j)
	default:
		say(api.Box{ID: d.Name + "-abcdef", State: "idle"})
	}
}

func (d *depot) said(what string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.calls {
		if strings.HasPrefix(c, what) {
			return true
		}
	}
	return false
}

func depots(l ...*depot) *Config {
	c := &Config{Client: "me"}
	for _, d := range l {
		c.Servers = append(c.Servers, d.Server)
	}
	return c
}

var (
	room   = &api.Free{CPU: 4, MemMB: 8192, DiskGB: 100, LateCPU: 8, LateMemMB: 4096}
	onlyIn = &api.Free{MemMB: 8192, DiskGB: 100, LateCPU: 8, LateMemMB: 4096}
	none   = &api.Free{MemMB: 8192, DiskGB: 100}
)

// A task goes where it gets cores at once, to a main server first. If there are none it
// takes its files to a main server and waits there, and last of all it waits outside.
func TestWhereATaskLooksForCores(t *testing.T) {
	stale := func(d *depot) { // others were quicker
		d.refuse = func(q api.BoxRequest) *api.Fail {
			if q.CoresNow {
				return api.Failf("full", "gone")
			}
			return nil
		}
	}
	for name, c := range map[string]struct {
		main, spare *api.Free
		change      func(*depot)
		want        string
		now         []bool // the bookings on the main one
		wait        time.Duration
	}{
		"cores on the main one": {main: room, spare: room, want: "main", now: []bool{true}},
		"only on the spare one": {main: onlyIn, spare: room, want: "spare", wait: time.Minute},
		"nowhere":               {main: onlyIn, spare: none, want: "main", now: []bool{false}, wait: time.Minute},
		"not any more":          {main: room, spare: room, change: stale, want: "spare", now: []bool{true}, wait: time.Minute},
		"nor on the spare one":  {main: room, spare: none, change: stale, want: "main", now: []bool{true, false}, wait: time.Minute},
		"no room inside either": {main: none, spare: none, want: "no room after 0s"},
		// Who cannot wait has no use for a place to wait, and need not send any files.
		"cannot wait": {main: onlyIn, spare: none, want: "no room after 0s"},
		"nor try it":  {main: room, spare: none, change: stale, want: "no room after 0s", now: []bool{true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if c.change == nil {
				c.change = func(*depot) {}
			}
			m, s := newDepot(t, "main", c.main, c.change), newDepot(t, "spare", c.spare)
			if g := got(t, start(t, depots(m, s), small(c.wait))); !strings.HasPrefix(g, c.want) {
				t.Errorf("%s instead of %s", g, c.want)
			}
			var now []bool
			for _, q := range m.bookings {
				if now = append(now, q.CoresNow); !q.LateCores {
					t.Error("it does not say that it can wait for cores")
				}
			}
			if fmt.Sprint(now) != fmt.Sprint(c.now) {
				t.Errorf("bookings with cores_now: %v instead of %v", now, c.now)
			}
		})
	}
}

// In the queue outside a server is asked once in a round, whether it is full to the last
// core or of an age that knows nothing of late cores.
func TestOneKnockInARound(t *testing.T) {
	for name, change := range map[string]func(*depot){
		"full":             func(d *depot) {},
		"an older agent":   func(d *depot) { d.status.Features = nil },
		"a very old agent": func(d *depot) { d.status.Features = nil; d.status.Machine.Free = nil; d.refuse = isFull },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := newDepot(t, "main", none, change)
			wait := 2 * shortPauses().retryBase
			r := start(t, depots(m), small(wait))
			if g := got(t, r); !strings.HasPrefix(g, "no room") {
				t.Error(g)
			}
			r.leaving.Wait()
			if n := len(m.bookings); n < 2 || n > 3 {
				t.Errorf("%d bookings in %s", n, wait)
			}
			if !m.said("DELETE /v1/wait/") {
				t.Error("it left without a word")
			}
		})
	}
}

// Why a server is out of the question is said once.
func TestRefusalNamesAServerOnce(t *testing.T) {
	t.Parallel()
	m := newDepot(t, "main", room, func(d *depot) {
		d.status.Machine.State, d.status.Machine.OnlyFor = "draining", &api.OnlyFor{Agent: "somebody"}
	})
	if g := got(t, start(t, depots(m), small(0))); strings.Count(g, "main is kept free for somebody") != 1 || len(m.bookings) > 0 {
		t.Error(g, m.bookings)
	}
}

func isFull(api.BoxRequest) *api.Fail { return api.Failf("full", "no") }

func late(wait time.Duration) *RunOptions {
	o := small(wait)
	o.Command, o.CPU, o.Boat, o.Timeout = "make", 4, "never", time.Minute
	return o
}

// A command that got no cores in time was never run, so it may run somewhere else.
func TestNoCoresInTime(t *testing.T) {
	no := api.Done{Result: "stopped", ExitCode: api.ExitNoRoom, Reason: "it did not start"}
	code := func(err error) int {
		var x *ExitError
		if errors.As(err, &x) {
			return x.Code
		}
		return 0
	}
	t.Run("there are some elsewhere", func(t *testing.T) {
		t.Parallel()
		m := newDepot(t, "main", onlyIn, func(d *depot) {
			d.ends, d.renewed = []api.Done{no}, make(chan struct{})
			d.hang = d.renewed
		})
		s := newDepot(t, "spare", none, func(d *depot) { d.ends = []api.Done{{Result: "failed", ExitCode: 7}} })
		s.refuse = func(q api.BoxRequest) *api.Fail { // from the second time on
			if len(s.bookings) > 1 {
				return nil
			}
			return api.Failf("full", "no")
		}
		if c := code(Run(t.Context(), depots(m, s), late(90*time.Second))); c != 7 {
			t.Error("exit code", c)
		}
		if q := m.execs[0]; !q.Queue || q.WaitS < 80 || q.WaitS > 90 {
			t.Errorf("%+v", q)
		}
		if !m.said("DELETE /v1/box/main-abcdef") || !m.said("POST /v1/box/main-abcdef/renew?exec=main-abcdef") {
			t.Error(m.calls)
		}
	})
	t.Run("nor elsewhere", func(t *testing.T) {
		t.Parallel()
		m := newDepot(t, "main", onlyIn, func(d *depot) { d.ends = []api.Done{no} })
		if c := code(Run(t.Context(), depots(m), late(time.Minute))); c != ExitNoRoom || len(m.bookings) != 1 {
			t.Error("exit code", c, "bookings", len(m.bookings))
		}
	})
	t.Run("its own 75 is its own", func(t *testing.T) {
		t.Parallel()
		m := newDepot(t, "main", room, func(d *depot) { d.ends = []api.Done{{Result: "failed", ExitCode: 75}} })
		if c := code(Run(t.Context(), depots(m), late(time.Minute))); c != 75 || len(m.execs) != 1 {
			t.Error("exit code", c, "commands", len(m.execs))
		}
	})
}

// The agent was started again just then. Its server is as good as before.
func TestBoxGoneBeforeItIsReady(t *testing.T) {
	t.Parallel()
	m := newDepot(t, "main", room, func(d *depot) { d.vanish, d.ends = 2, []api.Done{{Result: "ok"}} })
	if err := Run(t.Context(), depots(m), late(time.Minute)); err != nil || len(m.bookings) != 3 {
		t.Error(err, "bookings:", len(m.bookings))
	}
}

// A server that is kept for a measurement takes the tasks of that name as if it were in
// work, and is out of work for all others.
func TestAServerForOneName(t *testing.T) {
	for who, want := range map[string]string{"bench": "main", "bench-7": "main", "benchmark": "spare", "docs-check": "spare"} {
		t.Run(who, func(t *testing.T) {
			t.Parallel()
			m := newDepot(t, "main", room, func(d *depot) {
				d.status.Machine.State, d.status.Machine.OnlyFor = "draining", &api.OnlyFor{Agent: "bench"}
			})
			s := newDepot(t, "spare", room)
			o := late(0)
			o.As = who
			if g := got(t, start(t, depots(m, s), o)); g != want || want == "spare" && len(m.bookings) > 0 {
				t.Errorf("%s, %d bookings on the main one", g, len(m.bookings))
			}
		})
	}
	old := newDepot(t, "main", room, func(d *depot) { d.status.Features = nil })
	if err := Drain(t.Context(), depots(old), "main", true, "bench"); err == nil || old.said("POST") {
		t.Error("an old agent would be out of work for everybody:", err)
	}
	now := newDepot(t, "main", room)
	if err := Drain(t.Context(), depots(now), "main", true, "bench"); err != nil || !now.said("POST /v1/drain?on=1&except=bench") {
		t.Error(err, now.calls)
	}
}

// A command whose start was never answered may well be running, and needs its input.
func TestInputStaysWhileItsCommandMayRun(t *testing.T) {
	for what, taken := range map[string]bool{"refused": false, "the answer is lost": true} {
		ctx, cancel := context.WithCancel(t.Context())
		var removed atomic.Bool
		c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
			var q api.ExecRequest
			switch {
			case strings.HasSuffix(r.URL.Path, "/exec") && json.NewDecoder(r.Body).Decode(&q) == nil && q.Prep:
				removed.Store(true)
				w.WriteHeader(500)
			case strings.HasSuffix(r.URL.Path, "/exec") && taken:
				time.AfterFunc(50*time.Millisecond, cancel) // the user has had enough
				panic(http.ErrAbortHandler)
			case strings.HasSuffix(r.URL.Path, "/exec"):
				w.WriteHeader(409)
				_ = json.NewEncoder(w).Encode(api.Failf("busy", "no"))
			default:
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = io.WriteString(w, "{}")
			}
		})
		in, err := newStdin([]byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		if err := ExecKept(ctx, c, "s-abcdef", api.ExecRequest{Command: "cat"}, in); err == nil || removed.Load() == taken {
			t.Errorf("%s: %v, removed: %v", what, err, removed.Load())
		}
		cancel()
	}
}
