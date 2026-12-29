package client

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A race for the last cores on the other server gets one try. If that
// fails, join the original inside queue in this very round.
func TestSoftOnQueue(t *testing.T) {
	for _, stale := range []bool{false, true} {
		first, other := newDepot(t, "first", onlyIn), newDepot(t, "other", room)
		first.ends, other.ends = []api.Done{{Result: "ok"}}, []api.Done{{Result: "ok"}}
		other.refuse = func(q api.BoxRequest) *api.Fail {
			if first.said("DELETE /v1/wait/") {
				t.Error("gave up the first place before the other accepted")
			}
			if stale {
				return isFull(q)
			}
			return nil
		}
		cfg := softFleet(first, other)
		o := late(2 * time.Second)
		o.Prefer, o.NoRetry = []string{"first"}, true
		if err := Run(t.Context(), cfg, o); err != nil {
			t.Fatal(err)
		}
		if len(other.bookings) != 1 || len(first.bookings) == 0 || len(first.execs)+len(other.execs) != 1 || (len(first.execs) == 1) != stale {
			t.Fatalf("stale=%v: bookings %d/%d, commands %d/%d", stale, len(first.bookings), len(other.bookings), len(first.execs), len(other.execs))
		}
		q := other.bookings[0]
		if !q.CoresNow || q.WaitedMS < 60 || q.RequestID == "" {
			t.Fatalf("alternative: %+v", q)
		}
		for i, b := range first.bookings {
			inside := stale && i == len(first.bookings)-1
			if b.RequestID != q.RequestID || b.CoresNow == inside || inside && b.WaitedMS < q.WaitedMS {
				t.Errorf("first: %+v, alternative: %+v", b, q)
			}
		}
		if first.said("DELETE /v1/wait/"+q.RequestID) == stale || other.said("DELETE /v1/wait/"+q.RequestID) != stale {
			t.Error("did not release exactly the losing queue")
		}
	}
}

// Exercise the production threshold without sleeping for 30 seconds.
func TestSoftOnThresholdAndNotice(t *testing.T) {
	first, other := newSite(t, "first", full), newSite(t, "other")
	o := small(time.Minute)
	o.Prefer = []string{"first"}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r := startCtx(ctx, sites(first, other), o)
	defer r.close()
	r.place = time.Now().Add(-29500 * time.Millisecond)
	f, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = f
	defer func() { os.Stderr = old; f.Close() }()
	g := gotCtx(ctx, r)
	data, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	if g != "other" || len(other.waited) != 1 || other.waited[0] < 30000 || other.waited[0] > 32000 || strings.Count(string(data), "for first; using other instead") != 1 {
		t.Errorf("got %s, waited %v, stderr %q", g, other.waited, data)
	}
}

func TestSoftOnChoices(t *testing.T) {
	for name, tc := range map[string]struct {
		prefer, only []string
		keep         bool
		want         string
	}{
		"one":         {[]string{"z"}, nil, false, "z"},
		"several":     {[]string{"busy", "z"}, nil, false, "z"},
		"short wait":  {[]string{"busy"}, nil, false, "no room"},
		"strict":      {nil, []string{"busy"}, false, "no room"},
		"strict box":  {nil, []string{"spare"}, true, "spare"},
		"soft box":    {[]string{"spare"}, nil, true, "--only spare"},
		"named guest": {[]string{"spare"}, nil, false, "spare"},
	} {
		t.Run(name, func(t *testing.T) {
			a := newSite(t, "a")
			o := small(0)
			o.Prefer, o.Only, o.Keep = tc.prefer, tc.only, tc.keep
			r := start(t, sites(a, newSite(t, "z"), newSite(t, "busy", full), newSite(t, "spare")), o)
			if g := got(t, r); !strings.Contains(g, tc.want) || a.count(&a.asked) != 0 {
				t.Errorf("got %q, wanted %q, other asked %d times", g, tc.want, a.count(&a.asked))
			}
		})
	}
}

func TestSoftOnOffline(t *testing.T) {
	a := newSite(t, "first", func(s *site) { s.dead = true })
	b := newSite(t, "other")
	o := small(time.Second)
	o.Prefer = []string{"first"}
	r := start(t, sites(a, b), o)
	r.brief, r.pauses.preferFor, r.pauses.retryBase = time.Millisecond, 50*time.Millisecond, 10*time.Millisecond
	if g := got(t, r); g != "other" || len(b.waited) != 1 || b.waited[0] < 50 {
		t.Fatalf("got %s, waited %v", g, b.waited)
	}
}

func TestSoftOnWiderSearch(t *testing.T) {
	for _, keep := range []bool{false, true} {
		a, b, guest := newSite(t, "first", full), newSite(t, "second", full), newSite(t, "spare")
		o := small(time.Second)
		o.Prefer, o.Keep = []string{"first", "second"}, keep
		r := start(t, sites(a, b, guest), o)
		r.pauses.preferFor, r.pauses.retryBase = 40*time.Millisecond, 10*time.Millisecond
		// When there is no other main server we keep both places. The first
		// one to get room can still take the task.
		b.set(func(s *site) {
			s.onKnock = func() {
				s.set(func(s *site) {
					if s.waited[len(s.waited)-1] >= 40 {
						roomy(s)
					}
				})
			}
		})
		if g := got(t, r); g != "second" || guest.count(&guest.knocks) != 0 || a.count(&a.knocks) == 0 {
			t.Errorf("keep=%v: %s, %d guest bookings", keep, g, guest.count(&guest.knocks))
		}
	}
}

func softFleet(first *depot, others ...*depot) *Config {
	cfg := depots(append([]*depot{first}, others...)...)
	cfg.pauses = pauses{preferFor: 60 * time.Millisecond, retryBase: 15 * time.Millisecond, rankGrace: time.Second, spareGrace: time.Second}
	return cfg
}

func TestSoftOnPinnedCores(t *testing.T) {
	for _, how := range []string{"run --own-cores", "run --keep --hold-cores", "up --hold-cores", "up --own-cores"} {
		t.Run(how, func(t *testing.T) {
			first, other := newDepot(t, "first", onlyIn), newDepot(t, "other", room)
			first.ends, other.ends = []api.Done{{Result: "ok"}}, []api.Done{{Result: "ok"}}
			o := late(140 * time.Millisecond)
			o.Prefer, o.NoRetry = []string{"first"}, true
			o.Own, o.Cores = strings.Contains(how, "own"), strings.Contains(how, "hold")
			o.NoExec = strings.HasPrefix(how, "up")
			o.Keep = o.NoExec || o.Cores
			if o.NoExec {
				first.refuse = isFull
			}
			err := Run(t.Context(), softFleet(first, other), o)
			if len(other.bookings) != 0 || len(first.bookings) == 0 || (err != nil) != o.NoExec {
				t.Errorf("%v; bookings %d/%d", err, len(first.bookings), len(other.bookings))
			}
		})
	}
}

func TestSoftOnNeverFits(t *testing.T) {
	never := func(s *site) { s.refuse = api.Failf("never-fits", "%s is too small", s.Name) }
	for _, wait := range []time.Duration{0, time.Second, 5 * time.Second} {
		for _, both := range []bool{false, true} {
			a, b := newSite(t, "first", never), newSite(t, "other")
			if both {
				b.set(never)
			}
			o := small(wait)
			o.Prefer = []string{"first"}
			r := start(t, sites(a, b), o)
			r.pauses.preferFor = 2 * time.Second
			at := time.Now()
			g := got(t, r)
			if time.Since(at) > time.Second || both && !strings.Contains(g, "no server can take") || !both && g != "other" {
				t.Errorf("wait %s, both=%v got %s after %s", wait, both, g, time.Since(at))
			}
		}
	}
}

func TestSoftOnNoWayOut(t *testing.T) {
	for _, how := range []string{"drained", "full", "no cores", "only"} {
		t.Run(how, func(t *testing.T) {
			first, other := newDepot(t, "first", onlyIn), newDepot(t, "other", room)
			switch how {
			case "drained":
				other.status.Machine.State = "draining"
			case "full":
				other.status.Machine.Free = none
			case "no cores":
				other.status.Machine.Free = onlyIn
			}
			first.ends, other.ends = []api.Done{{Result: "ok"}}, []api.Done{{Result: "ok"}}
			o := late(1200 * time.Millisecond)
			if how == "only" {
				o.Only = []string{"first"}
			} else {
				o.Prefer = []string{"first"}
			}
			cfg := softFleet(first, other)
			cfg.pauses.preferFor = time.Second
			err := Run(t.Context(), cfg, o)
			if err != nil || len(first.execs) != 1 || len(first.bookings) != 1 || first.bookings[0].CoresNow || len(other.bookings) > 0 {
				t.Errorf("expected an immediate inside booking; %v, bookings %d/%d", err, len(first.bookings), len(other.bookings))
			}
		})
	}
}

// The reply to a booking on the named server is lost just before the search widens.
func TestSoftOnLostReply(t *testing.T) {
	first, other := newSite(t, "first"), newSite(t, "other")
	first.lose = func(s *site) { s.dead = true }
	o := small(2 * time.Second)
	o.Prefer = []string{"first"}
	r := start(t, sites(first, other), o)
	r.pauses.preferFor, r.pauses.retryBase = 60*time.Millisecond, 20*time.Millisecond
	other.set(func(s *site) { s.onKnock = func() { first.set(func(s *site) { s.dead = false }) } })
	g := got(t, r)
	r.leaving.Wait()
	if g != "other" || first.count(&first.goodbye) != 1 || other.count(&other.goodbye) != 0 {
		t.Errorf("%s; goodbyes: first %d, other %d", g, first.count(&first.goodbye), other.count(&other.goodbye))
	}
}

// Ctrl-C at every moment around the change. Whoever has the request in its queue or a box
// for it must hear a goodbye, and no command may run twice.
func TestSoftOnCtrlC(t *testing.T) {
	for ms := 40; ms <= 100; ms += 3 {
		first, other := newDepot(t, "first", onlyIn), newDepot(t, "other", room)
		first.ends, other.ends = []api.Done{{Result: "ok"}}, []api.Done{{Result: "ok"}}
		other.refuse = func(q api.BoxRequest) *api.Fail { time.Sleep(10 * time.Millisecond); return nil }
		o := late(time.Second)
		o.Prefer, o.NoRetry = []string{"first"}, true
		ctx, stop := context.WithTimeout(t.Context(), time.Duration(ms)*time.Millisecond)
		err := Run(ctx, softFleet(first, other), o)
		stop()
		first.mu.Lock()
		other.mu.Lock()
		if len(first.bookings) > 0 && !strings.Contains(strings.Join(first.calls, "\n"), "DELETE /v1/wait/") {
			t.Errorf("%d ms: a waiter stays: %v", ms, err)
		}
		if len(other.bookings) > 0 && !strings.Contains(strings.Join(other.calls, "\n"), "DELETE /v1/box/") {
			t.Errorf("%d ms: a box stays: %v %v", ms, err, other.calls)
		}
		if len(first.execs)+len(other.execs) > 1 {
			t.Errorf("%d ms: ran twice", ms)
		}
		other.mu.Unlock()
		first.mu.Unlock()
	}
}

// A modern agent may report zero available cores for a never-fitting
// request. Even with --wait 0, ask it for the definitive refusal.
func TestSoftOnSizeWithoutFreeCores(t *testing.T) {
	first := newDepot(t, "first", none)
	first.refuse = func(api.BoxRequest) *api.Fail { return api.Failf("never-fits", "too small") }
	o := late(0)
	o.Prefer = []string{"first"}
	r := start(t, depots(first, newDepot(t, "other", room)), o)
	if g := got(t, r); g != "other" {
		t.Fatal(g)
	}
}
