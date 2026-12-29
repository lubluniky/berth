package client

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// The HTTP request can reach the agent after the one-second decision.
// DELETE before POST does nothing on older agents.
func TestSoftOnLateBooking(t *testing.T) {
	var held atomic.Bool
	var posts, execs atomic.Int32
	finished := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			_ = json.NewEncoder(w).Encode(api.ServerStatus{Features: []string{api.LateCores}, Machine: api.Machine{Name: "slow", State: "online", Class: "primary", Free: room}})
		case r.Method == "POST" && r.URL.Path == "/v1/box":
			if posts.Add(1) == 1 {
				defer close(finished)
			}
			time.Sleep(1300 * time.Millisecond)
			held.Store(true)
			_ = json.NewEncoder(w).Encode(api.Box{ID: "slow-abcdef", State: "idle"})
		case r.Method == "DELETE" && strings.HasPrefix(r.URL.Path, "/v1/wait/"):
			held.Store(false)
		case strings.HasSuffix(r.URL.Path, "/exec"):
			execs.Add(1)
			w.WriteHeader(500)
		}
	}))
	defer slow.Close()
	first := newDepot(t, "first", onlyIn)
	first.ends = []api.Done{{Result: "ok"}}
	cfg := softFleet(first)
	cfg.Servers = append(cfg.Servers, Server{Name: "slow", Addr: strings.TrimPrefix(slow.URL, "http://")})
	o := late(4 * time.Second)
	o.Prefer = []string{"first"}
	if err := Run(t.Context(), cfg, o); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("no reply to the probe")
	}
	if !first.bookings[0].Prefer || first.bookings[len(first.bookings)-1].Prefer {
		t.Errorf("preference should end when joining the queue inside: %+v", first.bookings)
	}
	if posts.Load() != 1 || held.Load() || execs.Load() != 0 || len(first.execs) != 1 {
		t.Errorf("probes %d, held %v, executions %d/%d", posts.Load(), held.Load(), len(first.execs), execs.Load())
	}
}

func TestSoftOnRetryAfterSize(t *testing.T) {
	first, other := newDepot(t, "first", room), newDepot(t, "other", room)
	first.refuse = func(api.BoxRequest) *api.Fail { return api.Failf("never-fits", "too small") }
	other.ends, other.vanish = []api.Done{{Result: "ok"}}, 1
	o := late(time.Second)
	o.Prefer = []string{"first"}
	if err := Run(t.Context(), softFleet(first, other), o); err != nil || len(first.bookings) != 1 || len(other.bookings) != 2 || len(other.execs) != 1 {
		t.Errorf("%v; bookings %d/%d, commands %d", err, len(first.bookings), len(other.bookings), len(other.execs))
	}
}

func TestSoftOnOtherInside(t *testing.T) {
	first, other := newDepot(t, "first", none), newDepot(t, "other", onlyIn)
	first.ends, other.ends = []api.Done{{Result: "ok"}}, []api.Done{{Result: "ok"}}
	o := late(time.Second)
	o.Prefer = []string{"first"}
	if err := Run(t.Context(), softFleet(first, other), o); err != nil {
		t.Fatal(err)
	}
	if len(other.bookings) != 1 || len(other.execs) != 1 || len(first.execs) != 0 || len(first.bookings) == 0 {
		t.Fatal("expected only the second machine to run the command")
	}
	q := other.bookings[0]
	if q.CoresNow || q.WaitedMS < 60 || q.RequestID != first.bookings[0].RequestID || !first.said("DELETE /v1/wait/"+q.RequestID) {
		t.Errorf("second booking %+v", q)
	}
}

func TestSoftOnSizeNoticeAndGuests(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = f
	defer func() { os.Stderr = old; f.Close() }()
	for _, busy := range []bool{false, true} {
		first := newSite(t, "first", func(s *site) { s.refuse = api.Failf("never-fits", "too small") })
		other, spare := newSite(t, "other"), newSite(t, "spare")
		if busy {
			other.set(full)
		}
		o := small(0)
		o.Prefer = []string{"first"}
		g := got(t, start(t, sites(first, other, spare), o))
		if !busy && g != "other" || busy && !strings.Contains(g, "no room") || spare.count(&spare.knocks) != 0 {
			t.Errorf("busy=%v: %q, guest bookings %d", busy, g, spare.count(&spare.knocks))
		}
	}
	data, err := os.ReadFile(f.Name())
	if err != nil || strings.Count(string(data), "first cannot fit this task; using other instead") != 1 {
		t.Errorf("%v, stderr %q", err, data)
	}
}

// A second POST with the same request ID would get the old box back,
// just as the first probe's DELETE removes it. Hold each reply until
// the client has made another attempt on the preferred server.
func TestSoftOnWaitForWithdrawal(t *testing.T) {
	first, other := newDepot(t, "first", none), newDepot(t, "other", room)
	other.ends = []api.Done{{Result: "ok"}}
	poll := make(chan struct{})
	first.refuse = func(q api.BoxRequest) *api.Fail {
		select {
		case poll <- struct{}{}:
		default:
		}
		return isFull(q)
	}
	waitForPoll := func() {
		select {
		case <-poll:
		case <-time.After(3 * time.Second):
			t.Error("preferred queue stopped being polled")
		}
	}
	var posts atomic.Int32
	var withdrawn atomic.Bool
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST" && r.URL.Path == "/v1/box":
			if posts.Add(1) == 1 {
				waitForPoll()
			} else if !withdrawn.Load() {
				t.Error("booked again before withdrawal completed")
			}
		case r.Method == "DELETE" && strings.HasPrefix(r.URL.Path, "/v1/wait/"):
			waitForPoll()
			withdrawn.Store(true)
		}
		other.serve(w, r)
	}))
	defer slow.Close()
	cfg := softFleet(first, other)
	cfg.Servers[1].Addr = strings.TrimPrefix(slow.URL, "http://")
	o := late(6 * time.Second)
	o.Prefer = []string{"first"}
	if err := Run(t.Context(), cfg, o); err != nil {
		t.Fatal(err)
	}
	if len(other.bookings) != 2 || other.bookings[0].RequestID != other.bookings[1].RequestID ||
		!withdrawn.Load() || len(other.execs) != 1 {
		t.Fatalf("unexpected sequence: %v", other.calls)
	}
}
