package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// engine is a container engine without containers. Each command goes on until its box ends,
// or, if it has run before, for a moment.
type engine struct {
	mu    sync.Mutex
	gone  map[string]chan struct{}
	runs  []string
	boxes []string // all that were ever made
}

func (e *engine) Create(_ context.Context, s agent.BoxSpec) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gone[s.ID] = make(chan struct{})
	e.boxes = append(e.boxes, s.ID)
	return nil
}

func (e *engine) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	cmd := x.Args[len(x.Args)-1]
	e.mu.Lock()
	again := slices.Contains(e.runs, cmd) || !strings.HasPrefix(cmd, "long")
	e.runs = append(e.runs, cmd)
	gone := e.gone[id]
	e.mu.Unlock()
	if x.Begun != nil {
		x.Begun()
	}
	if again {
		return 0, nil
	}
	select {
	case <-gone:
		return 137, nil
	case <-ctx.Done():
		return -1, ctx.Err()
	}
}

func (e *engine) Destroy(id string, stopped func()) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if c := e.gone[id]; c != nil {
		close(c)
		delete(e.gone, id)
	}
	if stopped != nil {
		go stopped()
	}
	return nil
}

func (e *engine) KillAll(string) error          { return nil }
func (e *engine) KillNow(string) error          { return nil }
func (e *engine) KillEverything() error         { return nil }
func (e *engine) Weigh() map[string]int         { return nil }
func (e *engine) KillPack(string, string) error { return nil }
func (e *engine) Alive(string) bool             { return true }
func (e *engine) Usage(string) agent.Usage      { return agent.Usage{} }
func (e *engine) SetWeight(string, int) error   { return nil }
func (e *engine) SetCores(string, []int) error  { return nil }
func (e *engine) Cgroup(string) string          { return "" }
func (e *engine) List() ([]string, error)       { return nil, nil }

func (e *engine) began() []string { e.mu.Lock(); defer e.mu.Unlock(); return slices.Clone(e.runs) }

func (e *engine) made() []string { e.mu.Lock(); defer e.mu.Unlock(); return slices.Clone(e.boxes) }

type quiet struct{}

func (quiet) Stats() api.Machine     { return api.Machine{} }
func (quiet) Strain() (string, bool) { return "", false }
func (quiet) Memory() (int, int)     { return 1 << 20, 0 }
func (quiet) Isolated() error        { return nil }
func (quiet) Cores() map[int]float64 { return nil }
func (quiet) Busy()                  {}

// The real agent is started again, as in an update, while real clients wait for cores, one
// inside and one outside. They come back with the time that they have waited, which is their
// place in the line, and wait no longer than they were told to. The one that was at work
// begins anew.
func TestPlaceOutlivesTheAgent(t *testing.T) {
	t.Parallel()
	rt := &engine{gone: map[string]chan struct{}{}}
	open := func(setup ...func(*agent.Agent)) *agent.Agent {
		a, err := agent.New(&agent.Config{Name: "main", Class: "primary", CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, t.TempDir(), t.TempDir(), []int{1, 2})
		if err != nil {
			t.Fatal(err)
		}
		for _, fn := range setup {
			fn(a)
		}
		go func() {
			for tick := time.NewTicker(200 * time.Millisecond); ; {
				select {
				case <-tick.C:
					a.Tick()
				case <-t.Context().Done():
					return
				}
			}
		}()
		return a
	}
	var now atomic.Pointer[agent.Agent]
	var againPtr atomic.Pointer[agent.Agent]
	now.Store(open())
	var mu sync.Mutex
	asked, sent := map[string][]api.BoxRequest{}, map[string][]api.ExecRequest{}
	seenAfter := map[string]bool{}
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var boxCmd string
		if r.Method == "POST" && (r.URL.Path == "/v1/box" || strings.HasSuffix(r.URL.Path, "/exec")) {
			b, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(b))
			var q api.BoxRequest
			var x api.ExecRequest
			_, _ = json.Unmarshal(b, &q), json.Unmarshal(b, &x)
			mu.Lock()
			if r.URL.Path == "/v1/box" {
				boxCmd = q.Command
				asked[q.Command] = append(asked[q.Command], q)
			} else {
				sent[x.Command] = append(sent[x.Command], x)
			}
			mu.Unlock()
		}
		cur := now.Load()
		cur.Handler(true, nil).ServeHTTP(w, r)
		if boxCmd != "" && cur == againPtr.Load() {
			mu.Lock()
			seenAfter[boxCmd] = true
			mu.Unlock()
		}
	}))
	t.Cleanup(h.Close)
	cfg := &Config{Client: "me", pauses: shortPauses(), Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
	until := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("never:", what)
			}
		}
	}
	var all sync.WaitGroup
	run := func(cmd string) {
		all.Go(func() {
			o := &RunOptions{Command: cmd, As: "x", CPU: 2, MemMB: 512, DiskGB: 1, Image: "base", Wait: time.Minute, Timeout: time.Minute, NoTree: true, Boat: "never"}
			if err := Run(t.Context(), cfg, o); err != nil {
				t.Error(cmd, err)
			}
		})
	}
	waits := func(n int) func() bool { return func() bool { return len(now.Load().Status().Queue) == n } }
	run("long work")
	until("the first one works", func() bool { return len(rt.began()) == 1 })
	run("elder")
	until("elder waits", waits(1))
	since := time.Now()
	// More than a retry apart, and two whole seconds so failing to deduct the
	// elder's wait from the next WaitS is visible even with second precision.
	time.Sleep(2100 * time.Millisecond)
	run("younger")
	until("younger waits", waits(2))

	restart := time.Now()
	now.Load().Shutdown("the agent on the server was stopped")
	var shift atomic.Int64
	again := open(func(a *agent.Agent) {
		a.Now = func() time.Time { return time.Now().Add(time.Duration(shift.Load())) }
		a.Hear(10 * time.Second)
	})
	againPtr.Store(again)
	now.Store(again)
	until("all three knocked after restart", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seenAfter) == 3
	})
	waited := restart.Sub(since)
	if got := rt.began(); len(got) != 1 {
		t.Errorf("agent let tasks in while hearing: %v", got)
	}
	// The new agent must restore each waiter's start time from WaitedMS, not stamp restart.
	if q := again.Status().Queue; len(q) != 3 {
		t.Errorf("queue while hearing: %+v", q)
	} else {
		if q[0].Command != "elder" || q[1].Command != "younger" || q[2].Command != "long work" {
			t.Errorf("queue order after restart: %q, %q, %q", q[0].Command, q[1].Command, q[2].Command)
		}
		if maxSince := restart.UnixMilli() - waited.Milliseconds() + 500; q[0].SinceMS > maxSince {
			t.Errorf("elder SinceMS=%d, want <= %d (restart=%d, waited=%s)", q[0].SinceMS, maxSince, restart.UnixMilli(), waited)
		}
		if q[1].SinceMS-q[0].SinceMS < 1500 {
			t.Errorf("elder (%d) not ahead of younger (%d) by at least 1.5s", q[0].SinceMS, q[1].SinceMS)
		}
	}
	shift.Store(int64(11 * time.Second))
	again.Tick()
	all.Wait()

	if got := rt.began(); len(got) != 4 || got[0] != "long work" {
		t.Error("they ran as", got)
	}
	mu.Lock()
	defer mu.Unlock()
	// WaitedMS is stamped before sending the request. The time it takes
	// the server to read it is not part of that interval. The elder was
	// already queued at since and still waiting at the shutdown.
	q, x := asked["elder"], sent["elder"]
	if len(q) < 2 {
		t.Fatal("the elder did not ask again")
	}
	if n := q[len(q)-1].WaitedMS; n < waited.Milliseconds() {
		t.Errorf("it has waited for %s, and says %d ms", waited, n)
	}
	if len(x) != 2 || x[0].WaitS < 58 || x[1].WaitS > 61-int(waited/time.Second) {
		t.Errorf("it has waited for %s, and would again: %+v", waited, x)
	}
	if n := asked["younger"][len(asked["younger"])-1].WaitedMS; n >= q[len(q)-1].WaitedMS {
		t.Errorf("the younger one says that it has waited for longer: %d ms", n)
	}
	q = asked["long work"]
	if n := time.Duration(q[len(q)-1].WaitedMS) * time.Millisecond; n > time.Since(restart) {
		t.Error("its work counts as waiting:", n)
	}
}
