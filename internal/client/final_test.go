package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// finalIdentifier cannot say who asks.
type finalIdentifier struct{}

func (finalIdentifier) Identify(context.Context, string) (string, error) {
	return "", errors.New("tailscaled does not answer")
}

// shellFinal runs its commands in a real shell.
type shellFinal struct{ *engine }

func (s shellFinal) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	_, _ = s.engine.Exec(ctx, id, x)
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", x.Args[1])
	cmd.Stdout = x.Stdout
	cmd.Stderr = x.Stderr
	_ = cmd.Run()
	return cmd.ProcessState.ExitCode(), nil
}

// The command has ended, and the server refuses to show its output: once, or for good. Neither
// says that it was cut off.
func TestFinalRead(t *testing.T) {
	for _, c := range []struct {
		name, class string
		no, always  bool
		want        int
	}{
		{"guest", "guest", false, false, 139}, {"guestNoRetry", "guest", true, false, 139}, {"primary", "primary", false, false, 139},
		{"guest for good", "guest", false, true, 125}, {"primary for good", "primary", false, true, 125},
	} {
		t.Run(c.name, func(t *testing.T) {
			impatient(t)
			rt := shellFinal{&engine{gone: map[string]chan struct{}{}}}
			a, e := agent.New(&agent.Config{Name: "main", Class: c.class, CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, t.TempDir(), t.TempDir(), []int{1, 2})
			if e != nil {
				t.Fatal(e)
			}
			if e = a.KeepResults(t.TempDir()); e != nil {
				t.Fatal(e)
			}
			defer a.Shutdown("end")
			var denied atomic.Bool
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			var server Server
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(api.ClientHeader) == "me" && strings.HasPrefix(r.URL.Path, "/v1/log/") && denied.CompareAndSwap(false, true) {
					id := strings.TrimPrefix(r.URL.Path, "/v1/log/")
					inspector := Dial(server, "inspector")
					d, err := followOnce(ctx, inspector, &logPos{id: id, exact: true}, io.Discard, io.Discard, true)
					inspector.Close()
					if err != nil || d.ExitCode != 139 {
						t.Errorf("inspector %v %v", d, err)
					} else {
						t.Logf("before GET denied: %s %s/%d", d.ID, d.Result, d.ExitCode)
					}
					a.Handler(false, finalIdentifier{}).ServeHTTP(w, r)
					return
				}
				if c.always && denied.Load() && r.Header.Get(api.ClientHeader) == "me" && r.Method != "DELETE" {
					a.Handler(false, finalIdentifier{}).ServeHTTP(w, r)
					return
				}
				a.Handler(true, nil).ServeHTTP(w, r)
			}))
			defer h.Close()
			server = Server{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}
			cfg := &Config{Client: "me", Servers: []Server{server}}
			dir := t.TempDir()
			rf := &ResultFile{Path: dir + "/result.json"}
			ctx, e = rf.Open(ctx)
			if e != nil {
				t.Fatal(e)
			}
			o := small(5 * time.Second)
			o.Timeout = time.Minute
			o.As = "x"
			o.Boat = "never"
			o.NoRetry = c.no
			o.Command = fmt.Sprintf("cd '%s' && { echo run >>count; if test -f marker; then exit 0; fi; touch marker; exit 139; }", dir)
			err := rf.Close(Run(ctx, cfg, o))
			b, _ := os.ReadFile(rf.Path)
			var got outcome
			if json.Unmarshal(b, &got) != nil {
				t.Fatal("missing result", string(b))
			}
			count, _ := os.ReadFile(dir + "/count")
			t.Logf("denied=%v count=%q err=%v final=%s/%d reason=%q", denied.Load(), count, err, got.Result, got.ExitCode, got.Reason)
			if !denied.Load() || string(count) != "run\n" || got.ExitCode != c.want {
				t.Error("wrong outcome")
			}
		})
	}
}

const finalLimit = 2 * time.Second

type finalPressure struct {
	quiet
	low atomic.Bool
}

func (h *finalPressure) Memory() (int, int) {
	if h.low.Load() {
		return 650, 1000
	}
	return 50000, 1000
}

type finalGuest struct {
	shellFinal
	dir    string
	id     atomic.Value
	after  func()
	timing bool
	t      *testing.T
}

func (g *finalGuest) Cgroup(id string) string { return g.dir + "/" + id }
func (g *finalGuest) Weigh() map[string]int {
	if id, ok := g.id.Load().(string); ok {
		return map[string]int{id: 900}
	}
	return nil
}
func (g *finalGuest) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	if len(g.began()) > 0 {
		return g.shellFinal.Exec(ctx, id, x)
	}
	start := time.Now()
	g.id.Store(id)
	cg := g.Cgroup(id)
	if err := os.MkdirAll(cg, 0700); err != nil {
		return -1, err
	}
	if err := os.WriteFile(cg+"/cgroup.procs", []byte("1\n2\n"), 0600); err != nil {
		return -1, err
	}
	code, err := g.shellFinal.Exec(ctx, id, x)
	if err != nil {
		return code, err
	}
	if err := os.WriteFile(cg+"/cgroup.procs", []byte("1\n"), 0600); err != nil {
		return -1, err
	}
	g.t.Logf("first shell exited %d after %v; only init left", code, time.Since(start))
	if g.after != nil {
		g.after()
	}
	wait := 160 * time.Millisecond
	if g.timing { // the word comes just after the time limit, and the command had all of it
		wait = time.Until(start.Add(finalLimit + 70*time.Millisecond))
	}
	select {
	case <-time.After(wait):
		return code, nil
	case <-ctx.Done():
		g.t.Logf("waiter cancelled after %v", time.Since(start))
		return -1, ctx.Err()
	}
}

// The command has ended and podman has not said so when the server needs its memory, or the
// time limit is reached. 143 looks like our own end, so that one may run again.
func TestFinalPressure(t *testing.T) {
	for _, c := range []struct {
		name       string
		code       int
		no, timing bool
		runs, want int
	}{
		{"exit143", 143, false, false, 2, 0}, {"noRetry143", 143, true, false, 1, 125}, {"exit139", 139, false, false, 1, 139}, {"primaryTimeout0", 0, false, true, 1, 0}, {"primaryTimeout139", 139, false, true, 1, 139},
	} {
		t.Run(c.name, func(t *testing.T) {
			impatient(t)
			g := &finalGuest{shellFinal: shellFinal{&engine{gone: map[string]chan struct{}{}}}, dir: t.TempDir(), timing: c.timing, t: t}
			host := &finalPressure{}
			cfg := &Config{Client: "me"}
			add := func(name, class string) *agent.Agent {
				a, e := agent.New(&agent.Config{Name: name, Class: class, CPU: 2, MemMB: 16384, DiskGB: 100}, g, host, t.TempDir(), t.TempDir(), []int{1, 2})
				if e != nil {
					t.Fatal(e)
				}
				if e = a.KeepResults(t.TempDir()); e != nil {
					t.Fatal(e)
				}
				h := httptest.NewServer(a.Handler(true, nil))
				t.Cleanup(func() { h.Close(); a.Shutdown("end") })
				cfg.Servers = append(cfg.Servers, Server{Name: name, Addr: strings.TrimPrefix(h.URL, "http://")})
				return a
			}
			if c.timing {
				add("main", "primary")
			} else {
				one := add("one", "guest")
				two := add("two", "guest")
				two.SetDrain(true)
				g.after = func() { host.low.Store(true); one.Guard(); host.low.Store(false); two.SetDrain(false) }
			}
			dir := t.TempDir()
			rf := &ResultFile{Path: dir + "/result.json"}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			ctx, e := rf.Open(ctx)
			if e != nil {
				t.Fatal(e)
			}
			o := small(5 * time.Second)
			o.Timeout = time.Minute
			if c.timing {
				o.Timeout = finalLimit
			}
			o.As = "x"
			o.Boat = "never"
			o.NoRetry = c.no
			o.Command = fmt.Sprintf("cd '%s' && { echo run >>count; if test -f marker; then exit 0; fi; touch marker; exit %d; }", dir, c.code)
			err := rf.Close(Run(ctx, cfg, o))
			b, _ := os.ReadFile(rf.Path)
			var got outcome
			if json.Unmarshal(b, &got) != nil {
				t.Fatal("missing result", string(b))
			}
			count, _ := os.ReadFile(dir + "/count")
			t.Logf("case=%s count=%q err=%v final=%s/%d reason=%q", c.name, count, err, got.Result, got.ExitCode, got.Reason)
			if string(count) != strings.Repeat("run\n", c.runs) || got.ExitCode != c.want {
				t.Error("wrong outcome")
			}
		})
	}
}

// Crash after shell exit and before a disconnected client's lease expires.
// Copy the agent's persistent directories as-is before any graceful Shutdown.
func TestFinalFetch(t *testing.T) {
	for _, c := range []struct {
		class   string
		collect bool
	}{{"primary", true}, {"primary", false}, {"guest", true}} {
		class, collect := c.class, c.collect
		t.Run(fmt.Sprint(class, collect), func(t *testing.T) {
			impatient(t)
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			dir := t.TempDir()
			open := func(data, results string) (*agent.Agent, *Conn) {
				rt := shellFinal{&engine{gone: map[string]chan struct{}{}}}
				a, e := agent.New(&agent.Config{Name: "main", Class: class, CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, data, t.TempDir(), []int{1, 2})
				if e != nil {
					t.Fatal(e)
				}
				if e = a.KeepResults(results); e != nil {
					t.Fatal(e)
				}
				h := httptest.NewServer(a.Handler(true, nil))
				c := Dial(Server{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}, "inspector")
				t.Cleanup(func() { c.Close(); h.Close(); a.Shutdown("end") })
				return a, c
			}
			data, results := t.TempDir(), t.TempDir()
			a, c := open(data, results)
			b, f := a.Reserve("me", api.BoxRequest{RequestID: "r", Agent: "x", CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Foreign: new(bool)})
			if f != nil {
				t.Fatal(f)
			}
			if _, f := a.Wait(ctx, b.ID, time.Second); f != nil {
				t.Fatal(f)
			}
			q := api.ExecRequest{Command: "cd '" + dir + "' && echo built > artifact", Survive: true, RequestID: "x", Holder: "original", TimeoutS: 60}
			if collect {
				q.Collect = []string{"artifact"}
			}
			id, f := a.Start(b.ID, q)
			if f != nil {
				t.Fatal(f)
			}
			d, e := followOnce(ctx, c, &logPos{id: id, exact: true}, io.Discard, io.Discard, true)
			if e != nil || d.ExitCode != 0 {
				t.Fatal(d, e)
			}
			if _, e = os.Stat(dir + "/artifact"); e != nil {
				t.Fatal(e)
			}
			data2, results2 := t.TempDir(), t.TempDir()
			if e = os.CopyFS(data2, os.DirFS(data)); e != nil {
				t.Fatal(e)
			}
			if e = os.CopyFS(results2, os.DirFS(results)); e != nil {
				t.Fatal(e)
			}
			_, next := open(data2, results2)
			rf := &ResultFile{Path: dir + "/result.json"}
			ctx, e = rf.Open(ctx)
			if e != nil {
				t.Fatal(e)
			}
			err := rf.Close(Fetch(ctx, next, id, dir+"/out", DefaultPull))
			status, _ := codeOf(err)
			text, _ := os.ReadFile(rf.Path)
			var got outcome
			if json.Unmarshal(text, &got) != nil {
				t.Fatal("no result")
			}
			_, missing := os.Stat(dir + "/out/artifact")
			t.Logf("collect=%v before=%s/%d fetch=%d json=%s/%d reason=%q absent=%v", collect, d.Result, d.ExitCode, status, got.Result, got.ExitCode, got.Reason, os.IsNotExist(missing))
			if collect && (!os.IsNotExist(missing) || status != 125 || got.Result == "ok" || got.Fetchable) || !collect && status != 0 {
				t.Error("wrong fetch outcome")
			}
		})
	}
}

// A kept box goes while somebody fetches its last command: the files go with it.
func TestFinalFetchKept(t *testing.T) {
	for _, gone := range []bool{false, true} {
		h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasPrefix(r.URL.Path, "/v1/fetch/"):
				_ = json.NewEncoder(w).Encode(api.Fetched{ID: "main-abcdef", Live: true, Keep: true, Collect: []string{"out"}})
			case strings.HasPrefix(r.URL.Path, "/v1/log/"):
				j, _ := json.Marshal(api.Done{ID: "main-abcdef", Result: "ok", Wanted: true})
				_, _ = api.WriteFrame(w, api.FrameExit, j)
			case r.Method == "GET" && gone:
				w.WriteHeader(404)
				_ = json.NewEncoder(w).Encode(api.Failf("not-found", "gone"))
			default:
				_, _ = w.Write([]byte("{}"))
			}
		}))
		defer h.Close()
		c := Dial(Server{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}, "me")
		defer c.Close()
		code, _ := codeOf(Fetch(t.Context(), c, "main-abcdef", t.TempDir(), DefaultPull))
		if want := map[bool]int{true: 125}[gone]; code != want {
			t.Errorf("gone=%v: exit %d instead of %d", gone, code, want)
		}
	}
}

// A command was handed over to somebody else. Its former client goes, and may not take the
// box along. Who names no holder may: that is a person with berth stop.
func TestFinalHolder(t *testing.T) {
	for _, keep := range []bool{true, false} {
		t.Run(fmt.Sprint(keep), func(t *testing.T) {
			rt := &engine{gone: map[string]chan struct{}{}}
			a, e := agent.New(&agent.Config{Name: "main", Class: "primary", CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, t.TempDir(), t.TempDir(), []int{1, 2})
			if e != nil {
				t.Fatal(e)
			}
			if e = a.KeepResults(t.TempDir()); e != nil {
				t.Fatal(e)
			}
			defer a.Shutdown("end")
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			renewed, handed := make(chan [2]string, 1), make(chan string, 1)
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				a.Handler(true, nil).ServeHTTP(w, r)
				if r.Header.Get(api.ClientHeader) == "me" && strings.HasSuffix(r.URL.Path, "/renew") && r.URL.Query().Get("exec") != "" {
					select {
					case renewed <- [2]string{r.URL.Query().Get("exec"), r.Header.Get(api.HolderHeader)}:
					default:
					}
				}
				if r.Header.Get(api.ClientHeader) == "other" && strings.HasPrefix(r.URL.Path, "/v1/fetch/") {
					handed <- strings.TrimPrefix(r.URL.Path, "/v1/fetch/")
				}
				if r.Method == "DELETE" {
					t.Logf("%s DELETE %s", r.Header.Get(api.ClientHeader), r.URL.String())
				}
			}))
			defer h.Close()
			cfg := &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
			o := small(time.Second * 5)
			o.As, o.Command, o.Timeout, o.Boat, o.Keep, o.Hold = "x", "long work", time.Minute, "never", keep, time.Hour
			old, ctrl := context.WithCancelCause(ctx)
			defer ctrl(nil)
			result := make(chan error, 1)
			go func() { result <- Run(old, cfg, o) }()
			var id, oldHolder string
			select {
			case x := <-renewed:
				id, oldHolder = x[0], x[1]
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-result:
				t.Fatal(err)
			}
			for len(rt.began()) == 0 && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			other := Dial(cfg.Servers[0], "other")
			defer other.Close()
			fetched := make(chan error, 1)
			go func() { fetched <- Fetch(ctx, other, id, "", DefaultPull) }()
			select {
			case <-handed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-fetched:
				t.Fatal(err)
			}
			// The server explicitly acknowledges the change of holder before the former client interrupts.
			if _, f := a.RenewExec(id, id, oldHolder, 0); f == nil || f.Code != "taken" {
				t.Fatalf("expected taken, got %v", f)
			}
			t.Logf("former holder renew before Ctrl-C: taken")
			ctrl(Told{os.Interrupt})
			err := <-result
			alive := len(a.Status().Boxes) > 0
			if alive {
				if f := a.Drop(id, "", "stopped", "berth stop"); f != nil || len(a.Status().Boxes) > 0 {
					t.Errorf("berth stop: %v", f)
				}
			}
			newErr := <-fetched
			newCode, _ := codeOf(newErr)
			t.Logf("keep=%v old=%v boxStayed=%v new=%d", keep, err, alive, newCode)
			if !alive {
				t.Error("old client removed the new holder's task")
			}
		})
	}
}
