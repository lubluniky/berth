package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// oneRun is berth run --result against a server that ends the command with done.
func oneRun(t *testing.T, o *RunOptions, h http.HandlerFunc) (map[string]any, error) {
	t.Helper()
	cfg := &Config{NoBoat: true}
	if h != nil {
		cfg.Servers = []Server{fakeServer(t, h).Server}
	}
	r := &ResultFile{Path: filepath.Join(t.TempDir(), "new", "r.json")}
	_ = os.MkdirAll(filepath.Dir(r.Path), 0o755)
	_ = os.WriteFile(r.Path, []byte(`{"result":"ok"}`), 0o600) // of yesterday
	ctx, err := r.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(r.Path); !errors.Is(err, os.ErrNotExist) {
		t.Error("the old result is still there")
	}
	o.CPU, o.MemMB, o.NoTree, o.Boat = 1, 512, true, "auto"
	err = r.Close(Run(ctx, cfg, o))
	b, e := os.ReadFile(r.Path)
	if e != nil {
		t.Fatal(e)
	}
	m := map[string]any{}
	if e := json.Unmarshal(b, &m); e != nil || strings.Count(string(b), "\n") != 1 {
		t.Fatalf("%q: %v", b, e)
	}
	return m, err
}

// server runs every command and says that it ended with done.
func server(done ...string) http.HandlerFunc {
	var n atomic.Int32
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			_ = json.NewEncoder(w).Encode(api.ServerStatus{Machine: api.Machine{Name: "s", Class: "primary", State: "online", CPUTotal: 4, CPULimit: 4, MemLimitMB: 4096}})
		case r.URL.Path == "/v1/box":
			_ = json.NewEncoder(w).Encode(api.Box{ID: "s-abcdef", State: "idle", CPU: 1})
		case strings.HasSuffix(r.URL.Path, "/exec"):
			_ = json.NewEncoder(w).Encode(api.ExecReply{ID: "s-abcdef"})
		case strings.HasPrefix(r.URL.Path, "/v1/log/"):
			_, _ = api.WriteFrame(w, api.FrameExit, []byte(done[min(int(n.Add(1)), len(done))-1]))
		case strings.HasSuffix(r.URL.Path, "/tree"):
			w.WriteHeader(500)
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}
}

func TestResultFile(t *testing.T) {
	full := func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			w.WriteHeader(409)
			_ = json.NewEncoder(w).Encode(api.Failf("full", "s is full"))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}
	const crashed = `{"id":"s-abcdef","result":"failed","exit_code":1,"crash":"node: SIGTRAP"}`
	const lost = `{"id":"s-abcdef","result":"evicted","reason":"busy","exit_code":125}`
	for name, x := range map[string]struct {
		o      RunOptions
		h      http.HandlerFunc
		result string
		code   int
		crash  any
	}{
		"ok":                 {RunOptions{}, server(`{"id":"s-abcdef","result":"ok"}`), "ok", 0, nil},
		"crash":              {RunOptions{Quiet: true}, server(crashed), "failed", 1, "node: SIGTRAP"},
		"no room":            {RunOptions{Wait: 300 * time.Millisecond}, full, "no-room", 75, nil},
		"no servers":         {RunOptions{}, nil, "no-room", 75, nil},
		"secret":             {RunOptions{Command: "echo ghp_" + strings.Repeat("aB3dE6gH9j", 3) + "aB3dE6"}, full, "refused", 77, nil},
		"evicted for good":   {RunOptions{NoRetry: true}, server(lost), "evicted", 125, nil},
		"evicted, then well": {RunOptions{}, server(lost, `{"id":"s-abcdef","result":"ok"}`), "ok", 0, nil},
		"files not there":    {RunOptions{Collect: []string{"x"}, Out: filepath.Join(t.TempDir(), "o")}, server(`{"id":"s-abcdef","result":"ok"}`), "error", 125, nil},
		"berth broke":        {RunOptions{Only: []string{"nobody"}}, full, "", -1, nil},
	} {
		m, err := oneRun(t, &x.o, x.h)
		code := 0
		var e *ExitError
		if errors.As(err, &e) {
			code = e.Code
		} else if err != nil {
			code = ExitBerth
		}
		if x.code >= 0 && (code != x.code || m["result"] != x.result) || m["exit_code"] != float64(code) || m["crash"] != x.crash {
			t.Errorf("%s: exit %d, %v", name, code, m)
		}
		if w, ok := m["wait_ms"].(float64); !ok || name == "no room" && w < 300 {
			t.Errorf("%s: wait_ms is %v", name, m["wait_ms"])
		}
		if m["result"] == "" || m["result"] != "ok" && m["result"] != "failed" && m["reason"] == nil {
			t.Errorf("%s gives no reason: %v", name, m)
		}
	}
}

func TestResultFileOfAnInterruptedRun(t *testing.T) {
	r := &ResultFile{Path: filepath.Join(t.TempDir(), "r.json")}
	ctx, _ := r.Open(context.Background())
	ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	cfg, _ := fleet(t, map[string]*atomic.Int64{"a": ns(time.Hour)}, nil)
	err := r.Close(Run(ctx, cfg, &RunOptions{CPU: 1, MemMB: 512, NoTree: true, Wait: time.Minute, Boat: "never"}))
	b, _ := os.ReadFile(r.Path)
	if err == nil || !strings.Contains(string(b), `"interrupted"`) || !strings.Contains(string(b), `"exit_code":130`) {
		t.Fatal(err, string(b))
	}
}

// The command has ended, and Ctrl-C comes while its files are on the way.
func TestResultFileInterruptedWhileCollecting(t *testing.T) {
	for _, done := range []string{
		`{"id":"s-abcdef","result":"ok"}`,
		`{"id":"s-abcdef","result":"failed","exit_code":1,"crash":"node: SIGTRAP"}`,
		`{"id":"s-abcdef","result":"failed","exit_code":130}`,
		`{"id":"s-abcdef","result":"timeout","exit_code":124,"reason":"limit of 1s"}`,
		`{"id":"s-abcdef","result":"oom","exit_code":137,"reason":"went over"}`,
	} {
		ctx, cancel := context.WithCancel(context.Background())
		h, pulls := server(done), atomic.Bool{}
		cfg := &Config{NoBoat: true, Servers: []Server{fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/tree") {
				pulls.Store(true)
				cancel()
				<-r.Context().Done()
				return
			}
			h(w, r)
		}).Server}}
		r := &ResultFile{Path: filepath.Join(t.TempDir(), "r.json")}
		rctx, err := r.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		err = r.Close(Run(rctx, cfg, &RunOptions{CPU: 1, MemMB: 512, NoTree: true, Boat: "never", Collect: []string{"x"}, Out: filepath.Join(t.TempDir(), "o")}))
		cancel()
		var x *ExitError
		b, _ := os.ReadFile(r.Path)
		m := map[string]any{}
		_ = json.Unmarshal(b, &m)
		if !pulls.Load() || !errors.As(err, &x) || x.Code != 130 || m["result"] != "interrupted" || m["exit_code"] != 130.0 || m["crash"] != nil || m["id"] != "s-abcdef" {
			t.Errorf("%s: %v, %s", done, err, b)
		}
		if was := doneOf(t, done); !strings.Contains(string(b), was.Result+", exit code") && !strings.Contains(string(b), "crashed (node: SIGTRAP), exit code 1") {
			t.Errorf("%s: the reason does not say how the command ended: %s", done, b)
		}
	}
	// 130 of the command itself is no interruption of berth.
	r := &ResultFile{done: &api.Done{Result: "failed", ExitCode: 130}}
	if d := r.outcome(&ExitError{Code: 130}); d.Result != "failed" || d.ExitCode != 130 {
		t.Errorf("%+v", d)
	}
}

// fakeBoat puts a boat on this machine that does what the script says for boat run.
func fakeBoat(t *testing.T, limits, run string) (home string) {
	t.Helper()
	home = t.TempDir()
	bin := filepath.Join(home, ".local", "bin")
	_ = os.MkdirAll(bin, 0o755)
	if err := os.WriteFile(filepath.Join(bin, "boat"), []byte("#!/bin/sh\nif [ $1 = limits ]; then "+limits+"; exit; fi\n"+run+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	return home
}

func TestResultFileOfARunOnBoat(t *testing.T) {
	const free = `echo '{"canStart":true,"nextStartDollars":0}'`
	const wait = `trap 'exit 1' INT; touch "$HOME/there"; while :; do sleep 0.05; done`
	for name, x := range map[string]struct {
		limits, run, result string
		code                int
		stop                bool
	}{
		"well":                   {free, "exit 0", "ok", 0, false},
		"failed":                 {free, "exit 3", "failed", 3, false},
		"stopped in the command": {free, wait, "interrupted", 130, true},
		"stopped at the limits":  {`touch "$HOME/there"; exec sleep 5`, "exit 0", "interrupted", 130, true},
	} {
		home := fakeBoat(t, x.limits, x.run)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		r := &ResultFile{Path: filepath.Join(home, "r.json")}
		rctx, err := r.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if x.stop {
			go func() {
				for ctx.Err() == nil {
					if _, err := os.Stat(filepath.Join(home, "there")); err == nil {
						cancel()
					}
					time.Sleep(10 * time.Millisecond)
				}
			}()
		}
		err = r.Close(Run(rctx, &Config{}, &RunOptions{Command: "x", CPU: 1, MemMB: 512, NoTree: true, Boat: "only", Image: "base", Timeout: time.Minute}))
		cancel()
		code := 0
		var e *ExitError
		if errors.As(err, &e) {
			code = e.Code
		} else if err != nil {
			code = ExitBerth
		}
		b, _ := os.ReadFile(r.Path)
		m := map[string]any{}
		_ = json.Unmarshal(b, &m)
		if code != x.code || m["result"] != x.result || m["exit_code"] != float64(x.code) {
			t.Errorf("%s: exit %d (%v), %s", name, code, err, b)
		}
	}
}

func TestResultFileKeepsToPlainFiles(t *testing.T) {
	d := t.TempDir()
	victim := filepath.Join(d, "victim")
	_ = os.WriteFile(victim, []byte("x"), 0o600)
	_ = os.Symlink(victim, filepath.Join(d, "link"))
	for _, p := range []string{d, filepath.Join(d, "link"), "/dev/null", filepath.Join(victim, "r.json"),
		d + "/new/", d + "/new/.", d + "/new/..", filepath.Join(d, strings.Repeat("n", 250))} {
		r := &ResultFile{Path: p}
		_, err := r.Open(context.Background())
		var x *ExitError
		if !errors.As(err, &x) || x.Code != ExitUsage || r.Close(err) != err {
			t.Errorf("%s: %v", p, err)
		}
	}
	if b, _ := os.ReadFile(victim); string(b) != "x" {
		t.Error("the target of a link was touched")
	}
	if l, _ := os.ReadDir(d); len(l) != 2 {
		t.Errorf("a refused path left something behind: %v", l)
	}
	r := &ResultFile{} // without the flag nothing happens
	ctx, err := r.Open(context.Background())
	ended(ctx, &api.Done{})
	if err != nil || r.Close(nil) != nil {
		t.Error(err)
	}
}

// What the file says when berth and the command do not end together: whether the command is
// gone, and if not, that berth fetch brings it.
func TestResultFileOfACommandThatOutlivesUs(t *testing.T) {
	impatient(t)
	stops := func(at string, sig os.Signal, state string) func(*keepsake, func(error)) {
		return func(k *keepsake, cancel func(error)) {
			k.on("", func(w http.ResponseWriter, r *http.Request, n int) bool {
				switch p := r.URL.Path; {
				case strings.HasPrefix(p, "/v1/fetch/"):
					_ = json.NewEncoder(w).Encode(api.Fetched{ID: "aa-abcdef", Live: true, Collect: []string{"dist"}})
				case strings.HasSuffix(p, "/leave"):
					_ = json.NewEncoder(w).Encode(api.Leaving{State: state})
				case strings.HasPrefix(p, at):
					_ = http.NewResponseController(w).Flush()
					cancel(Told{sig})
					<-r.Context().Done()
				default:
					return false
				}
				return true
			})
		}
	}
	const log, tree = "/v1/log/", "/v1/box/aa-abcdef/tree"
	dies := func(what string) func(*keepsake, func(error)) {
		return func(k *keepsake, _ func(error)) {
			k.on(what, func(http.ResponseWriter, *http.Request, int) bool { panic(http.ErrAbortHandler) })
		}
	}
	none := func(k *keepsake, _ func(error)) {
		k.done = api.Done{Result: "stopped", ExitCode: api.ExitNoRoom, Reason: "it did not start", Waited: api.Waited{CoresWaitMS: 5000}}
	}
	crash := api.Done{Result: "failed", ExitCode: 1, Crash: "node: SIGTRAP"}
	for name, x := range map[string]struct {
		how    string
		do     func(*keepsake, func(error))
		done   api.Done
		result string
		code   int
		fetch  bool
		says   string
	}{
		"run, Ctrl-C":                     {"run", stops(log, os.Interrupt, ""), crash, "interrupted", 130, false, "interrupted"},
		"run, TERM":                       {"run", stops(log, syscall.SIGTERM, api.LeavingRunning), crash, "interrupted", 143, true, "goes on"},
		"run, HUP":                        {"run", stops(log, syscall.SIGHUP, api.LeavingRunning), crash, "interrupted", 129, true, "goes on"},
		"run, TERM before the start":      {"run", stops(log, syscall.SIGTERM, api.LeavingDropped), crash, "interrupted", 143, false, "taken off"},
		"run, TERM with files on the way": {"run", stops(tree, syscall.SIGTERM, api.LeavingEnded), crash, "interrupted", 143, true, "had ended: crashed (node: SIGTRAP), exit code 1"},
		"run, no files and no link":       {"run", dies("GET /v1/box/ID/tree"), crash, "error", 125, true, "had ended: crashed (node: SIGTRAP), exit code 1"},
		"run, no link":                    {"run", dies("GET /v1/log/"), crash, "error", 125, true, "unknown"},
		"run, kept, Ctrl-C before the start": {"keep", func(k *keepsake, cancel func(error)) {
			k.on("POST /v1/box/ID/renew", func(_ http.ResponseWriter, r *http.Request, n int) bool {
				if n == 1 { // the heartbeat or the one before the command: either may come first
					cancel(Told{os.Interrupt})
					<-r.Context().Done()
				}
				return false
			})
		}, crash, "interrupted", 130, false, "interrupted"},
		"exec, TERM before the start, old agent": {"stdin", func(k *keepsake, cancel func(error)) {
			k.old = true
			stops("/v1/box/aa-abcdef", syscall.SIGTERM, "")(k, cancel)
		}, crash, "interrupted", 130, false, "before the command was sent"},
		"fetch, gone": {"fetch", func(k *keepsake, _ func(error)) {
			k.on("", func(w http.ResponseWriter, r *http.Request, _ int) bool {
				if strings.HasPrefix(r.URL.Path, "/v1/fetch/") {
					_ = json.NewEncoder(w).Encode(api.Fetched{ID: "aa-abcdef", Live: true})
					return true
				}
				return strings.HasPrefix(r.URL.Path, "/v1/log/") && refuse(w, "not-found")
			})
		}, crash, "error", 125, false, "aa-abcdef is gone"},
		"run, no cores":                       {"run", none, api.Done{}, "no-room", 75, false, "did not start"},
		"exec, Ctrl-C":                        {"exec", stops(log, os.Interrupt, ""), crash, "interrupted", 130, false, "is stopped"},
		"exec, TERM":                          {"exec", stops(log, syscall.SIGTERM, api.LeavingRunning), crash, "interrupted", 143, true, "goes on"},
		"exec, Ctrl-C before the start":       {"exec", stops("/v1/status", os.Interrupt, ""), crash, "interrupted", 130, false, "before the command was sent"},
		"exec, Ctrl-C while the box is asked": {"stdin", stops("/v1/box/aa-abcdef", os.Interrupt, ""), crash, "interrupted", 130, false, "before the command was sent"},
		"exec, no cores":                      {"exec", none, api.Done{}, "no-room", 75, false, "did not start"},
		"exec, crashed":                       {"exec", nil, crash, "failed", 1, false, ""},
		"fetch, Ctrl-C":                       {"fetch", stops(log, os.Interrupt, api.LeavingRunning), crash, "interrupted", 130, true, "goes on"},
		"fetch, TERM":                         {"fetch", stops(log, syscall.SIGTERM, api.LeavingRunning), crash, "interrupted", 143, true, "goes on"},
		"fetch, Ctrl-C at the first question": {"fetch", func(k *keepsake, cancel func(error)) {
			k.on("POST /v1/fetch/", func(w http.ResponseWriter, _ *http.Request, _ int) bool {
				cancel(Told{os.Interrupt})
				return refuse(w, "busy")
			})
		}, crash, "interrupted", 130, true, "berth fetch"},
		"fetch, no files": {"fetch", func(k *keepsake, _ func(error)) {
			k.on("", k.shelf(nil, api.Fetched{Why: "no room", Collect: []string{"dist"}}))
		}, api.Done{Result: "ok"}, "error", 125, true, "not collected"},
		"fetch, crashed and no files": {"fetch", func(k *keepsake, _ func(error)) {
			k.on("", k.shelf(nil, api.Fetched{Why: "no room", Collect: []string{"dist"}}))
		}, crash, "failed", 1, true, ""},
		"fetch, crashed": {"fetch", func(k *keepsake, _ func(error)) { k.on("", k.shelf(nil, api.Fetched{})) }, crash, "failed", 1, false, ""},
	} {
		k := newKeepsake(t, "aa")
		k.done = x.done
		ctx, cancel := context.WithCancelCause(t.Context())
		if x.do != nil {
			x.do(k, cancel)
		}
		r := &ResultFile{Path: filepath.Join(t.TempDir(), "r.json")}
		ctx, err := r.Open(ctx)
		if err != nil {
			cancel(nil)
			t.Fatal(err)
		}
		end := said(t, func() {
			c := Dial(k.Server, "me")
			switch x.how {
			case "run", "keep":
				o := small(0)
				o.Command, o.Boat, o.Timeout, o.Out, o.Collect = "make", "never", time.Minute, filepath.Join(t.TempDir(), "out"), []string{"dist"}
				o.Keep = x.how == "keep"
				err = Run(ctx, &Config{Client: "me", Servers: []Server{k.Server}}, o)
			case "fetch":
				err = Fetch(ctx, c, "aa-abcdef", filepath.Join(t.TempDir(), "out"), 1<<20)
			default:
				var in *Stdin
				if x.how == "stdin" {
					in, _ = newStdin([]byte("x"))
				}
				err = ExecKept(ctx, c, "aa-abcdef", api.ExecRequest{Command: "make", Queue: true}, in)
			}
		})
		cancel(nil)
		_ = r.Close(err)
		code, _ := codeOf(err)
		b, _ := os.ReadFile(r.Path)
		var m struct {
			api.Done
			WaitMS    int64 `json:"wait_ms"`
			Fetchable bool
		}
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(name, err)
		}
		if code != x.code || m.ExitCode != code || m.Result != x.result || m.Fetchable != x.fetch || !strings.Contains(m.Reason, x.says) {
			t.Errorf("%s: exit %d, %s", name, code, b)
		}
		if (x.fetch || name == "fetch, gone") && m.ID != "aa-abcdef" || (m.Crash != "") != (m.Result == "failed") {
			t.Errorf("%s: %s", name, b)
		}
		if m.Result == "failed" && !strings.Contains(end, "crashed (node: SIGTRAP), this may not be a failed test. Node 24") {
			t.Errorf("%s says: %s", name, end)
		}
		if name == "exec, no cores" && m.WaitMS != 5000 {
			t.Errorf("%s: %s", name, b)
		}
	}
}

// We slept, and the server took the command off before it had its cores: it is sent again.
// Nothing of the first try may be left in the file but the time it has waited.
func TestResultFileOfACommandSentAgain(t *testing.T) {
	impatient(t)
	for _, stop := range []bool{false, true} {
		k := newKeepsake(t, "aa")
		ctx, cancel := context.WithCancelCause(t.Context())
		k.on("", func(w http.ResponseWriter, r *http.Request, n int) bool {
			switch {
			case strings.HasPrefix(r.URL.Path, "/v1/log/") && n == 1:
				j, _ := json.Marshal(api.Done{ID: "aa-abcdef", Result: "client-lost", ExitCode: 125, Reason: "asleep", Waited: api.Waited{CoresWaitMS: 5000}})
				_, _ = api.WriteFrame(w, api.FrameExit, j)
				return true
			case stop && r.Method+" "+r.URL.Path == "POST /v1/box" && n == 2:
				cancel(Told{os.Interrupt})
				return refuse(w, "full")
			}
			return false
		})
		r := &ResultFile{Path: filepath.Join(t.TempDir(), "r.json")}
		rctx, err := r.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		o := small(0)
		o.Command, o.Boat, o.Timeout = "make", "never", time.Minute
		code, _ := codeOf(r.Close(Run(rctx, &Config{Client: "me", Servers: []Server{k.Server}}, o)))
		cancel(nil)
		b, _ := os.ReadFile(r.Path)
		var m outcome
		_ = json.Unmarshal(b, &m)
		want, id, exit := "ok", "aa-abcdef", 0
		if stop {
			want, id, exit = "interrupted", "", 130
		}
		if code != exit || m.Result != want || m.ID != id || m.Fetchable || m.WaitMS < 5000 || strings.Contains(string(b), "asleep") || strings.Contains(string(b), "client-lost") || len(k.reqs) != 2-exit/130 {
			t.Errorf("stopped %v: exit %d, sent %d times, %s", stop, code, len(k.reqs), b)
		}
	}
}
