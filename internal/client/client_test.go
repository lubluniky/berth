package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

func filter(colors bool, parts ...string) string {
	var b strings.Builder
	f := &Filter{W: &b, Colors: colors}
	for _, p := range parts {
		_, _ = f.Write([]byte(p))
	}
	return b.String()
}

func TestFilter(t *testing.T) {
	for in, want := range map[string]string{
		"a\x1b[31mb\x1b[0m":                  "a\x1b[31mb\x1b[0m",
		"\x1b]52;c;dGVzdA==\x07x":            "x",
		"\x1b[?4m\x1b[>4;2mx":                "x",
		"\x1b[\x1b(0m\x1b[\x07mx":            "mmx",
		"\u009d0;title\u009cx":               "x",
		"\u009b2Jx":                          "x",
		"\x9d0;t\x9cx\x9b2J":                 "x",
		"привет — 你好 🙂 é":                    "привет — 你好 🙂 é",
		"\x1bP1$r\x1b\\x\x1b7":               "x",
		"50%\r100%\n":                        "50%\r100%\n",
		"\x1b[38;2;1;2;3mx\x1b[2J\x1b[1;1Hy": "\x1b[38;2;1;2;3mxy",
	} {
		if got := filter(true, in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
		var bytes []string
		for i := range len(in) {
			bytes = append(bytes, in[i:i+1])
		}
		if got := filter(true, bytes...); got != want {
			t.Errorf("%q byte by byte: %q", in, got)
		}
		if got := filter(false, in); strings.ContainsAny(got, "\x1b\r\x07") {
			t.Errorf("plain %q: %q", in, got)
		}
	}
	if got := filter(false, "a\r\nb\r", "c\n"); got != "a\nb\nc\n" {
		t.Errorf("%q", got)
	}
	if s := plain("a\x1b]0;x\x07\u009d\nb"); strings.ContainsAny(s, "\x1b\x07\u009d") || !strings.Contains(s, "\n") {
		t.Errorf("%q", s)
	}
}

func fakeServer(t *testing.T, h http.HandlerFunc) *Conn {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return Dial(Server{Name: "s", Addr: strings.TrimPrefix(s.URL, "http://")}, "me")
}

// One task can wait at several servers. It is found by its name or ID, and several of one
// name are never put in front together.
func TestFront(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	cfg := &Config{Client: "me"}
	add := func(name string, features []string, q ...api.Waiter) {
		c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "POST" {
				mu.Lock()
				asked = append(asked, name+" "+r.URL.Path)
				mu.Unlock()
				_, _ = w.Write([]byte("{}"))
				return
			}
			_ = json.NewEncoder(w).Encode(api.ServerStatus{Machine: api.Machine{Name: name, State: "online"}, Queue: q, Features: features})
		})
		srv := c.Server
		srv.Name = name
		cfg.Servers = append(cfg.Servers, srv)
	}
	room := api.Waiter{RequestID: "r1", Agent: "evening"}
	add("one", []string{api.Front}, room, api.Waiter{RequestID: "one-b.2", Box: "one-b", Agent: "swarm"}, api.Waiter{RequestID: "one-b.3", Box: "one-b", Agent: "swarm"}, api.Waiter{RequestID: "r2", Agent: "swarm"})
	add("two", []string{api.Front}, room)
	add("old", nil, room, api.Waiter{RequestID: "r3", Agent: "late"})
	for _, c := range []struct {
		what, want string
		ok         bool
	}{
		{"evening", "one /v1/front/r1,two /v1/front/r1", true},
		{"one-b", "one /v1/front/one-b", true}, {"one-b.3", "one /v1/front/one-b.3", true},
		{"swarm", "", false}, {"nobody", "", false}, {"late", "", false},
	} {
		asked = nil
		err := Front(t.Context(), cfg, c.what)
		slices.Sort(asked)
		if got := strings.Join(asked, ","); got != c.want || (err == nil) != c.ok {
			t.Errorf("%s: %q, %v", c.what, got, err)
		}
	}
}

func TestRemindsOfIdleBoxes(t *testing.T) {
	now := time.Now()
	box := func(id, who, client string, idle time.Duration) api.Box {
		b := api.Box{ID: id, Agent: who, Client: client, Keep: true, ExpiresMS: now.Add(time.Minute).UnixMilli()}
		if idle > 0 {
			b.IdleMS = now.Add(-idle).UnixMilli()
		}
		return b
	}
	s := &api.ServerStatus{Machine: api.Machine{Name: "s"}, Boxes: []api.Box{box("s-aaaaaa", "x", "me", 12*time.Minute), box("s-bbbbbb", "x", "me", 9*time.Minute),
		box("s-cccccc", "y", "me", time.Hour), box("s-dddddd", "x", "other", time.Hour), box("s-eeeeee", "x", "me", 0)}}
	r := &runner{cfg: &Config{Client: "me"}, o: &RunOptions{As: "x"}}
	r.remind(s)
	r.remind(s)
	if len(r.told) != 1 || !r.told["s-aaaaaa"] {
		t.Error(r.told)
	}
	r = &runner{cfg: r.cfg, o: &RunOptions{As: "x", Quiet: true}}
	if r.remind(s); len(r.told) > 0 {
		t.Error("told in spite of --quiet")
	}
}

func TestClientPauseDefaults(t *testing.T) {
	cfg := &Config{}
	r := newRunner(t.Context(), cfg, &RunOptions{})
	defer r.close()
	c := Dial(Server{}, "")
	defer c.Close()
	p := r.pauses
	if p.rankGrace != 700*time.Millisecond || p.spareGrace != 4*time.Second ||
		cfg.answerTimeout() != 10*time.Second || c.eofPause != 500*time.Millisecond {
		t.Fatalf("pauses %+v, status %s, EOF %s", p, cfg.answerTimeout(), c.eofPause)
	}
	for j := range 256 {
		if got, want := p.retry(byte(j)), time.Duration(1500+4*j)*time.Millisecond; got != want {
			t.Fatalf("retry(%d) = %s, want %s", j, got, want)
		}
	}
}

func TestFollowGivesUpWithoutAResult(t *testing.T) {
	t.Parallel()
	var n atomic.Int32
	c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) { n.Add(1) })
	c.eofPause = 20 * time.Millisecond
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := Follow(ctx, c, "s-abcdef", "s-abcdef", &strings.Builder{}, &strings.Builder{}); err == nil || ctx.Err() != nil {
		t.Fatal(err)
	}
	if n.Load() != 5 || time.Since(start) < 4*c.eofPause || time.Since(start) > time.Second {
		t.Fatalf("%d requests in %s", n.Load(), time.Since(start))
	}
}

func TestLogsNeverRenewAndKeepToOneCommand(t *testing.T) {
	calls := 0
	c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/renew") {
			t.Error("a reader renewed the lease")
		}
		calls++
		w.Header().Set(api.ExecHeader, "s-abcdef.2")
		if calls == 1 {
			_, _ = api.WriteFrame(w, api.FrameStdout, []byte("one\n"))
			return
		}
		if r.URL.Path != "/v1/log/s-abcdef.2" || r.URL.Query().Get("offset") != "9" {
			t.Errorf("second request: %s", r.URL)
		}
		_, _ = api.WriteFrame(w, api.FrameExit, []byte("{}"))
	})
	f, _ := os.Create(filepath.Join(t.TempDir(), "o"))
	if err := Logs(context.Background(), c, "s-abcdef", 10, true, true, f); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
}

func TestServersSpeakOnlyForThemselves(t *testing.T) {
	for id, want := range map[string]bool{"bear-abcdef": true, "bear-abcdef.2": true, "cat-abcdef": false, "../../x": false, "bear-x-abcdef": false, "": false} {
		if got := api.IDRe.MatchString(id) && ownID(id, "bear"); got != want {
			t.Errorf("%q: %v", id, got)
		}
	}
	if err := Pull(context.Background(), nil, "../../x", []string{"a"}, "", 0); err == nil {
		t.Fatal("a path was taken for a task id")
	}
	s := &api.ServerStatus{Boxes: []api.Box{{ID: "cat-abcdef"}, {ID: "bear-abcdef", Machine: "cat", Client: strings.Repeat("x", 1<<17)}}, Queue: []api.Waiter{{Client: "desk"}, {Client: "\x1b"}}, Clients: []api.Machine{{Name: "laptop", Kind: "server", LastSeenMS: 1 << 62}, {Name: "\x1b"}}}
	vet(s, "bear")
	if len(s.Boxes) != 1 || s.Boxes[0].Machine != "bear" || len(s.Clients) != 1 || s.Clients[0].Kind != "launcher" || s.Clients[0].LastSeenMS == 1<<62 ||
		s.Boxes[0].Client != "unknown" || s.Queue[0].Client != "desk" || s.Queue[1].Client != "unknown" {
		t.Fatalf("%+v", s)
	}
}

func TestOldMistakesInRun(t *testing.T) {
	run := func(h http.HandlerFunc, wait time.Duration) (error, time.Duration) {
		c := fakeServer(t, h)
		r := newRunner(context.Background(), &Config{Servers: []Server{c.Server}}, &RunOptions{Wait: wait})
		defer r.close()
		at := time.Now()
		_, _, err := r.acquire(context.Background())
		return err, time.Since(at)
	}
	reply := func(code int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "GET" {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			w.WriteHeader(code)
			_, _ = w.Write([]byte(body))
		}
	}
	var x *ExitError
	err, _ := run(reply(400, `{"code":"bad-request","error":"no"}`), time.Minute)
	if x, _ = err.(*ExitError); x == nil || x.Code != ExitUsage {
		t.Fatal("a bad request must not go to Boat:", err)
	}
	if err, _ = run(reply(200, `{"id":"../../x"}`), time.Second); err == nil {
		t.Fatal("a wrong id was accepted")
	}
}

func TestPullGivesUpOnSilence(t *testing.T) {
	old := pullSilence
	pullSilence = 200 * time.Millisecond
	defer func() { pullSilence = old }()
	src := t.TempDir()
	noise := make([]byte, 1<<20)
	for i := range noise {
		noise[i] = byte(i * i >> 7)
	}
	if err := os.WriteFile(filepath.Join(src, "big"), noise, 0o644); err != nil {
		t.Fatal(err)
	}
	var arch strings.Builder
	if err := tree.Pack(&arch, src, []string{"big"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, sent := range []int{-1, 0, arch.Len() / 2} { // no headers, headers only, half of a file
		dest := filepath.Join(t.TempDir(), "out")
		c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if sent >= 0 {
				_, _ = w.Write([]byte(arch.String()[:sent]))
				w.(http.Flusher).Flush()
			}
			<-r.Context().Done()
		})
		wg.Go(func() {
			start := time.Now()
			err := Pull(context.Background(), c, "s-abcdef", []string{"big"}, dest, 0)
			if err == nil || !strings.Contains(err.Error(), "no data for") || time.Since(start) > 5*time.Second {
				t.Errorf("%d bytes sent: %v after %s", sent, err, time.Since(start))
			}
			if _, err := os.Lstat(filepath.Join(dest, "big")); err == nil {
				t.Errorf("%d bytes sent: half a file was left", sent)
			}
		})
	}
	wg.Wait()
}

func TestPlaceForFilesIsCheckedBeforeTheRun(t *testing.T) {
	t.Chdir(t.TempDir())
	away := t.TempDir()
	_ = os.WriteFile("file", nil, 0o644)
	_ = os.Mkdir("closed", 0o555)
	_ = os.MkdirAll("dir/berth-out", 0o755)
	_ = os.Symlink(away, "link")
	for out, ok := range map[string]bool{"": true, "new/deep": true, "dir": true, filepath.Join(away, "x"): true,
		"link": false, "link/sub": false, "file": false, "file/sub": false, "closed/x": false} {
		err := checkDest(out)
		if (err == nil) != ok {
			t.Errorf("%q: %v", out, err)
		}
		var x *ExitError
		if !ok && (!errors.As(Run(context.Background(), &Config{}, &RunOptions{Collect: []string{"d"}, Out: out}), &x) || x.Code != ExitUsage) {
			t.Errorf("%q: the run was not refused", out)
		}
	}
	if left, _ := filepath.Glob(".berth-*"); len(left) > 0 {
		t.Error(left)
	}
	if _, err := os.Lstat("new"); err == nil {
		t.Error("the check made a directory")
	}
	// The directory of one task may be a link too.
	_ = os.Mkdir("berth-out", 0o755)
	_ = os.Symlink(away, "berth-out/s-abcdef")
	c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) { t.Error("asked for files") })
	if err := Pull(context.Background(), c, "s-abcdef", []string{"d"}, "", 0); err == nil {
		t.Error("files would go through berth-out/ID")
	}
}

// fleet makes servers that answer after the delay in wait, and "full" to a booking while
// full says so. It counts the goodbyes.
func fleet(t *testing.T, wait map[string]*atomic.Int64, full map[string]*atomic.Bool) (*Config, *atomic.Int32) {
	cfg, left := &Config{Client: "me"}, &atomic.Int32{}
	for n, d := range wait {
		c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
			select { // a server that is down answers nothing, not even a goodbye
			case <-time.After(time.Duration(d.Load())):
			case <-r.Context().Done():
			}
			switch {
			case r.URL.Path == "/v1/status":
				class := "primary"
				if strings.HasPrefix(n, "spare") {
					class = "guest"
				}
				_ = json.NewEncoder(w).Encode(api.ServerStatus{Machine: api.Machine{Name: n, Class: class, State: "online", CPUTotal: 4, CPULimit: 4, MemLimitMB: 4096}})
			case r.Method == "DELETE":
				left.Add(1)
			case full[n] != nil && full[n].Load():
				w.WriteHeader(409)
				_ = json.NewEncoder(w).Encode(api.Failf("full", "%s is full", n))
			default:
				_ = json.NewEncoder(w).Encode(api.Box{ID: n + "-abcdef", CPU: 1})
			}
		})
		cfg.Servers = append(cfg.Servers, Server{Name: n, Addr: c.Server.Addr})
	}
	return cfg, left
}

func ns(d time.Duration) *atomic.Int64 {
	v := &atomic.Int64{}
	v.Store(int64(d))
	return v
}

type fleetHook struct {
	unblock    <-chan struct{} // when closed, aborts handler delays for fast cleanup
	statusOnly bool            // apply delay only to /v1/status
	onStatus   func(name string)
	onBox      func(name string)
}

func fleetWith(t *testing.T, wait map[string]*atomic.Int64, full map[string]*atomic.Bool, hook fleetHook) (*Config, *atomic.Int32) {
	cfg, left := &Config{Client: "me"}, &atomic.Int32{}
	for n, d := range wait {
		c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
			if !hook.statusOnly || r.URL.Path == "/v1/status" {
				if delay := time.Duration(d.Load()); delay > 0 {
					select { // a server that is down answers nothing, not even a goodbye
					case <-time.After(delay):
					case <-hook.unblock:
					case <-r.Context().Done():
					}
				}
			}
			switch {
			case r.URL.Path == "/v1/status":
				class := "primary"
				if strings.HasPrefix(n, "spare") {
					class = "guest"
				}
				_ = json.NewEncoder(w).Encode(api.ServerStatus{Machine: api.Machine{Name: n, Class: class, State: "online", CPUTotal: 4, CPULimit: 4, MemLimitMB: 4096}})
				if hook.onStatus != nil {
					hook.onStatus(n)
				}
			case r.Method == "DELETE":
				left.Add(1)
			case full[n] != nil && full[n].Load():
				w.WriteHeader(409)
				_ = json.NewEncoder(w).Encode(api.Failf("full", "%s is full", n))
				if hook.onBox != nil {
					hook.onBox(n)
				}
			default:
				_ = json.NewEncoder(w).Encode(api.Box{ID: n + "-abcdef", CPU: 1})
				if hook.onBox != nil {
					hook.onBox(n)
				}
			}
		})
		cfg.Servers = append(cfg.Servers, Server{Name: n, Addr: c.Server.Addr})
	}
	return cfg, left
}

func shortPauses() pauses {
	return pauses{rankGrace: 120 * time.Millisecond, spareGrace: 650 * time.Millisecond, retryBase: 100 * time.Millisecond}
}

func newTestRunner(ctx context.Context, cfg *Config, wait time.Duration) *runner {
	r := newRunner(ctx, cfg, &RunOptions{CPU: 1, MemMB: 512, Wait: wait, NoTree: true})
	r.pauses = shortPauses()
	return r
}

// Seen on a busy server: it answers, only later than usual. That is not "offline".
func TestASlowServerIsOnline(t *testing.T) {
	t.Parallel()
	cfg, _ := fleet(t, map[string]*atomic.Int64{"slow": ns(300 * time.Millisecond), "silent": ns(1500 * time.Millisecond)}, nil)
	cfg.answerLimit = 500 * time.Millisecond
	var online, offline bool
	for _, m := range Snapshot(t.Context(), cfg).Machines {
		switch m.Name {
		case "slow":
			online = m.State == "online"
		case "silent":
			offline = m.State == "offline"
		}
	}
	if !online || !offline {
		t.Fatalf("slow online: %t, silent offline: %t", online, offline)
	}
}

func TestADeadServerHoldsNothingUp(t *testing.T) {
	t.Parallel()
	cfg, _ := fleet(t, map[string]*atomic.Int64{"up": ns(0), "down": ns(time.Hour)}, nil)
	start := time.Now()
	r := newTestRunner(t.Context(), cfg, time.Minute)
	c, _, err := r.acquire(t.Context())
	if err != nil || c.Server.Name != "up" || time.Since(start) < r.pauses.rankGrace || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("%v after %s", err, time.Since(start))
	}
	// The next round does not even give it the grace.
	start = time.Now()
	if list, _ := r.rank(t.Context()); len(list) != 1 || time.Since(start) >= r.pauses.rankGrace {
		t.Fatalf("%d servers after %s", len(list), time.Since(start))
	}
	start = time.Now()
	r.close()
	if time.Since(start) > time.Second {
		t.Fatalf("the open question held the end up for %s", time.Since(start))
	}
}

func TestASlowServerIsUsedOnceItAnswers(t *testing.T) {
	t.Parallel()
	var answers atomic.Int32
	back := ns(300 * time.Millisecond)
	yes := &atomic.Bool{}
	yes.Store(true)
	cfg, left := fleetWith(t, map[string]*atomic.Int64{"up": ns(0), "slow": back}, map[string]*atomic.Bool{"up": yes}, fleetHook{
		onStatus: func(name string) {
			if name == "slow" {
				answers.Add(1)
				back.Store(0)
			}
		},
	})
	r := newTestRunner(t.Context(), cfg, 3*time.Second)
	defer r.close()
	c, _, err := r.acquire(t.Context())
	if err != nil || c.Server.Name != "slow" {
		t.Fatal(c, err)
	}
	r.leaving.Wait()
	if answers.Load() != 1 {
		t.Fatalf("%d status answers from the slow server, want one", answers.Load())
	}
	if left.Load() != 1 {
		t.Fatalf("%d goodbyes to the full server", left.Load())
	}
}

// Check the actual request deadlines even though the fake server answers much sooner.
type deadlineTransport struct {
	*http.Transport
	t        *testing.T
	statuses atomic.Int32
}

func (d *deadlineTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	want := 6 * time.Second
	if req.Method == http.MethodPost {
		want = 15 * time.Second
	} else if d.statuses.Add(1) > 1 {
		d.t.Error("asked the spare again before using its late answer")
	}
	deadline, ok := req.Context().Deadline()
	if left := time.Until(deadline); !ok || left < want-time.Second || left > want {
		d.t.Errorf("%s has %s left, want a %s timeout", req.URL.Path, left, want)
	}
	return d.Transport.RoundTrip(req)
}

// Logging in over a long way takes seconds. The main server is full, so the spare one is used
// as soon as it has answered, whether only its first answer is late or every one of them.
func TestALateSpareServerTakesTheTask(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		always bool
	}{
		{"first answer", false},
		{"every answer", true},
	}
	ctx, cancel := context.WithCancel(t.Context())
	errs := make([]string, len(cases))
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	for i, tc := range cases {
		wg.Go(func() {
			late, yes := ns(300*time.Millisecond), &atomic.Bool{}
			if tc.always {
				late.Store(int64(450 * time.Millisecond))
			}
			yes.Store(true)
			cfg, _ := fleetWith(t, map[string]*atomic.Int64{"main": ns(0), "spare": late}, map[string]*atomic.Bool{"main": yes}, fleetHook{
				onStatus: func(name string) {
					if !tc.always && name == "spare" {
						late.Store(0)
					}
				},
			})
			r := newTestRunner(ctx, cfg, 3*time.Second)
			hc := r.conns["spare"].hc
			hc.Transport = &deadlineTransport{Transport: hc.Transport.(*http.Transport), t: t}
			defer r.close()
			start := time.Now()
			c, _, err := r.acquire(ctx)
			// Its answer, a pause between two rounds, and its answer to the booking.
			if err != nil || c.Server.Name != "spare" || time.Since(start) > 2*time.Second {
				errs[i] = fmt.Sprintf("%v after %s", err, time.Since(start))
			}
		})
	}
	wg.Wait()
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if errs[i] != "" {
				t.Fatal(errs[i])
			}
		})
	}
}

// A server that comes back while a round is still waiting for another one is counted in
// that round, and the next round asks it again instead of trusting the old answer.
func TestAnAnswerCountsOnce(t *testing.T) {
	t.Parallel()
	cfg, _ := fleet(t, map[string]*atomic.Int64{"main": ns(400 * time.Millisecond), "back": ns(0)}, nil)
	r := newTestRunner(t.Context(), cfg, time.Second)
	defer r.close()
	r.pauses.rankGrace = 5 * time.Second // on a busy machine "back" may take its time
	r.silent["back"] = "no link to back"
	if list, _ := r.rank(t.Context()); len(list) != 2 {
		t.Fatalf("%d servers, want both", len(list))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.late) != 0 {
		t.Fatalf("kept for the next round: %v", r.late)
	}
}

// A main server took the task, so nobody needs to hear about a spare one that was late.
func TestALateServerIsNotReported(t *testing.T) {
	late, yes := ns(600*time.Millisecond), &atomic.Bool{}
	cfg, _ := fleet(t, map[string]*atomic.Int64{"main": ns(0), "spare": late}, map[string]*atomic.Bool{"main": yes})
	acquire := func(wait time.Duration, stopOn string) (string, error) {
		old := os.Stderr
		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Stderr = pw
		defer func() { os.Stderr = old }()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var out strings.Builder
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			sc := bufio.NewScanner(pr)
			for sc.Scan() {
				line := sc.Text()
				out.WriteString(line)
				out.WriteByte('\n')
				if stopOn != "" && strings.Contains(line, stopOn) {
					cancel()
				}
			}
		}()
		r := newTestRunner(ctx, cfg, wait)
		_, _, err = r.acquire(ctx)
		r.close()
		os.Stderr = old
		_ = pw.Close()
		<-readDone
		_ = pr.Close()
		return out.String(), err
	}
	if said, err := acquire(time.Minute, ""); err != nil || said != "" {
		t.Fatalf("%v %q", err, said)
	}
	yes.Store(true)
	late.Store(int64(time.Hour)) // a late answer would rightly win it the task
	if said, err := acquire(time.Second, "spare has not answered yet"); err == nil || !strings.Contains(said, "spare has not answered yet") {
		t.Fatalf("%v %q", err, said)
	}
}

func TestAQueuedTaskStartsAlthoughAnotherServerDied(t *testing.T) {
	t.Parallel()
	dies := ns(0)
	upFull, diesFull := &atomic.Bool{}, &atomic.Bool{}
	upFull.Store(true)
	diesFull.Store(true)
	unblock := make(chan struct{})
	var free atomic.Int64
	var upKnocked, diesKnocked atomic.Bool
	var once sync.Once
	cfg, _ := fleetWith(t, map[string]*atomic.Int64{"up": ns(0), "dies": dies}, map[string]*atomic.Bool{"up": upFull, "dies": diesFull}, fleetHook{
		unblock: unblock,
		onBox: func(name string) {
			if name == "up" {
				upKnocked.Store(true)
			} else if name == "dies" {
				diesKnocked.Store(true)
			}
			if upKnocked.Load() && diesKnocked.Load() {
				once.Do(func() {
					dies.Store(int64(time.Hour))
					free.Store(time.Now().UnixNano())
					upFull.Store(false)
				})
			}
		},
	})
	r := newTestRunner(t.Context(), cfg, 3*time.Second)
	defer r.close()
	defer close(unblock)
	c, _, err := r.acquire(t.Context())
	freeNS := free.Load()
	freeAt := time.Unix(0, freeNS)
	// One full retry pause, one grace, and no 8s goodbye to wait for.
	if err != nil || c.Server.Name != "up" || freeNS == 0 || time.Since(freeAt) < r.pauses.retryBase || time.Since(freeAt) > time.Second {
		t.Fatalf("%v, %s after there was room", err, time.Since(freeAt))
	}
}

// Main servers first, however slow they answer; spare ones when those are full; and never
// foreign code on a spare one.
func TestSpareServersComeLast(t *testing.T) {
	t.Parallel()
	makeCfg := func(isFull bool) *Config {
		full := &atomic.Bool{}
		full.Store(isFull)
		cfg, _ := fleetWith(t, map[string]*atomic.Int64{"main": ns(300 * time.Millisecond), "spare": ns(0)}, map[string]*atomic.Bool{"main": full}, fleetHook{statusOnly: true})
		return cfg
	}
	cfgRoom, cfgFull := makeCfg(false), makeCfg(true)
	get := func(cfg *Config, o *RunOptions, wait time.Duration) string {
		o.CPU, o.MemMB, o.Wait, o.NoTree = 1, 512, wait, true
		r := newRunner(t.Context(), cfg, o)
		r.pauses = shortPauses()
		defer r.close()
		c, _, err := r.acquire(t.Context())
		if err != nil {
			return err.Error()
		}
		return c.Server.Name
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		if got := get(cfgRoom, &RunOptions{}, time.Second); got != "main" {
			t.Error("with room on the main server:", got)
		}
	})
	wg.Go(func() {
		if got := get(cfgFull, &RunOptions{}, time.Second); got != "spare" {
			t.Error("with a full main server:", got)
		}
	})
	for _, o := range []*RunOptions{{NoCache: true}, {Clone: "https://example.com/x"}} {
		wg.Go(func() {
			if got := get(cfgFull, &RunOptions{NoCache: o.NoCache, Clone: o.Clone}, 0); !strings.Contains(got, "no room") {
				t.Error("foreign code went to", got)
			}
		})
		wg.Go(func() {
			if got := get(cfgFull, &RunOptions{NoCache: o.NoCache, Clone: o.Clone, Only: []string{"spare"}}, time.Second); !strings.Contains(got, "no foreign code") {
				t.Error("foreign code, asked for by name:", got)
			}
		})
	}
	wg.Wait()
}
