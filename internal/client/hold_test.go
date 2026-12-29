package client

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// keepsake is a server whose commands outlive their clients.
type keepsake struct {
	Server
	mu      sync.Mutex
	calls   []string
	holders map[string]bool
	reqs    []string                                                 // ids of the commands that were sent
	answer  func(w http.ResponseWriter, r *http.Request, n int) bool // true: it has answered; n counts this kind of call
	counts  map[string]int
	done    api.Done
	old     bool
}

func newKeepsake(t *testing.T, name string) *keepsake {
	k := &keepsake{holders: map[string]bool{}, counts: map[string]int{}, done: api.Done{Result: "ok"}}
	k.Name = name
	h := httptest.NewServer(http.HandlerFunc(k.serve))
	t.Cleanup(h.Close)
	k.Addr = strings.TrimPrefix(h.URL, "http://")
	return k
}

func (k *keepsake) serve(w http.ResponseWriter, r *http.Request) {
	id := k.Name + "-abcdef"
	what := r.Method + " " + strings.ReplaceAll(r.URL.Path, id, "ID")
	k.mu.Lock()
	k.counts[what]++
	n, answer := k.counts[what], k.answer
	if what != "GET /v1/status" {
		k.calls = append(k.calls, what)
	}
	if strings.Contains(what, "/ID") && what != "GET /v1/log/ID" {
		k.holders[r.Header.Get(api.HolderHeader)] = true
	}
	k.mu.Unlock()
	if answer != nil && answer(w, r, n) {
		return
	}
	say := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	switch what {
	case "GET /v1/status":
		s := api.ServerStatus{Features: []string{api.LateCores, api.Survive}, Machine: api.Machine{Name: k.Name, Class: "primary", State: "online", CPUTotal: 8, CPULimit: 8,
			MemLimitMB: 8192, DiskLimitGB: 100, Free: &api.Free{CPU: 8, MemMB: 8192, DiskGB: 100}}}
		if k.old {
			s.Features = nil
		}
		say(s)
	case "POST /v1/box":
		say(api.Box{ID: id, CPU: 1, State: "idle"})
	case "POST /v1/box/ID/exec":
		var q api.ExecRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		k.mu.Lock()
		k.reqs = append(k.reqs, q.RequestID)
		k.mu.Unlock()
		say(api.ExecReply{ID: id, Survives: q.Survive && !k.old})
	case "GET /v1/log/ID":
		k.end(w)
	case "POST /v1/box/ID/leave":
		say(api.Leaving{State: api.LeavingRunning})
	default:
		say(api.Box{ID: id, State: "idle"})
	}
}

func (k *keepsake) end(w http.ResponseWriter) {
	d := k.done
	d.ID = k.Name + "-abcdef"
	j, _ := json.Marshal(d)
	_, _ = api.WriteFrame(w, api.FrameExit, j)
}

func (k *keepsake) count(what string) (n int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.counts[what]
}

// mostly breaks or changes the answers to one kind of call.
func (k *keepsake) on(what string, f func(w http.ResponseWriter, r *http.Request, n int) bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.answer = func(w http.ResponseWriter, r *http.Request, n int) bool {
		return strings.HasPrefix(r.Method+" "+strings.ReplaceAll(r.URL.Path, k.Name+"-abcdef", "ID"), what) && f(w, r, n)
	}
}

func refuse(w http.ResponseWriter, code string) bool {
	w.WriteHeader(409)
	_ = json.NewEncoder(w).Encode(api.Failf(code, "%s", code))
	return true
}

func impatient(t *testing.T) {
	p, l, q, e := patience, linkPause, parting, leaseEnds
	patience, linkPause, parting, leaseEnds = 700*time.Millisecond, 50*time.Millisecond, 500*time.Millisecond, 700*time.Millisecond
	t.Cleanup(func() { patience, linkPause, parting, leaseEnds = p, l, q, e })
}

func runOn(ctx context.Context, t *testing.T, collect bool, l ...*keepsake) (int, string) {
	t.Helper()
	cfg := &Config{Client: "me"}
	for _, k := range l {
		cfg.Servers = append(cfg.Servers, k.Server)
	}
	o := small(0)
	o.Command, o.Boat, o.Timeout, o.Out = "make", "never", time.Minute, filepath.Join(t.TempDir(), "out")
	if collect {
		o.Collect = []string{"dist"}
	}
	return codeOf(Run(ctx, cfg, o))
}

func codeOf(err error) (int, string) {
	var x *ExitError
	if errors.As(err, &x) {
		return x.Code, x.Error()
	}
	if err != nil {
		return -1, err.Error()
	}
	return 0, ""
}

// What a client does when it does not know how its command does. again is how often the
// command was started on all servers together, removed whether the client ended it.
func TestNoSecondCopyWithoutKnowing(t *testing.T) {
	impatient(t)
	broken := func(http.ResponseWriter, *http.Request, int) bool { panic(http.ErrAbortHandler) }
	for name, c := range map[string]struct {
		on      string
		do      func(w http.ResponseWriter, r *http.Request, n int) bool
		done    api.Done
		old     bool
		code    int
		says    string
		again   int
		removed bool
	}{
		"the link is gone for good": {on: "", do: func(w http.ResponseWriter, r *http.Request, n int) bool {
			if strings.HasPrefix(r.URL.Path, "/v1/log/") {
				panic(http.ErrAbortHandler)
			}
			return false
		}, code: 125, says: "berth fetch aa-abcdef --out", again: 1},
		"the link to an old or a spare server is gone for good": {old: true, on: "", do: func(w http.ResponseWriter, r *http.Request, n int) bool {
			if strings.HasPrefix(r.URL.Path, "/v1/log/") || strings.HasSuffix(r.URL.Path, "/renew") {
				panic(http.ErrAbortHandler)
			}
			return false
		}, code: 125, says: "berth fetch aa-abcdef", again: 1, removed: true},
		"it comes back": {on: "GET /v1/log/", do: func(w http.ResponseWriter, r *http.Request, n int) bool {
			if n < 5 {
				panic(http.ErrAbortHandler)
			}
			return false
		}, done: api.Done{Result: "failed", ExitCode: 7}, code: 7, again: 1, removed: true},
		"who we are is not known for a moment": {on: "GET /v1/log/", do: func(w http.ResponseWriter, r *http.Request, n int) bool { return n < 4 && refuse(w, "denied") },
			code: 0, again: 1, removed: true},
		"the server says it is gone": {on: "GET /v1/log/", do: func(w http.ResponseWriter, r *http.Request, n int) bool { return n == 1 && refuse(w, "not-found") },
			code: 0, again: 2, removed: true},
		"the server has ended it":        {done: api.Done{Result: "evicted", ExitCode: 125}, code: 125, again: 3, removed: true},
		"the server was restarted":       {done: api.Done{Result: "lost", ExitCode: 125}, code: 125, again: 3, removed: true},
		"it was alone for too long":      {done: api.Done{Result: "client-lost", ExitCode: 125, CPUs: "0"}, code: 125, says: "berth fetch", again: 1},
		"we slept before it had begun":   {done: api.Done{Result: "client-lost", ExitCode: 125}, code: 125, says: "was stopped", again: 3, removed: true},
		"an old agent ends it by itself": {old: true, done: api.Done{Result: "client-lost", ExitCode: 125}, code: 125, again: 3, removed: true},
		"nobody heard the start":         {on: "POST /v1/box/ID/exec", do: broken, code: 125, says: "berth fetch aa-abcdef", again: 0},
		"fetched while the answer to the start was lost": {on: "POST /v1/box/ID/exec", do: func(w http.ResponseWriter, r *http.Request, n int) bool {
			if n == 1 {
				panic(http.ErrAbortHandler)
			}
			return refuse(w, "taken")
		}, code: 125, says: "taken over", again: 0},
		"somebody else has fetched it": {on: "", do: func(w http.ResponseWriter, r *http.Request, n int) bool {
			if strings.HasSuffix(r.URL.Path, "/renew") && r.URL.RawQuery != "" {
				return refuse(w, "taken")
			}
			if strings.HasPrefix(r.URL.Path, "/v1/log/") {
				<-r.Context().Done()
				return true
			}
			return false
		}, code: 125, says: "taken over", again: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, b := newKeepsake(t, "aa"), newKeepsake(t, "bb")
			for _, k := range []*keepsake{a, b} {
				k.done, k.old = c.done, c.old
				if k.done.Result == "" {
					k.done.Result = "ok"
				}
			}
			if c.do != nil {
				a.on(c.on, c.do)
			}
			code, says := runOn(t.Context(), t, false, a, b)
			if code != c.code || !strings.Contains(says, c.says) {
				t.Errorf("exit %d, %q", code, says)
			}
			removed := a.count("DELETE /v1/box/ID") > 0
			for _, k := range []*keepsake{a, b} { // a last request may still be on its way
				k.mu.Lock()
				defer k.mu.Unlock()
			}
			if n := len(a.reqs) + len(b.reqs); n != c.again {
				t.Errorf("started %d times instead of %d", n, c.again)
			}
			if r := removed; r != c.removed {
				t.Errorf("removed: %v; %v", r, a.calls)
			}
			if len(a.holders) > len(a.reqs)+1 || a.holders[""] {
				t.Errorf("holders %v", a.holders)
			}
		})
	}
}

// The command has ended well and its files are lost. Whether it may run again is not for us to
// say.
func TestLostFilesStartNothing(t *testing.T) {
	impatient(t)
	for _, code := range []string{"not-found", "pressured"} {
		a, b := newKeepsake(t, "aa"), newKeepsake(t, "bb")
		a.on("", func(w http.ResponseWriter, r *http.Request, n int) bool {
			return (strings.HasSuffix(r.URL.Path, "/tree") || strings.HasPrefix(r.URL.Path, "/v1/fetch/")) && r.Method != "PUT" && refuse(w, code)
		})
		if got, says := runOn(t.Context(), t, true, a, b); got != ExitBerth || len(a.reqs)+len(b.reqs) != 1 {
			t.Errorf("%s: exit %d, %q, started %d times", code, got, says, len(a.reqs)+len(b.reqs))
		}
	}
}

// The reply to the start is lost: the same request again, under its old name.
func TestALostReplyStartsNothingTwice(t *testing.T) {
	impatient(t)
	k := newKeepsake(t, "aa")
	var ids []string
	k.on("POST /v1/box/ID/exec", func(w http.ResponseWriter, r *http.Request, n int) bool {
		var q api.ExecRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		k.mu.Lock()
		ids = append(ids, q.RequestID)
		k.mu.Unlock()
		if n < 3 {
			panic(http.ErrAbortHandler)
		}
		_ = json.NewEncoder(w).Encode(api.ExecReply{ID: "aa-abcdef", Survives: true})
		return true
	})
	if code, says := runOn(t.Context(), t, false, k); code != 0 || len(ids) != 3 || ids[0] != ids[2] || ids[0] == "" {
		t.Error(code, says, ids)
	}
}

// ---- signals ----

func TestWhatASignalMeans(t *testing.T) {
	impatient(t)
	for name, c := range map[string]struct {
		sig   os.Signal
		state string
		old   bool
		code  int
		says  string
		leave bool
	}{
		"Ctrl-C":                       {sig: os.Interrupt, code: 130, says: "interrupted"},
		"TERM":                         {sig: syscall.SIGTERM, state: api.LeavingRunning, code: 143, says: "goes on without this machine, get its result with: berth fetch aa-abcdef --out", leave: true},
		"HUP":                          {sig: syscall.SIGHUP, state: api.LeavingRunning, code: 129, says: "berth fetch", leave: true},
		"TERM before the start":        {sig: syscall.SIGTERM, state: api.LeavingDropped, code: 143, says: "had started", leave: true},
		"TERM after the end":           {sig: syscall.SIGTERM, state: api.LeavingEnded, code: 143, says: "has ended", leave: true},
		"TERM and an agent of old age": {sig: syscall.SIGTERM, old: true, code: 130, says: "interrupted"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			k := newKeepsake(t, "aa")
			k.old = c.old
			ctx, cancel := context.WithCancelCause(t.Context())
			k.on("", func(w http.ResponseWriter, r *http.Request, n int) bool {
				if strings.HasPrefix(r.URL.Path, "/v1/log/") {
					_ = http.NewResponseController(w).Flush()
					cancel(Told{c.sig})
					<-r.Context().Done()
					return true
				}
				if strings.HasSuffix(r.URL.Path, "/leave") {
					_ = json.NewEncoder(w).Encode(api.Leaving{State: c.state})
					return true
				}
				return false
			})
			code, says := runOn(ctx, t, false, k)
			if code != c.code || !strings.Contains(says, c.says) {
				t.Errorf("exit %d, %q", code, says)
			}
			if l, d := k.count("POST /v1/box/ID/leave") == 1, k.count("DELETE /v1/box/ID") == 1; l != c.leave || d == c.leave {
				t.Error(k.calls)
			}
		})
	}
}

// Told to stop before the command was sent, we do not send it any more.
func TestNothingStartsAfterTheSignal(t *testing.T) {
	impatient(t)
	for _, old := range []bool{false, true} {
		k := newKeepsake(t, "aa")
		k.old = old
		ctx, cancel := context.WithCancelCause(t.Context())
		k.on("", func(w http.ResponseWriter, r *http.Request, n int) bool {
			switch r.Method + " " + r.URL.Path {
			case "POST /v1/box":
				cancel(Told{syscall.SIGTERM})
			case "POST /v1/box/aa-abcdef/leave":
				_ = json.NewEncoder(w).Encode(api.Leaving{State: api.LeavingDropped})
				return true
			}
			return false
		})
		want := 143
		if old {
			want = 130
		}
		if code, says := runOn(ctx, t, false, k); code != want || len(k.reqs) != 0 {
			t.Errorf("old agent %v: exit %d, %q, sent %d times: %v", old, code, says, len(k.reqs), k.calls)
		}
	}
}

// The link broke under the start, and the signal came before the next try: that one is not
// made, and the first one may have arrived.
func TestNoSecondTryAfterTheSignal(t *testing.T) {
	impatient(t)
	linkPause = 300 * time.Millisecond
	for sig, want := range map[os.Signal]int{syscall.SIGTERM: 143, syscall.SIGHUP: 129, os.Interrupt: 130} {
		k := newKeepsake(t, "aa")
		ctx, cancel := context.WithCancelCause(t.Context())
		k.on("POST /v1/box/ID/exec", func(w http.ResponseWriter, r *http.Request, n int) bool {
			if n == 1 {
				time.AfterFunc(50*time.Millisecond, func() { cancel(Told{sig}) })
				panic(http.ErrAbortHandler)
			}
			return false
		})
		code, says := runOn(ctx, t, false, k)
		if n := k.count("POST /v1/box/ID/exec"); code != want || n != 1 || strings.Contains(says, "before") {
			t.Errorf("%v: exit %d, %q, sent %d times", sig, code, says, n)
		}
		if l, d := k.count("POST /v1/box/ID/leave"), k.count("DELETE /v1/box/ID"); l+d != 1 || (d == 1) != (sig == os.Interrupt) {
			t.Errorf("%v: %d times left, %d times ended", sig, l, d)
		}
	}
}

// What waits is taken off at once, also when the first word about it is lost.
func TestLeavingIsSaidAgain(t *testing.T) {
	impatient(t)
	k := newKeepsake(t, "aa")
	ctx, cancel := context.WithCancelCause(t.Context())
	k.on("", func(w http.ResponseWriter, r *http.Request, n int) bool {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1/log/"):
			_ = http.NewResponseController(w).Flush()
			cancel(Told{syscall.SIGTERM})
			<-r.Context().Done()
		case strings.HasSuffix(r.URL.Path, "/leave") && n == 1:
			panic(http.ErrAbortHandler)
		case strings.HasSuffix(r.URL.Path, "/leave"):
			_ = json.NewEncoder(w).Encode(api.Leaving{State: api.LeavingDropped})
		default:
			return false
		}
		return true
	})
	if code, says := runOn(ctx, t, false, k); code != 143 || !strings.Contains(says, "taken off") {
		t.Errorf("exit %d, %q", code, says)
	}
}

// ---- a command in a box that stays ----

func execOn(ctx context.Context, t *testing.T, k *keepsake) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return codeOf(ExecKept(ctx, Dial(k.Server, "me"), "aa-abcdef", api.ExecRequest{Command: "make", Queue: true}, nil))
}

func TestAKeptBoxDoesNotAnswerTheStart(t *testing.T) {
	impatient(t)
	k := newKeepsake(t, "aa")
	k.on("POST /v1/box/ID/exec", func(http.ResponseWriter, *http.Request, int) bool { panic(http.ErrAbortHandler) })
	if code, says := execOn(t.Context(), t, k); code != 125 || !strings.Contains(says, "berth fetch aa-abcdef") {
		t.Errorf("exit %d, %q", code, says)
	}
	// Ctrl-C then cannot name the command, and must not name another one.
	k = newKeepsake(t, "aa")
	ctx, cancel := context.WithCancelCause(t.Context())
	k.on("POST /v1/box/ID/exec", func(http.ResponseWriter, *http.Request, int) bool {
		cancel(Told{os.Interrupt})
		panic(http.ErrAbortHandler)
	})
	if code, says := execOn(ctx, t, k); code != 130 || !strings.Contains(says, "berth fetch aa-abcdef") || k.count("DELETE /v1/box/ID/exec/ID") != 0 {
		t.Errorf("exit %d, %q, %v", code, says, k.calls)
	}
	// It was fetched by somebody while the answer was lost.
	k = newKeepsake(t, "aa")
	k.on("POST /v1/box/ID/exec", func(w http.ResponseWriter, r *http.Request, n int) bool { return refuse(w, "taken") })
	if code, says := execOn(t.Context(), t, k); code != 125 || !strings.Contains(says, "taken over") {
		t.Errorf("exit %d, %q", code, says)
	}
	// An old agent and a new one that answers: as ever.
	for _, old := range []bool{true, false} {
		k = newKeepsake(t, "aa")
		k.old, k.done = old, api.Done{Result: "failed", ExitCode: 7}
		if code, says := execOn(t.Context(), t, k); code != 7 {
			t.Errorf("old agent %v: exit %d, %q", old, code, says)
		}
	}
}

// A booking that is on its way when we are told to stop is heard out: only then is it clear
// what has to be taken back, and the connection stays for the goodbye.
func TestABookingIsNotBrokenOff(t *testing.T) {
	impatient(t)
	k := newKeepsake(t, "aa")
	ctx, cancel := context.WithCancelCause(t.Context())
	broken := false
	k.on("POST /v1/box", func(w http.ResponseWriter, r *http.Request, n int) bool {
		if r.URL.Path != "/v1/box" {
			return false
		}
		_, _ = io.Copy(io.Discard, r.Body) // or nobody notices that the connection ends
		cancel(Told{os.Interrupt})
		select {
		case <-r.Context().Done():
			broken = true
		case <-time.After(200 * time.Millisecond):
		}
		return refuse(w, "full")
	})
	code, _ := runOn(ctx, t, false, k)
	if i := slices.IndexFunc(k.calls, func(c string) bool { return strings.HasPrefix(c, "DELETE /v1/wait/") }); code != 130 || broken || i < 0 {
		t.Errorf("exit %d, broken off: %v, %v", code, broken, k.calls)
	}
}

// Ctrl-C in a terminal ends every process of the group in the foreground.
func TestCtrlCDoesNotReachTheConnection(t *testing.T) {
	c, err := dialShell(t.Context(), []string{"sh", "-c", "echo " + GateHello + "; exec cat; :"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	pid := c.(*pipeConn).cmd.Process.Pid
	if g, err := syscall.Getpgid(pid); err != nil || g == syscall.Getpgrp() {
		t.Errorf("it is in our group %d (%v)", g, err)
	}
}

// ---- files ----

func hostile(t *testing.T) []byte {
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	tw := tar.NewWriter(gz)
	for _, h := range []*tar.Header{
		{Name: "dist/app.js", Typeflag: tar.TypeReg, Size: 5, Mode: 0o644},
		{Name: "dist/link", Typeflag: tar.TypeSymlink, Linkname: "/etc"},
		{Name: "dist/link/evil", Typeflag: tar.TypeReg, Size: 5, Mode: 0o644},
		{Name: "dist/hard", Typeflag: tar.TypeLink, Linkname: "/etc/passwd"},
		{Name: "dist/null", Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3},
		{Name: "dist/.git/config", Typeflag: tar.TypeReg, Size: 5, Mode: 0o644},
		{Name: "elsewhere", Typeflag: tar.TypeReg, Size: 5, Mode: 0o644},
	} {
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Size > 0 {
			_, _ = tw.Write([]byte("built"))
		}
	}
	tw.Close()
	gz.Close()
	return b.Bytes()
}

func files(t *testing.T, dir string) (l []string) {
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			r, _ := filepath.Rel(dir, p)
			l = append(l, r+" "+d.Type().String())
		}
		return nil
	})
	return
}

// shelf answers for a result that has been put away.
func (k *keepsake) shelf(body []byte, f api.Fetched) func(w http.ResponseWriter, r *http.Request, n int) bool {
	return func(w http.ResponseWriter, r *http.Request, n int) bool {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1/fetch/"):
			f.ID = k.Name + "-abcdef"
			_ = json.NewEncoder(w).Encode(f)
		case strings.HasSuffix(r.URL.Path, "/files"):
			w.Header().Set("Content-Length", "9999999")
			if n > 1 {
				w.Header().Del("Content-Length")
			}
			_, _ = w.Write(body)
		case strings.HasSuffix(r.URL.Path, "/tree"):
			return refuse(w, "not-found")
		default:
			return false
		}
		return true
	}
}

func TestFetchBringsWhatWasPutAway(t *testing.T) {
	impatient(t)
	k := newKeepsake(t, "aa")
	k.done = api.Done{Result: "failed", ExitCode: 7}
	k.on("", k.shelf(hostile(t), api.Fetched{Files: true, Collect: []string{"dist"}}))
	dest := filepath.Join(t.TempDir(), "got")
	// The first download is cut short, and is repeated.
	code, says := codeOf(Fetch(t.Context(), Dial(k.Server, "me"), "aa-abcdef", dest, 1<<20))
	if l := files(t, dest); code != 7 || !slices.Equal(l, []string{"dist/app.js ----------", "dist/link/evil ----------"}) {
		t.Errorf("exit %d %q, %v", code, says, l)
	}
	if k.count("DELETE /v1/kept/ID") != 1 || k.count("DELETE /v1/box/ID") != 0 || k.count("GET /v1/kept/ID/files") != 2 {
		t.Error(k.calls)
	}
}

func TestFetchSaysWhatIsMissing(t *testing.T) {
	impatient(t)
	k := newKeepsake(t, "aa")
	k.on("", k.shelf(nil, api.Fetched{Why: "no room", Collect: []string{"dist"}}))
	if code, says := codeOf(Fetch(t.Context(), Dial(k.Server, "me"), "aa-abcdef", filepath.Join(t.TempDir(), "o"), 0)); code != 125 {
		t.Error(code, says)
	}
	if k.count("DELETE /v1/kept/ID") != 0 {
		t.Error("it thanked for what it did not get")
	}
}

// The client slept, its command ended and its box is gone: the files come from the shelf.
func TestTheBoxWentWhileWeSlept(t *testing.T) {
	impatient(t)
	k := newKeepsake(t, "aa")
	k.on("", k.shelf(hostile(t), api.Fetched{Files: true, Collect: []string{"dist"}}))
	if code, says := runOn(t.Context(), t, true, k); code != 0 || len(k.reqs) != 1 {
		t.Error(code, says, k.reqs, k.calls)
	}
	// And nobody runs a command a second time because of its files.
	k = newKeepsake(t, "aa")
	k.on("", k.shelf(nil, api.Fetched{Why: "no room", Collect: []string{"dist"}}))
	if code, says := runOn(t.Context(), t, true, k); code != 125 || len(k.reqs) != 1 {
		t.Error(code, says, k.reqs, k.calls)
	}
}

// The client slept in the middle of its files. That is a lost link and no fault of the files.
func TestFilesThatStopComeAgain(t *testing.T) {
	impatient(t)
	old := pullSilence
	pullSilence = 200 * time.Millisecond
	defer func() { pullSilence = old }()
	k := newKeepsake(t, "aa")
	body := hostile(t)
	k.on("GET /v1/box/ID/tree", func(w http.ResponseWriter, r *http.Request, n int) bool {
		if n > 1 {
			_, _ = w.Write(body)
			return true
		}
		_, _ = w.Write(body[:len(body)/2])
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		return true
	})
	if code, says := runOn(t.Context(), t, true, k); code != 0 || k.count("GET /v1/box/ID/tree") != 2 || len(k.reqs) != 1 {
		t.Error(code, says, k.calls)
	}
}

// To stop waiting for somebody's command is not to end it.
func TestLeavingAFetchEndsNothing(t *testing.T) {
	for sig, code := range map[os.Signal]int{os.Interrupt: 130, syscall.SIGTERM: 143, syscall.SIGHUP: 129} {
		leaveAFetch(t, sig, code)
	}
	// Nor is what is kept thrown away.
	impatient(t)
	for sig, want := range map[os.Signal]int{os.Interrupt: 130, syscall.SIGTERM: 143, syscall.SIGHUP: 129} {
		k := newKeepsake(t, "aa")
		ctx, cancel := context.WithCancelCause(t.Context())
		k.on("POST /v1/fetch/", func(w http.ResponseWriter, r *http.Request, n int) bool { cancel(Told{sig}); return refuse(w, "busy") })
		if code, says := codeOf(Fetch(ctx, Dial(k.Server, "me"), "aa-abcdef", "", 0)); code != want {
			t.Errorf("%v: exit %d, %q", sig, code, says)
		}
	}
}

func leaveAFetch(t *testing.T, sig os.Signal, want int) {
	impatient(t)
	k := newKeepsake(t, "aa")
	ctx, cancel := context.WithCancelCause(t.Context())
	k.on("", func(w http.ResponseWriter, r *http.Request, n int) bool {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1/fetch/"):
			_ = json.NewEncoder(w).Encode(api.Fetched{ID: "aa-abcdef", Live: true, Collect: []string{"dist"}})
			return true
		case strings.HasPrefix(r.URL.Path, "/v1/log/"):
			_ = http.NewResponseController(w).Flush()
			cancel(Told{sig})
			<-r.Context().Done()
			return true
		}
		return false
	})
	code, says := codeOf(Fetch(ctx, Dial(k.Server, "me"), "aa-abcdef", "", 0))
	if code != want || !strings.Contains(says, "goes on") || k.count("DELETE /v1/box/ID") != 0 || k.count("POST /v1/box/ID/leave") != 1 {
		t.Error(code, says, k.calls)
	}
}

// lateConn hears that the other end has closed as late as one hears it through ssh.
type lateConn struct{ net.Conn }

func (c lateConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err != nil {
		time.Sleep(400 * time.Millisecond)
	}
	return n, err
}

// A request that finds another connection free leaves its own new one unused, and the server
// closes such a one after a while. The goodbye that takes it at that moment must not get lost.
func TestTheGoodbyeOutlivesItsConnection(t *testing.T) {
	k, heard := newKeepsake(t, "bear"), make(chan struct{})
	k.on("GET /", func(w http.ResponseWriter, r *http.Request, n int) bool {
		if strings.HasSuffix(r.URL.Path, "/short") {
			time.Sleep(100 * time.Millisecond)
			return true
		}
		_ = http.NewResponseController(w).Flush()
		close(heard)
		<-r.Context().Done()
		return true
	})
	h := httptest.NewUnstartedServer(http.HandlerFunc(k.serve))
	h.Config.ReadHeaderTimeout = 300 * time.Millisecond
	closed := make(chan struct{}, 9)
	fresh := sync.Map{}
	h.Config.ConnState = func(c net.Conn, s http.ConnState) {
		switch s {
		case http.StateNew:
			fresh.Store(c, true)
		case http.StateActive:
			fresh.Delete(c)
		case http.StateClosed:
			if _, ok := fresh.Load(c); ok {
				closed <- struct{}{}
			}
		}
	}
	h.Start()
	defer h.Close()
	c := Dial(Server{Name: "bear", Addr: strings.TrimPrefix(h.URL, "http://")}, "me")
	defer c.Close()
	tr := c.hc.Transport.(*http.Transport)
	dial := tr.DialContext
	tr.DialContext = func(ctx context.Context, n, a string) (net.Conn, error) {
		time.Sleep(200 * time.Millisecond)
		x, err := dial(ctx, n, a)
		if err != nil {
			return nil, err
		}
		return lateConn{x}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- c.Call(ctx, 5*time.Second, "GET", "/v1/short", nil, nil) }()
	time.Sleep(250 * time.Millisecond) // it is on its way, over the only connection
	go func() { _ = c.Call(ctx, 5*time.Second, "GET", "/v1/long", nil, nil) }()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	<-heard // over the first connection, while the second one was still being made
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("no connection was left unused")
	}
	(&held{c: c, box: "bear-abcdef", id: "bear-abcdef"}).thank(ctx)
	if n := k.count("DELETE /v1/box/ID"); n != 1 {
		t.Errorf("the server heard %d goodbyes", n)
	}
}
