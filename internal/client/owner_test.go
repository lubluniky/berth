package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// ownerRT has a box with a file in it, from the end of its command until the box goes.
type ownerRT struct {
	*engine
	finish chan struct{}
	dir    string
}

func (o *ownerRT) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	if x.Args[0] == "box-tar" {
		return 0, tree.Pack(x.Stdout, o.dir, []string{"artifact"})
	}
	if x.Args[1] != "build" {
		return o.engine.Exec(ctx, id, x)
	}
	o.mu.Lock()
	gone := o.gone[id]
	o.mu.Unlock()
	_, _ = o.engine.Exec(ctx, id, x)
	select {
	case <-ctx.Done():
		return -1, ctx.Err()
	case <-gone:
		return 137, nil
	case <-o.finish:
	}
	return 0, os.WriteFile(filepath.Join(o.dir, "artifact"), []byte("built"), 0o600)
}

func (o *ownerRT) Destroy(id string, stopped func()) error {
	_ = os.Remove(filepath.Join(o.dir, "artifact"))
	return o.engine.Destroy(id, stopped)
}

var boxPrefixRe = regexp.MustCompile(`\b(m\d+)-`)

type twoClientsCase struct {
	idx     int
	name    string
	state   string
	fetched bool
	act     string
	reply   string
}

type twoClientsOutcome struct {
	id    string
	stays int
	errs  []string
	fatal string
}

// A real run --keep and a real fetch of its command, with every answer to the question
// whether the box is still there. Its former client removes it only while it is its own, and
// nobody says that it stays, or that all is well, before the server has said so.
func TestAKeptBoxAndItsTwoClients(t *testing.T) {
	impatient(t)
	patience, linkPause = 150*time.Millisecond, 10*time.Millisecond
	home := t.TempDir()
	t.Setenv("HOME", home)
	_ = os.MkdirAll(filepath.Join(home, ".cache", "berth", "boxes"), 0o700)

	const interrupt, term, good = "Ctrl-C", "SIGTERM", "the end"
	var cases []twoClientsCase
	for _, state := range []string{"it waits for cores", "it runs", "it has ended"} {
		for _, fetched := range []bool{true, false} {
			for _, act := range []string{interrupt, term, good} {
				for _, reply := range []string{"there", "denied once", "denied for good", "cut once", "cut for good", "gone"} {
					cases = append(cases, twoClientsCase{
						idx:     len(cases),
						name:    strings.Join([]string{state, map[bool]string{true: "fetched", false: "not fetched"}[fetched], act, reply}, ", "),
						state:   state,
						fetched: fetched,
						act:     act,
						reply:   reply,
					})
				}
			}
		}
	}

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	origStderr := os.Stderr
	os.Stderr = pw
	restored := false
	restore := func() {
		if !restored {
			restored = true
			os.Stderr = origStderr
			_ = pw.Close()
		}
	}
	t.Cleanup(func() {
		restore()
		_ = pr.Close()
	})
	var stderrBuf bytes.Buffer
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, _ = io.Copy(&stderrBuf, pr)
	}()

	workRoot := t.TempDir()
	results := make([]twoClientsOutcome, len(cases))
	const workers = 16
	jobs := make(chan twoClientsCase, len(cases))
	for _, tc := range cases {
		jobs <- tc
	}
	close(jobs)

	parentCtx := t.Context()
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for tc := range jobs {
				dir := filepath.Join(workRoot, fmt.Sprintf("c%d", tc.idx))
				results[tc.idx] = runTwoClients(parentCtx, dir, fmt.Sprintf("m%d", tc.idx), tc.state, tc.fetched, tc.act, tc.reply)
			}
		}()
	}
	wg.Wait()
	restore()
	<-readDone
	_ = pr.Close()

	caseSaid := make([]strings.Builder, len(cases))
	var orphanStays []string
	for _, line := range strings.Split(stderrBuf.String(), "\n") {
		if line == "" {
			continue
		}
		seen := map[int]bool{}
		for _, m := range boxPrefixRe.FindAllStringSubmatch(line, -1) {
			idx, err := strconv.Atoi(m[1][1:])
			if err == nil && idx >= 0 && idx < len(cases) && !seen[idx] {
				seen[idx] = true
				caseSaid[idx].WriteString(line)
				caseSaid[idx].WriteByte('\n')
			}
		}
		if strings.Contains(line, "The box stays") && len(seen) != 1 {
			orphanStays = append(orphanStays, line)
		}
	}
	for _, line := range orphanStays {
		t.Errorf("unattributed stderr line: %s", line)
	}

	for _, tc := range cases {
		res := results[tc.idx]
		saidText := caseSaid[tc.idx].String()
		t.Run(tc.name, func(t *testing.T) {
			for _, e := range res.errs {
				t.Error(e)
			}
			if res.fatal != "" {
				t.Fatal(res.fatal)
			}
			if n := strings.Count(saidText, "The box stays"); n != res.stays {
				t.Errorf("%d say that the box stays, instead of %d:\n%s", n, res.stays, saidText)
			}
		})
	}
}

func runTwoClients(parentCtx context.Context, rootDir, serverName, state string, fetched bool, act, reply string) (res twoClientsOutcome) {
	const interrupt, term = "Ctrl-C", "SIGTERM"
	errorf := func(format string, args ...any) {
		res.errs = append(res.errs, fmt.Sprintf(format, args...))
	}
	fatalf := func(format string, args ...any) twoClientsOutcome {
		res.fatal = fmt.Sprintf(format, args...)
		return res
	}
	mk := func(sub string) (string, error) {
		d := filepath.Join(rootDir, sub)
		return d, os.MkdirAll(d, 0o755)
	}
	rtDir, err := mk("rt")
	if err != nil {
		return fatalf("%v", err)
	}
	stateDir, err := mk("state")
	if err != nil {
		return fatalf("%v", err)
	}
	cacheDir, err := mk("cache")
	if err != nil {
		return fatalf("%v", err)
	}
	keptDir, err := mk("kept")
	if err != nil {
		return fatalf("%v", err)
	}
	dir, err := mk("work")
	if err != nil {
		return fatalf("%v", err)
	}

	ctx, cancel := context.WithTimeout(parentCtx, 10*time.Second)
	defer cancel()
	wait := func(what string, c <-chan string) (string, bool) {
		select {
		case s := <-c:
			return s, true
		case <-ctx.Done():
			res.fatal = "no " + what
			return "", false
		}
	}
	rt := &ownerRT{&engine{gone: map[string]chan struct{}{}}, make(chan struct{}), rtDir}
	a, err := agent.New(&agent.Config{Name: serverName, Class: "primary", CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, stateDir, cacheDir, []int{1, 2})
	if err != nil {
		return fatalf("%v", err)
	}
	if err = a.KeepResults(keptDir); err != nil {
		return fatalf("%v", err)
	}
	defer a.Shutdown("end")

	started, handed, release := make(chan string, 1), make(chan string, 1), make(chan struct{})
	var asked atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		who, path := r.Header.Get(api.ClientHeader), r.URL.Path
		isLog := strings.HasPrefix(path, "/v1/log/")
		if who == "me" && isLog {
			select { // the former client does not hear of the end before it acts
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		if isLog && reply == "gone" {
			rec := httptest.NewRecorder()
			a.Handler(true, nil).ServeHTTP(rec, r)
			_ = a.Close(strings.TrimPrefix(path, "/v1/log/"), "stopped", "berth stop")
			_, _ = w.Write(rec.Body.Bytes())
			return
		}
		if r.Method == "GET" && strings.HasPrefix(path, "/v1/box/") && strings.Count(path, "/") == 3 && !r.URL.Query().Has("wait") {
			if n := asked.Add(1); strings.HasSuffix(reply, "for good") || strings.HasSuffix(reply, "once") && n == 1 {
				if strings.HasPrefix(reply, "cut") {
					panic(http.ErrAbortHandler)
				}
				a.Handler(false, finalIdentifier{}).ServeHTTP(w, r)
				return
			}
		}
		a.Handler(true, nil).ServeHTTP(w, r)
		note := func(c chan string, s string) {
			select {
			case c <- s:
			default:
			}
		}
		if exec := r.URL.Query().Get("exec"); who == "me" && strings.HasSuffix(path, "/renew") && exec != "" {
			note(started, exec)
		}
		if who == "other" && strings.HasPrefix(path, "/v1/fetch/") {
			note(handed, strings.TrimPrefix(path, "/v1/fetch/"))
		}
	}))
	defer h.Close()
	defer cancel() // cancel contexts before closing server so blocked handlers return
	cfg := &Config{Client: "me", Servers: []Server{{Name: serverName, Addr: strings.TrimPrefix(h.URL, "http://")}}}

	busy := ""
	if state == "it waits for cores" {
		b, f := a.Reserve("x", api.BoxRequest{RequestID: "busy", Agent: "x", CPU: 2, MemMB: 512, DiskGB: 1, Image: "base", Foreign: new(bool)})
		if f != nil {
			return fatalf("%v", f)
		}
		if _, f = a.Wait(ctx, b.ID, time.Second); f != nil {
			return fatalf("%v", f)
		}
		if _, f = a.Start(b.ID, api.ExecRequest{Command: "long", TimeoutS: 60}); f != nil {
			return fatalf("%v", f)
		}
		busy = b.ID
	}
	o := small(5 * time.Second)
	o.As, o.Command, o.Timeout, o.Boat, o.Keep, o.Hold = "x", "build", time.Minute, "never", true, time.Hour
	o.Collect, o.Out = []string{"artifact"}, dir+"/old"
	begun := func() bool {
		for _, c := range rt.began() {
			if c == "build" {
				return true
			}
		}
		return false
	}

	type end struct {
		code int
		out  outcome
		err  error
	}
	run := func(ctx context.Context, name string, f func(context.Context) error) (chan end, error) {
		rf := &ResultFile{Path: dir + "/" + name + ".json"}
		ctx, err := rf.Open(ctx)
		if err != nil {
			return nil, err
		}
		c := make(chan end, 1)
		go func() {
			err := rf.Close(f(ctx))
			e := end{err: err}
			e.code, _ = codeOf(err)
			b, _ := os.ReadFile(rf.Path)
			_ = json.Unmarshal(b, &e.out)
			c <- e
		}()
		return c, nil
	}
	var former, latter end
	var id string
	var there bool
	mine, ctrl := context.WithCancelCause(ctx)
	defer ctrl(nil)
	first, err := run(mine, "old", func(ctx context.Context) error { return Run(ctx, cfg, o) })
	if err != nil {
		return fatalf("%v", err)
	}
	var ok bool
	if id, ok = wait("start", started); !ok {
		return res
	}
	res.id = id
	for state != "it waits for cores" && !begun() && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if state == "it waits for cores" && begun() {
		return fatalf("it does not wait")
	}
	second := make(chan end, 1)
	if fetched {
		other := Dial(cfg.Servers[0], "other")
		defer other.Close()
		second, err = run(ctx, "new", func(ctx context.Context) error { return Fetch(ctx, other, id, dir+"/out", DefaultPull) })
		if err != nil {
			return fatalf("%v", err)
		}
		if _, ok = wait("handover", handed); !ok {
			return res
		}
	}
	over := false
	finish := func() {
		if !over {
			over = true
			if busy != "" {
				a.Close(busy, "stopped", "berth stop")
			}
			close(rt.finish)
			if fetched {
				latter = <-second
			}
		}
	}
	if state == "it has ended" {
		finish()
		for !fetched && ctx.Err() == nil {
			if _, err := os.Stat(rt.dir + "/artifact"); err == nil && a.Status().Boxes[0].State == "idle" {
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
	switch act {
	case interrupt:
		ctrl(Told{os.Interrupt})
		former = <-first
	case term:
		ctrl(Told{syscall.SIGTERM})
		former = <-first
	default:
		close(release)
		finish()
		former = <-first
	}
	if act != "the end" && !(fetched && reply == "gone" && over) {
		alone := !fetched && act == interrupt
		if left := len(a.Status().Boxes) - map[bool]int{true: 1}[busy != "" && !over]; (left == 0) != alone {
			errorf("after the former client went there are %d boxes", left)
		}
	}
	finish()
	there = strings.Contains(boxesOf(a), id)

	good := map[string]int{"there": 0, "denied once": 0, "cut once": 0}
	want, known := good[reply]
	if !known {
		want = 125
	}
	stays := 0
	if fetched {
		if latter.code != want || (latter.out.Result == "ok") != (want == 0) || latter.out.Fetchable != strings.HasSuffix(reply, "for good") {
			errorf("the new client: exit %d, %s/%d, fetchable %v: %v", latter.code, latter.out.Result, latter.out.ExitCode, latter.out.Fetchable, latter.err)
		}
		if strings.HasSuffix(reply, "for good") && !strings.Contains(latter.out.Reason, "berth fetch "+id) {
			errorf("the new client is not told what to do: %v", latter.err)
		}
		if want == 0 {
			stays++
		}
	}
	switch {
	case act == interrupt:
		want = 130
	case act == term && fetched && !(reply == "gone" && state == "it has ended"):
		want = 125 // it was taken over
	case act == term:
		want = 143
	case want == 0:
		stays++
	}
	res.stays = stays
	if former.code != want {
		errorf("the former client: exit %d instead of %d: %v", former.code, want, former.err)
	}
	if left := !(reply == "gone" && (fetched || act == "the end")) && (fetched || act != interrupt); there != left {
		errorf("the box is there: %v", there)
	}
	if there {
		dropped := state == "it waits for cores" && !fetched && act == term
		for _, err := os.Stat(rt.dir + "/artifact"); err != nil && !dropped; _, err = os.Stat(rt.dir + "/artifact") {
			if ctx.Err() != nil {
				return fatalf("its file is gone")
			}
			time.Sleep(time.Millisecond) // the command goes on without its client
		}
		if f := a.Drop(id, "", "stopped", "berth stop"); f != nil || strings.Contains(boxesOf(a), id) {
			errorf("berth stop: %v", f)
		}
	}
	return res
}

func boxesOf(a *agent.Agent) string {
	var l []string
	for _, b := range a.Status().Boxes {
		l = append(l, b.ID)
	}
	return strings.Join(l, " ")
}

// The command has ended and its client knows it, but not yet whether the box is still there or
// not all of its files. A signal now ends the client and never the box: that was asked for.
func TestASignalAfterTheEnd(t *testing.T) {
	impatient(t)
	for _, who := range []string{"run", "run, older server", "fetch"} {
		for _, at := range []string{"GET /v1/box/ID", "GET /v1/box/ID/tree"} {
			for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
				if who == "fetch" && at != "GET /v1/box/ID" {
					continue // it leaves the files in the box
				}
				t.Run(strings.Join([]string{who, at, sig.String()}, ", "), func(t *testing.T) {
					ctx, cancel := context.WithCancelCause(t.Context())
					defer cancel(nil)
					k := newKeepsake(t, "aa")
					k.old = who == "run, older server"
					k.answer = func(w http.ResponseWriter, r *http.Request, _ int) bool {
						what := r.Method + " " + strings.ReplaceAll(r.URL.Path, "aa-abcdef", "ID")
						if what == "POST /v1/fetch/ID" {
							_ = json.NewEncoder(w).Encode(api.Fetched{ID: "aa-abcdef", Live: true, Keep: true})
							return true
						}
						if what != at || r.URL.Query().Has("wait") {
							return false
						}
						cancel(Told{sig})
						return refuse(w, "denied")
					}
					var code int
					var text string
					out := said(t, func() { code, text = keptOn(ctx, t, k, who == "fetch", true) })
					want := 130
					if sig == syscall.SIGTERM && !k.old {
						want = 143
					}
					if code != want || !strings.Contains(text, "berth fetch aa-abcdef") {
						t.Errorf("exit %d instead of %d: %s", code, want, text)
					}
					if strings.Contains(out+text, "still there:") || strings.Contains(out, "The box stays") {
						t.Errorf("nobody knows that: %s\n%s", text, out)
					}
					if n := k.count("DELETE /v1/box/ID"); n != 0 {
						t.Errorf("%d times it removed the box", n)
					}
				})
			}
		}
	}
}

// Without --collect the exit code of the command is all that was asked for, so it is given
// even if the box is gone. That the box stays is not said.
func TestAKeptBoxIsGoneAndNoFilesWereAskedFor(t *testing.T) {
	impatient(t)
	for _, fetch := range []bool{false, true} {
		k := newKeepsake(t, "aa")
		k.answer = func(w http.ResponseWriter, r *http.Request, _ int) bool {
			switch what := r.Method + " " + r.URL.Path; {
			case what == "POST /v1/fetch/aa-abcdef":
				_ = json.NewEncoder(w).Encode(api.Fetched{ID: "aa-abcdef", Live: true, Keep: true})
				return true
			case what == "GET /v1/box/aa-abcdef" && !r.URL.Query().Has("wait"):
				return refuse(w, "not-found")
			}
			return false
		}
		var code int
		out := said(t, func() { code, _ = keptOn(t.Context(), t, k, fetch, false) })
		if code != 0 || strings.Contains(out, "The box stays") || !strings.Contains(out, "aa-abcdef is gone, and its files with it") {
			t.Errorf("fetch %v: exit %d\n%s", fetch, code, out)
		}
		if n := k.count("DELETE /v1/box/ID"); n != 0 {
			t.Errorf("fetch %v: removed the box %d times", fetch, n)
		}
	}
}

func keptOn(ctx context.Context, t *testing.T, k *keepsake, fetch, collect bool) (int, string) {
	if fetch {
		return codeOf(Fetch(ctx, Dial(k.Server, "me"), "aa-abcdef", t.TempDir(), DefaultPull))
	}
	o := small(5 * time.Second)
	o.As, o.Command, o.Timeout, o.Boat, o.Keep, o.Hold = "x", "build", time.Minute, "never", true, time.Hour
	if o.Out = t.TempDir(); collect {
		o.Collect = []string{"artifact"}
	}
	return codeOf(Run(ctx, &Config{Client: "me", Servers: []Server{k.Server}}, o))
}

// The Ctrl-C of a berth exec whose command somebody has fetched ends nothing, and says so.
func TestCtrlCOfAnExecThatWasFetched(t *testing.T) {
	impatient(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	k := newKeepsake(t, "aa")
	k.answer = func(w http.ResponseWriter, r *http.Request, _ int) bool {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/log/aa-abcdef":
			cancel(Told{os.Interrupt})
			<-r.Context().Done()
			return true
		case "DELETE /v1/box/aa-abcdef/exec/aa-abcdef":
			return refuse(w, "taken")
		}
		return false
	}
	if code, text := execOn(ctx, t, k); code != 125 || !strings.Contains(text, "taken over") {
		t.Errorf("exit %d: %s", code, text)
	}
}

// stands must keep retrying temporary failures until patience expires, not give up after the first retry.
func TestStandsRetriesWithinPatience(t *testing.T) {
	impatient(t)
	for _, fetch := range []bool{false, true} {
		for _, mode := range []string{"denied", "cut"} {
			t.Run(fmt.Sprintf("fetch=%v,%s", fetch, mode), func(t *testing.T) {
				patience, linkPause = 2*time.Second, 5*time.Millisecond
				k := newKeepsake(t, "aa")
				var checks atomic.Int32
				k.answer = func(w http.ResponseWriter, r *http.Request, _ int) bool {
					// Keep every request off the idle keep-alive pool so net/http does not
					// silently retry a cut GET inside one Conn.Call.
					w.Header().Set("Connection", "close")
					switch what := r.Method + " " + r.URL.Path; {
					case what == "POST /v1/fetch/aa-abcdef":
						_ = json.NewEncoder(w).Encode(api.Fetched{ID: "aa-abcdef", Live: true, Keep: true})
						return true
					case what == "GET /v1/box/aa-abcdef" && !r.URL.Query().Has("wait"):
						if checks.Add(1) <= 2 {
							if mode == "cut" {
								panic(http.ErrAbortHandler)
							}
							return refuse(w, "denied")
						}
					}
					return false
				}
				var code int
				var text string
				out := said(t, func() { code, text = keptOn(t.Context(), t, k, fetch, false) })
				if code != 0 || !strings.Contains(out, "The box stays") {
					t.Errorf("exit %d (%s), want 0 and 'The box stays':\n%s", code, text, out)
				}
				if got := checks.Load(); got != 3 {
					t.Errorf("checked %d times, want 3", got)
				}
			})
		}
	}
	t.Run("gives up after patience", func(t *testing.T) {
		patience, linkPause = 40*time.Millisecond, 5*time.Millisecond
		k := newKeepsake(t, "aa")
		var checks atomic.Int32
		k.answer = func(w http.ResponseWriter, r *http.Request, _ int) bool {
			if r.Method == "GET" && r.URL.Path == "/v1/box/aa-abcdef" && !r.URL.Query().Has("wait") {
				checks.Add(1)
				return refuse(w, "denied")
			}
			return false
		}
		var code int
		var text string
		out := said(t, func() { code, text = keptOn(t.Context(), t, k, false, false) })
		if code != 125 || !strings.Contains(text, "berth fetch aa-abcdef") || strings.Contains(out, "The box stays") {
			t.Errorf("exit %d (%s):\n%s", code, text, out)
		}
		if got := checks.Load(); got < 2 {
			t.Errorf("checked only %d time(s)", got)
		}
	})
}
