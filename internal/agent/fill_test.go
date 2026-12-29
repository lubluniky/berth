package agent

import (
	"context"
	"io"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// scriptRT runs nothing: a command goes on until its channel is closed or it is cancelled.
type scriptRT struct {
	*fakeRT
	hold  map[string]chan struct{}
	calls chan []string
	cache string
}

func (s *scriptRT) CacheDir(key string) string { return filepath.Join(s.cache, key) }

func (s *scriptRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	s.calls <- e.Args
	if e.Stdin != nil {
		if b, _ := io.ReadAll(e.Stdin); e.Stdout != nil {
			_, _ = e.Stdout.Write([]byte(strings.Repeat("1", strings.Count(string(b), "\n"))))
		}
	}
	if c := s.hold[e.Args[len(e.Args)-1]]; c != nil {
		select {
		case <-c:
		case <-ctx.Done():
			return -1, ctx.Err()
		}
	}
	return s.code, nil
}

func filled(t *testing.T) (*Agent, *scriptRT, *clock, string) {
	t.Helper()
	rt := &scriptRT{newRT(), map[string]chan struct{}{"test": make(chan struct{}), "step": make(chan struct{})}, make(chan []string, 100), ""}
	a, _, c := setup(t, rt.fakeRT)
	a.RT = rt
	q := req("r", 2, 1024)
	q.Keep, q.HoldS, q.Choice = true, 3600, &api.Choice{Exclude: []string{"conf/local.txt"}, Allow: []string{"testdata/key.pem"}}
	b, f := a.Reserve("desk", q)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	return a, rt, c, b.ID
}

func until(t *testing.T, a *Agent, what string, ok func() bool) {
	t.Helper()
	for range 1000 {
		a.mu.Lock()
		is := ok()
		a.mu.Unlock()
		if is {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(what)
}

// A tree can be sent while a command runs, and the command does not notice.
func TestAStepOfOursGoesBesideACommand(t *testing.T) {
	a, rt, c, id := filled(t)
	eid, f := a.Start(id, api.ExecRequest{RequestID: "1", Command: "test"})
	if f != nil {
		t.Fatal(f)
	}
	if _, f = a.Start(id, api.ExecRequest{RequestID: "2", Command: "step", Prep: true}); f != nil {
		t.Fatalf("refused beside a command: %v", f)
	}
	if _, f = a.Start(id, api.ExecRequest{RequestID: "3", Command: "step", Prep: true}); f == nil || f.Code != "busy" {
		t.Errorf("two steps share one log: %v", f)
	}
	if _, f = a.Start(id, api.ExecRequest{RequestID: "4", Command: "test"}); f == nil || f.Code != "busy" {
		t.Errorf("a second command: %v", f)
	}
	b := a.boxes[id]
	if _, last := a.Log(id, false); last != eid {
		t.Errorf("berth logs shows %s instead of the command", last)
	}
	left := b.expires.Sub(c.now())
	close(rt.hold["step"])
	until(t, a, "the step never ended", func() bool { return b.prep == nil })
	if b.cur == nil || b.State != "running" || b.StartedMS == 0 || b.Command != "test" || b.expires.Sub(c.now()) != left || left > lease {
		t.Errorf("the end of the step changed the command: %+v", b.Box)
	}
	close(rt.hold["test"])
	until(t, a, "the command never ended", func() bool { return b.cur == nil })
	if b.State != "idle" || b.StartedMS != 0 || len(a.history) != 1 || rt.kills != 0 {
		t.Errorf("%+v, %d in the history, %d kills", b.Box, len(a.history), rt.kills)
	}
}

// A command may start before a step has ended, and a step that is cut does not take the
// command with it.
func TestACommandDoesNotWaitForAStep(t *testing.T) {
	a, rt, _, id := filled(t)
	b := a.boxes[id]
	if _, f := a.Start(id, api.ExecRequest{RequestID: "1", Command: "step", Prep: true, TimeoutS: 1}); f != nil {
		t.Fatal(f)
	}
	if b.State != "running" {
		t.Errorf("%s while the box is being filled", b.State)
	}
	if _, f := a.Start(id, api.ExecRequest{RequestID: "2", Command: "test"}); f != nil {
		t.Fatal(f)
	}
	until(t, a, "the step went on", func() bool { return b.prep == nil })
	if rt.kills != 0 || b.cur == nil || b.cur.stop != "" {
		t.Error("the command was hit")
	}
	if _, f := a.Start(id, api.ExecRequest{RequestID: "3", Command: "step", Prep: true}); f != nil {
		t.Fatal(f)
	}
	if f := a.Close(id, "stopped", ""); f != nil { // both end with the box
		t.Fatal(f)
	}
}

func TestPiecesOverHTTP(t *testing.T) {
	a, rt, _, id := filled(t)
	h := a.Handler(true, nil)
	ask := func(method, path, body string) (int, string) {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}
	next := func() []string {
		t.Helper()
		select {
		case c := <-rt.calls:
			return c
		case <-time.After(3 * time.Second):
			t.Fatal("nothing was started in the box")
			return nil
		}
	}
	for len(rt.calls) > 0 {
		next()
	}
	if _, f := a.Start(id, api.ExecRequest{RequestID: "1", Command: "test"}); f != nil {
		t.Fatal(f)
	}
	next() // both go beside the command
	if code, s := ask("POST", "/v1/box/"+id+"/pieces", "a\nb\n"); code != 200 || !strings.Contains(s, `"have":"11"`) {
		t.Errorf("%d %s", code, s)
	}
	if got := next(); got[0] != "box-have" {
		t.Errorf("%q", got)
	}
	if code, s := ask("PUT", "/v1/box/"+id+"/pieces?clean=1", "archive"); code != 200 {
		t.Errorf("%d %s", code, s)
	}
	if first, then := next(), next(); first[0] != "box-clean" || then[0] != "box-lay" || then[1] != "/work" {
		t.Errorf("%q, %q", first, then)
	}
	// A box that does not have the cache of the project: the agent looks there itself.
	key := strings.Repeat("a", 32)
	rt.cache = t.TempDir()
	sum := strings.Repeat("b", 64)
	store := filepath.Join(rt.cache, key, tree.StorePath)
	_ = os.MkdirAll(store, 0o755)
	_ = os.WriteFile(filepath.Join(store, sum), []byte("x"), 0o644)
	if code, s := ask("POST", "/v1/box/"+id+"/pieces?store="+key, sum+"\n"+strings.Repeat("c", 64)+"\n"); code != 200 || !strings.Contains(s, `"have":"10"`) {
		t.Errorf("%d %s", code, s)
	}
	if code, s := ask("PUT", "/v1/box/"+id+"/pieces?clean=0&store="+key, "no archive"); code != 200 {
		t.Errorf("%d %s", code, s) // the box of this test takes anything
	}
	if got := next(); got[0] != "box-untar" || len(rt.calls) > 0 {
		t.Errorf("%q", got)
	}
	for _, k := range []string{"../../etc", "a", key + "/.."} {
		if code, _ := ask("POST", "/v1/box/"+id+"/pieces?store="+url.QueryEscape(k), ""); code != 400 {
			t.Errorf("%s: %d", k, code)
		}
	}
	if code, _ := ask("PUT", "/v1/box/t-zzzzzz/pieces", ""); code != 404 {
		t.Errorf("%d for a box that is gone", code)
	}
	// What was left out is told to who asks for the box, and to nobody else.
	if _, s := ask("GET", "/v1/box/"+id, ""); !strings.Contains(s, "conf/local.txt") || !strings.Contains(s, "testdata/key.pem") || !strings.Contains(s, `"id":"`+id+`"`) {
		t.Errorf("%s", s)
	}
	if _, s := ask("GET", "/v1/status", ""); strings.Contains(s, "local.txt") || strings.Contains(s, "key.pem") {
		t.Errorf("the status names files that were left out: %s", s)
	}
}

// Two trees at once would leave a mixture of both in the box.
func TestOneTreeAtATime(t *testing.T) {
	a, rt, _, id := filled(t)
	rt.hold["/work"] = make(chan struct{}) // box-clean and box-lay go on until it closes
	h := a.Handler(true, nil)
	codes := make(chan int, 2)
	push := func(ctx context.Context, path string) {
		r := httptest.NewRequestWithContext(ctx, "PUT", "/v1/box/"+id+path, strings.NewReader("archive"))
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		codes <- w.Code
	}
	for len(rt.calls) > 0 {
		<-rt.calls
	}
	go push(context.Background(), "/pieces")
	if got := <-rt.calls; got[0] != "box-lay" {
		t.Fatalf("%q", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go push(ctx, "/tree?clean=1")
	select {
	case got := <-rt.calls:
		t.Fatalf("%q beside the first tree", got)
	case <-time.After(200 * time.Millisecond):
	}
	cancel() // who gives up leaves the queue
	if c := <-codes; c == 200 {
		t.Error("a tree that never came was accepted")
	}
	go push(context.Background(), "/tree?clean=1")
	time.Sleep(50 * time.Millisecond)
	close(rt.hold["/work"])
	if one, two := <-codes, <-codes; one != 200 || two != 200 {
		t.Errorf("%d, %d", one, two)
	}
	if first, then := <-rt.calls, <-rt.calls; first[0] != "box-clean" || then[0] != "box-untar" {
		t.Errorf("%q, %q", first, then)
	}
	// A box that goes away lets nobody wait.
	rt.hold["/work"] = make(chan struct{})
	go push(context.Background(), "/pieces")
	<-rt.calls
	go push(context.Background(), "/pieces")
	time.Sleep(50 * time.Millisecond)
	closed := make(chan struct{})
	go func() { a.Close(id, "stopped", ""); close(closed) }()
	select {
	case c := <-codes:
		if c == 200 {
			t.Error("200 from a box that is gone")
		}
	case <-time.After(3 * time.Second):
		t.Error("still waiting for a box that is gone")
	}
	close(rt.hold["/work"])
	for range 2 {
		select {
		case <-closed:
			closed = nil
		case <-codes:
		case <-time.After(5 * time.Second):
			t.Fatal("the box does not go away, or somebody still waits for it")
		}
	}
	gone(t, a, id) // it writes in the directory of the test until then
}

func TestExcludeIsAdded(t *testing.T) {
	a, _, _, id := filled(t)
	if f := a.exclude(id, "", []string{"b", "conf/local.txt"}); f != nil {
		t.Fatal(f)
	}
	if c := a.choice(id); strings.Join(c.Exclude, " ") != "b conf/local.txt" || len(c.Allow) != 1 {
		t.Errorf("%+v", c)
	}
	if f := a.exclude("t-zzzzzz", "", nil); f == nil || f.Code != "not-found" {
		t.Error(f)
	}
}
