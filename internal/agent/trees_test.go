package agent

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// treesTest is an agent with a store, and boxes of both kinds.
type treesTest struct {
	t         *testing.T
	a         *Agent
	h         *fakeHost
	rt        *scriptRT
	dir       string
	n         int
	key       string
	ours      string // a box whose code is vouched for
	from      string // the machine that asks
	tailscale string // what Tailscale says; "" is ssh
}

func newTreesTest(t *testing.T) *treesTest {
	t.Helper()
	rt := &scriptRT{newRT(), map[string]chan struct{}{}, make(chan []string, 1000), t.TempDir()}
	a, h, _ := setup(t, rt.fakeRT)
	a.RT = rt
	s := &treesTest{t: t, a: a, h: h, rt: rt, dir: filepath.Join(t.TempDir(), "trees"), key: strings.Repeat("a", 32), from: "desk"}
	if err := a.KeepTrees(s.dir); err != nil {
		t.Fatal(err)
	}
	s.ours = s.box(func(*api.BoxRequest) {})
	return s
}

func (s *treesTest) box(change func(q *api.BoxRequest)) string {
	s.t.Helper()
	s.n++
	q := req(fmt.Sprint("r", s.n), 1, 512)
	q.DiskGB, q.CacheKey = 1, strings.Repeat("c", 32)
	change(&q)
	b, f := s.a.Reserve("desk", q)
	if f != nil {
		s.t.Fatal(f)
	}
	ready(s.t, s.a, b.ID)
	return b.ID
}

func (s *treesTest) ask(ctx context.Context, method, path string, body io.Reader) (int, string) {
	r := httptest.NewRequestWithContext(ctx, method, path, body)
	r.Host = "t"
	r.Header.Set(api.Header, "1")
	if s.from != "" {
		r.Header.Set(api.ClientHeader, s.from)
	}
	w, h := httptest.NewRecorder(), s.a.Handler(true, nil)
	if s.tailscale != "" {
		h = s.a.Handler(false, fakeID{r.RemoteAddr: s.tailscale})
	}
	h.ServeHTTP(w, r)
	return w.Code, w.Body.String()
}

func (s *treesTest) q(box string) string { return "?box=" + box + "&key=" + s.key }

func line(c string) string { return fmt.Sprintf("%x %d\n", sha256.Sum256([]byte(c)), len(c)) }

// have asks for contents and gives the ones and zeros, or the code of the refusal.
func (s *treesTest) have(box string, l ...string) string {
	s.t.Helper()
	var b strings.Builder
	for _, c := range l {
		b.WriteString(line(c))
	}
	_, out := s.ask(s.t.Context(), "POST", "/v1/trees/ask"+s.q(box), strings.NewReader(b.String()))
	var p api.Pieces
	var f api.Fail
	_ = json.Unmarshal([]byte(out), &p)
	_ = json.Unmarshal([]byte(out), &f)
	return p.Have + f.Code
}

func poured(l ...string) *bytes.Buffer {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	for _, c := range l {
		_, _ = io.WriteString(z, line(c)+c)
	}
	z.Close()
	return &b
}

func (s *treesTest) take(box string, l ...string) int {
	s.t.Helper()
	code, _ := s.ask(s.t.Context(), "PUT", "/v1/trees"+s.q(box), poured(l...))
	return code
}

// The box decides where its tree comes from, whatever its client says.
func TestTheBoxDecidesOnTheShelf(t *testing.T) {
	s := newTreesTest(t)
	yes := true
	for name, id := range map[string]string{
		"--no-cache":        s.box(func(q *api.BoxRequest) { q.CacheKey, q.Foreign = "", &yes }),
		"--clone":           s.box(func(q *api.BoxRequest) { q.Foreign = &yes }),
		"no word about it":  s.box(func(q *api.BoxRequest) { q.Foreign = nil }),
		"no cache, trusted": s.box(func(q *api.BoxRequest) { q.CacheKey = "" }),
	} {
		mine, theirs := "ours for "+name, "theirs for "+name
		if c := s.take(s.ours, mine); c != 200 {
			t.Fatal(c)
		}
		if c := s.take(id, theirs); c != 200 {
			t.Fatal(c)
		}
		if got := s.have(id, mine, theirs); got != "01" {
			t.Errorf("%s: a box of others has %s", name, got)
		}
		if got := s.have(s.ours, mine, theirs); got != "10" {
			t.Errorf("%s: what everybody shares is %s", name, got)
		}
		was := s.key
		s.key = strings.Repeat("b", 32)
		if got := s.have(id, mine, theirs); got != "00" {
			t.Errorf("%s: another project has %s", name, got)
		}
		s.key = was
		s.a.Close(id, "stopped", "")
	}
	if n, _ := filepath.Glob(filepath.Join(s.dir, "shelf-*")); len(n) != 1 {
		t.Errorf("%q", n)
	}
}

// Clients from before the store still get what is in the cache of the project, and see nothing
// of the store; nor does what they send get there.
func TestOlderClientsDoNotMeetTheStore(t *testing.T) {
	s := newTreesTest(t)
	yes := true
	id := s.box(func(q *api.BoxRequest) { q.CacheKey, q.Foreign = "", &yes })
	if s.take(s.ours, "ours") != 200 || s.take(id, "theirs") != 200 {
		t.Fatal("not taken")
	}
	sums := strings.Fields(line("ours"))[0] + "\n" + strings.Fields(line("theirs"))[0] + "\n"
	if code, out := s.ask(t.Context(), "POST", "/v1/box/"+id+"/pieces?store="+s.key, strings.NewReader(sums)); code != 200 || !strings.Contains(out, `"00"`) {
		t.Error(code, out)
	}
	before, _ := s.a.trees.store.Used()
	for _, q := range []string{"/pieces?store=" + s.key, "/pieces", "/tree"} {
		if code, out := s.ask(t.Context(), "PUT", "/v1/box/"+id+q, poured("x")); code != 200 {
			t.Error(q, code, out)
		}
	}
	if after, _ := s.a.trees.store.Used(); after != before {
		t.Error("the store has grown")
	}
}

func (s *treesTest) offers() bool {
	_, out := s.ask(s.t.Context(), "GET", "/v1/status", nil)
	var st api.ServerStatus
	if err := json.Unmarshal([]byte(out), &st); err != nil {
		s.t.Fatal(err)
	}
	return slices.Contains(st.Features, api.Trees)
}

func TestTreesAreTurnedOff(t *testing.T) {
	s := newTreesTest(t)
	if s.take(s.ours, "one") != 200 || !s.offers() {
		t.Fatal("it does not work at all")
	}
	off := treesOffPath(s.a.Dir)
	if err := os.WriteFile(off, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if s.offers() {
		t.Error("the agent still offers it")
	}
	if got := s.have(s.ours, "one"); got != "unsupported" {
		t.Error("asked:", got)
	}
	for _, path := range []string{"/v1/trees" + s.q(s.ours), "/v1/box/" + s.ours + "/pieces?trees=" + s.key} {
		if _, out := s.ask(t.Context(), "PUT", path, poured("two")); !strings.Contains(out, "unsupported") {
			t.Error(path, out)
		}
	}
	os.Remove(off)
	if got := s.have(s.ours, "one", "two"); got != "10" || !s.offers() {
		t.Error("on again:", got)
	}
}

// Where memory is short, or services wait, trees come as they did before.
func TestTheStoreStandsBack(t *testing.T) {
	s := newTreesTest(t)
	s.take(s.ours, "one")
	s.h.has(5000, 1000)
	if got := s.have(s.ours, "one"); got != "1" {
		t.Error(got, "with memory left")
	}
	s.h.has(1200, 1000)
	if got := s.have(s.ours, "one"); got != "unsupported" || s.take(s.ours, "two") == 200 {
		t.Error(got, "with hardly any memory left")
	}
	s.h.has(5000, 1000)
	s.a.mu.Lock()
	s.a.strain = "its services wait for disk 40% of the time"
	s.a.mu.Unlock()
	if got := s.have(s.ours, "one"); got != "unsupported" || s.take(s.ours, "two") == 200 {
		t.Error(got, "while services wait")
	}
	s.a.mu.Lock()
	s.a.strain = ""
	s.a.mu.Unlock()
	if got := s.have(s.ours, "one", "two"); got != "10" {
		t.Error(got)
	}
}

// So many trees at a time and no more: each takes memory of the agent.
func TestTurnsForTrees(t *testing.T) {
	for class, want := range map[string][2]int{"primary": {16, 8}, "guest": {2, 1}} {
		a := &Agent{Cfg: &Config{Class: class, DiskGB: 100}}
		if err := a.KeepTrees(t.TempDir()); err != nil || cap(a.trees.takes) != want[0] || cap(a.trees.fills) != want[1] {
			t.Error(class, cap(a.trees.takes), cap(a.trees.fills), err)
		}
	}
	old := takePatience
	takePatience = 50 * time.Millisecond
	defer func() { takePatience = old }()
	s := newTreesTest(t)
	s.a.trees.takes, s.a.trees.fills = make(chan struct{}, 1), make(chan struct{}, 1)
	pr, pw := io.Pipe()
	first := make(chan int)
	go func() {
		c, _ := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours), pr)
		first <- c
	}()
	b := poured("slow").Bytes()
	_, _ = pw.Write(b[:20])
	if _, out := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours), poured("two")); !strings.Contains(out, "unsupported") {
		t.Error("a second one beside it:", out)
	}
	_, _ = pw.Write(b[20:])
	pw.Close()
	if c := <-first; c != 200 || s.take(s.ours, "three") != 200 {
		t.Error("the turn was not given back:", c)
	}
	// Who makes a tree waits for its turn, and its tree still comes.
	s.a.trees.fills <- struct{}{}
	go func() {
		c, _ := s.ask(t.Context(), "PUT", "/v1/box/"+s.ours+"/pieces?trees="+s.key, poured("x"))
		first <- c
	}()
	select {
	case <-first:
		t.Fatal("two trees at once")
	case <-time.After(100 * time.Millisecond):
	}
	<-s.a.trees.fills
	if c := <-first; c != 200 { // the box of this test takes anything
		t.Error(c)
	}
}

// deadline is a connection that tells when the agent gives up reading.
type deadline struct {
	*httptest.ResponseRecorder
	cut chan struct{}
	one sync.Once
}

func (d *deadline) SetReadDeadline(time.Time) error { d.one.Do(func() { close(d.cut) }); return nil }

type readFunc func(p []byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

// Who brings pieces slowly is let go on, and who falls silent is not.
func TestSlowIsNotSilent(t *testing.T) {
	old := takeSilence
	defer func() { takeSilence = old }()
	s := newTreesTest(t)
	put := func(body func(cut chan struct{}) io.Reader) (*deadline, time.Duration) {
		w := &deadline{ResponseRecorder: httptest.NewRecorder(), cut: make(chan struct{})}
		r := httptest.NewRequestWithContext(t.Context(), "PUT", "/v1/trees"+s.q(s.ours), body(w.cut))
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		at := time.Now()
		s.a.Handler(true, nil).ServeHTTP(w, r)
		return w, time.Since(at)
	}
	b := poured("slow").Bytes()
	takeSilence = 2 * time.Second // a step is many times shorter, so a busy machine does not matter
	w, took := put(func(cut chan struct{}) io.Reader {
		in := bytes.NewReader(b)
		return readFunc(func(p []byte) (int, error) {
			select {
			case <-cut:
				return 0, errors.New("i/o timeout")
			case <-time.After(takeSilence * 3 / 2 / time.Duration(len(b))):
			}
			return in.Read(p[:1])
		})
	})
	if w.Code != 200 || took < takeSilence || s.have(s.ours, "slow") != "1" {
		t.Errorf("a slow one after %s: %d %s", took, w.Code, w.Body)
	}
	takeSilence = 50 * time.Millisecond
	w, _ = put(func(cut chan struct{}) io.Reader {
		return readFunc(func([]byte) (int, error) {
			select {
			case <-cut:
			case <-time.After(20 * time.Second):
				t.Error("nobody stops it")
			}
			return 0, errors.New("i/o timeout")
		})
	})
	if w.Code == 200 || len(s.a.trees.takes) != 0 {
		t.Errorf("a silent one: %d %s, %d are at work", w.Code, w.Body, len(s.a.trees.takes))
	}
}

// What travels before the tree is counted for the box all the same.
func TestPiecesAreCounted(t *testing.T) {
	s := newTreesTest(t)
	b := poured(strings.Repeat("abc", 1000), "x")
	n := int64(b.Len())
	if code, out := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours), b); code != 200 {
		t.Fatal(out)
	}
	s.a.mu.Lock()
	w := s.a.boxes[s.ours].tally.next
	s.a.mu.Unlock()
	if w.SendBytes != n || w.SendFromMS == 0 {
		t.Errorf("%+v instead of %d bytes", w, n)
	}
}

// A replacement of the agent does not wait for a slow sender, who comes again.
func TestASendingHoldsUpNoReplacement(t *testing.T) {
	s := newTreesTest(t)
	pr, pw := io.Pipe()
	done := make(chan struct{})
	go func() { s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours), pr); close(done) }()
	_, _ = pw.Write(poured("x").Bytes()[:5])
	if !s.a.gate.close(50*time.Millisecond, 2*time.Second) {
		t.Error("the agent never came to rest")
	}
	s.a.gate.open()
	pw.Close()
	<-done
}

func TestTreesOfWrongBoxes(t *testing.T) {
	s := newTreesTest(t)
	if got := s.have("t-zzzzzz", "x"); got != "not-found" {
		t.Error(got)
	}
	for _, k := range []string{"", "../../../etc", strings.Repeat("a", 31) + "/"} {
		s.key = k
		if got := s.have(s.ours, "x"); got != "bad-request" && got != "" {
			t.Errorf("%q: %s", k, got)
		}
	}
	if ents, _ := os.ReadDir(s.dir); len(ents) != 0 {
		t.Error("something was made:", ents)
	}
}

// The box sees no more than an archive that ends in the middle. The client hears why.
func TestWhyATreeCouldNotBeMade(t *testing.T) {
	s := newTreesTest(t)
	s.rt.mu.Lock()
	s.rt.code = 1
	s.rt.mu.Unlock()
	for _, c := range []struct{ how, says string }{{"pieces?trees=" + s.key, "gzip: invalid header"}, {"tree", "exit 1"}} {
		code, out := s.ask(t.Context(), "PUT", "/v1/box/"+s.ours+"/"+c.how, strings.NewReader("this is no archive at all"))
		if code == http.StatusOK || !strings.Contains(out, c.says) || strings.Contains(out, "nil") {
			t.Errorf("%s: %d %s", c.how, code, out)
		}
	}
}

// A server on which the store cannot be opened does everything as before.
func TestAnAgentWithoutAStore(t *testing.T) {
	s := newTreesTest(t)
	s.a.trees = nil
	file := filepath.Join(t.TempDir(), "file")
	_ = os.WriteFile(file, nil, 0o600)
	if err := s.a.KeepTrees(file); err == nil || s.a.trees != nil || s.offers() {
		t.Error("a store in a file:", err)
	}
	if got := s.have(s.ours, "x"); got != "unsupported" {
		t.Error(got)
	}
	if code, out := s.ask(t.Context(), "PUT", "/v1/box/"+s.ours+"/tree", poured("x")); code != http.StatusOK {
		t.Error(out)
	}
}

// The store and the caches share what the caches had alone, and a project keeps its size.
func TestTheStoreTakesRoomFromTheCaches(t *testing.T) {
	for _, c := range []struct {
		class                string
		disk, store, project int
	}{{"primary", 244, 10 << 10, 15}, {"primary", 760, 10 << 10, 20}, {"guest", 120, 2 << 10, 9}, {"guest", 40, 2 << 10, 3}, {"guest", 20, 1 << 10, 2}, {"primary", 100, 5 << 10, 6}} {
		x := &Config{Class: c.class, DiskGB: c.disk}
		if x.TreesMB() != c.store || x.ProjectCacheGB() != c.project {
			t.Errorf("%+v: %d MB for the store, %d GB for a project", c, x.TreesMB(), x.ProjectCacheGB())
		}
		if n := x.TaskDiskGB()<<10 + x.CacheDiskGB()<<10 + x.TreesMB(); n > c.disk<<10*85/100 {
			t.Errorf("%+v: %d MB of %d are given away", c, n, c.disk<<10)
		}
	}
}

func (s *treesTest) waits(box, who string, seconds int, l ...string) api.Pieces {
	s.t.Helper()
	var b strings.Builder
	for _, c := range l {
		b.WriteString(line(c))
	}
	_, out := s.ask(s.t.Context(), "POST", fmt.Sprintf("/v1/trees/ask%s&wait=%d&who=%s", s.q(box), seconds, who), strings.NewReader(b.String()))
	var p api.Pieces
	if json.Unmarshal([]byte(out), &p) != nil || p.Have == "" {
		p.Have = out
	}
	return p
}

const one, two = "00000000000000a1", "00000000000000b2"

// Somebody waits only if he says so, only for who sends to the same shelf, and only while the
// switch of it lets him. All of it goes on without a restart.
func TestWaitingForAnother(t *testing.T) {
	s := newTreesTest(t)
	yes := true
	next, theirs := s.box(func(*api.BoxRequest) {}), s.box(func(q *api.BoxRequest) { q.CacheKey, q.Foreign = "", &yes })
	big := strings.Repeat("big", 50<<10)
	if p := s.waits(s.ours, one, 20, big); p.Have != "0" {
		t.Fatal(p)
	}
	if p := s.waits(next, two, 1, big); p.Have != "2" || p.By != s.ours {
		t.Error("nobody is sending it:", p)
	}
	if got := s.have(next, big); got != "0" {
		t.Error("a client from before hears", got)
	}
	if p := s.waits(theirs, two, 1, big); p.Have != "0" || p.By != "" {
		t.Error("the code of others hears of what we send:", p)
	}
	if p := s.waits(next, "../x", 1, big); !strings.Contains(p.Have, "bad-request") {
		t.Error(p)
	}
	// The switch, first while somebody waits.
	off, done := filepath.Join(s.a.Dir, "trees-wait-off"), make(chan api.Pieces, 1)
	go func() { done <- s.waits(next, two, 20, big) }()
	time.Sleep(200 * time.Millisecond)
	if err := os.WriteFile(off, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("still waits")
	}
	if p := s.waits(next, two, 20, big); p.Have != "0" || !s.offers() || slices.Contains(s.a.Status().Features, api.TreesWait) {
		t.Error("turned off:", p, s.a.Status().Features)
	}
	_ = os.Remove(off)
	if p := s.waits(next, two, 1, big); p.Have != "2" || !slices.Contains(s.a.Status().Features, api.TreesWait) {
		t.Error("turned on again:", p)
	}
	// It arrives, and who waits hears at once.
	go func() { done <- s.waits(next, two, 20, big) }()
	if code, out := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours)+"&who="+one, poured(big)); code != 200 {
		t.Error(out)
	}
	if p := <-done; p.Have != "1" {
		t.Error(p)
	}
}

// Who has fallen silent is told that another one goes on. That takes seconds, not minutes.
func TestASilentSenderHearsOfTheNext(t *testing.T) {
	s := newTreesTest(t)
	big := strings.Repeat("big", 50<<10)
	s.waits(s.ours, one, 20, big)
	pr, pw := io.Pipe()
	put := func(body io.Reader) string {
		_, out := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours)+"&who="+one, body)
		return out
	}
	first := make(chan string, 1)
	go func() { first <- put(pr); pr.Close() }()
	b := poured(big).Bytes()
	_, _ = pw.Write(b[:50])
	at := time.Now()
	if p := s.waits(s.ours, two, 20, big); p.Have != "0" || time.Since(at) > 8*time.Second {
		t.Error(p, time.Since(at))
	}
	next, nw := io.Pipe()
	go func() { _, _ = s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours)+"&who="+two, next); next.Close() }()
	defer nw.Close()
	_, _ = nw.Write(b[:50])
	_, _ = pw.Write(b[50:])
	if out := <-first; !strings.Contains(out, `"taken-over"`) {
		t.Error(out)
	}
	// So is one that sends much of what is there. With the switch each sends all, as before.
	large := strings.Repeat("large", 300<<10)
	s.take(s.ours, large)
	s.waits(s.ours, one, 20, large, "more", strings.Repeat("more", 50<<10))
	if out := put(poured(large)); !strings.Contains(out, `"taken-over"`) {
		t.Error("it is all there:", out)
	}
	s.waits(s.ours, one, 20, large, strings.Repeat("more", 50<<10))
	_ = os.WriteFile(filepath.Join(s.a.Dir, "trees-wait-off"), nil, 0o600)
	for _, c := range []string{big, large} {
		if out := put(poured(c)); strings.TrimSpace(out) != "{}" {
			t.Error("turned off:", out)
		}
	}
}

// Who waits holds up no replacement of the agent.
func TestWaitingHoldsUpNoReplacement(t *testing.T) {
	s := newTreesTest(t)
	big := strings.Repeat("big", 50<<10)
	s.waits(s.ours, one, 20, big)
	done := make(chan api.Pieces, 1)
	go func() { done <- s.waits(s.ours, two, 20, big) }()
	time.Sleep(200 * time.Millisecond)
	at := time.Now()
	if !s.a.gate.close(5*time.Second, 6*time.Second) || time.Since(at) > 2*time.Second {
		t.Error("the agent came to rest after", time.Since(at))
	}
	s.a.gate.open()
	if p := <-done; p.Have != "2" {
		t.Error(p)
	}
}

// Short of something it takes nothing new. But what it has is used: to bring that again would be
// more work for the server, and may take minutes. An older client is told to go the old way.
func TestWhatItHasIsUsedWhenShort(t *testing.T) {
	for name, set := range map[string]func(s *treesTest){
		"services": func(s *treesTest) {
			s.a.mu.Lock()
			s.a.strain = "its services wait for CPU 30% of the time"
			s.a.mu.Unlock()
		},
		"memory": func(s *treesTest) { s.h.has(1200, 1000) },
	} {
		t.Run(name, func(t *testing.T) {
			s := newTreesTest(t)
			s.take(s.ours, "one")
			set(s)
			_, out := s.ask(t.Context(), "POST", "/v1/trees/ask"+s.q(s.ours)+"&rest=1&wait=1&who="+one, strings.NewReader(line("one")+line("two")))
			var p api.Pieces
			if err := json.Unmarshal([]byte(out), &p); err != nil || p.Have != "10" || p.Room != 0 || p.Rest == "" {
				t.Error(out, err)
			}
			big := strings.Repeat("big", 50<<10) // nobody is told to bring that now, so nobody waits for him
			for _, who := range []string{one, two} {
				_, out := s.ask(t.Context(), "POST", "/v1/trees/ask"+s.q(s.ours)+"&rest=1&wait=1&who="+who, strings.NewReader(line(big)))
				if !strings.Contains(out, `"have":"0"`) {
					t.Error(who, out)
				}
			}
			if got := s.have(s.ours, "one"); got != "unsupported" {
				t.Error("an older client:", got)
			}
			if s.take(s.ours, "two") == 200 {
				t.Error("it takes something new")
			}
			if code, out := s.ask(t.Context(), "PUT", "/v1/box/"+s.ours+"/pieces?trees="+s.key, poured("x")); code != 200 {
				t.Error("no tree of what it has:", out)
			}
		})
	}
}

// A box without the shared cache has a shelf for its project. There nobody waits for anybody.
func TestNobodyWaitsOnAShelfOfItsOwn(t *testing.T) {
	s := newTreesTest(t)
	yes := true
	own := func(q *api.BoxRequest) { q.CacheKey, q.Foreign = "", &yes }
	first, second := s.box(own), s.box(own)
	big := strings.Repeat("big", 50<<10)
	for box, who := range map[string]string{first: one, second: two} {
		at := time.Now()
		if p := s.waits(box, who, 5, big); p.Have != "0" || time.Since(at) > 2*time.Second {
			t.Error(p, time.Since(at))
		}
	}
}

// Only tasks of one machine wait for each other. What a machine says about itself decides about
// nothing else, and nobody hears of it.
func TestWhoWaitsForWhom(t *testing.T) {
	s := newTreesTest(t)
	big := strings.Repeat("big", 50<<10)
	names := []string{"desk", "laptop", ""}
	for i, from := range names {
		s.from = from
		for n, want := range []string{"0", map[bool]string{true: "0", false: "2"}[from == ""]} {
			p := s.waits(s.ours, fmt.Sprintf("%016x", 2*i+n), 1, big)
			if p.Have != want || (p.By != "") != (want == "2") {
				t.Errorf("task %d of %q hears %+v", n, from, p)
			}
		}
	}
	foreign := s.box(func(q *api.BoxRequest) { q.Foreign = new(bool); *q.Foreign = true })
	if s.take(s.ours, big) != 200 {
		t.Fatal("it was not taken")
	}
	for _, from := range names {
		s.from = from
		if a, b := s.have(s.ours, big), s.have(foreign, big); a != "1" || b != "0" {
			t.Errorf("%q: %s, and %s for foreign code", from, a, b)
		}
	}
}

// Whom Tailscale knows cannot take the name of another machine: he would wait for it, and hear
// of its boxes.
func TestTailscaleKnowsWhoItIs(t *testing.T) {
	s := newTreesTest(t)
	big := strings.Repeat("big", 50<<10)
	for i, c := range []struct{ tailscale, want string }{{"desk", "0"}, {"laptop", "0"}, {"desk", "2"}, {"", "2"}} {
		s.tailscale = c.tailscale // and all of them say "desk"
		if p := s.waits(s.ours, fmt.Sprintf("%016x", i), 1, big); p.Have != c.want || (p.By != "") != (c.want == "2") {
			t.Errorf("%d: %q hears %+v", i, c.tailscale, p)
		}
	}
}

// All who wait for one that gets no turn hear it when he does, and not one after the other.
func TestNoTurnForAll(t *testing.T) {
	old := takePatience
	takePatience = time.Second
	defer func() { takePatience = old }()
	s := newTreesTest(t)
	s.a.trees.takes = make(chan struct{}, 1)
	s.a.trees.takes <- struct{}{}
	big, at := strings.Repeat("big", 50<<10), time.Now()
	s.waits(s.ours, one, 20, big)
	var all sync.WaitGroup
	for i := range 6 {
		all.Go(func() {
			p := s.waits(s.ours, fmt.Sprintf("%016x", i), 20, big)
			if took := time.Since(at); p.Have != "0" || p.Room != 0 || took > 2*time.Second {
				t.Errorf("%+v after %s", p, took)
			}
		})
	}
	time.Sleep(100 * time.Millisecond)
	if _, out := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours)+"&who="+one, poured(big)); !strings.Contains(out, "unsupported") {
		t.Error(out)
	}
	all.Wait()
	<-s.a.trees.takes
	if p := s.waits(s.ours, two, 1, big); p.Have != "0" {
		t.Error(p)
	}
}

// A question ends with its client, and in half a minute anyway.
func TestAQuestionEnds(t *testing.T) {
	s := newTreesTest(t)
	big := strings.Repeat("big", 50<<10)
	s.waits(s.ours, one, 20, big)
	pr, pw := io.Pipe()
	defer pw.Close()
	go func() { _, _ = s.ask(t.Context(), "PUT", "/v1/trees"+s.q(s.ours)+"&who="+one, pr); pr.Close() }()
	b := poured(big).Bytes()
	_, _ = pw.Write(b[:20])
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	at := time.Now()
	_, _ = s.ask(ctx, "POST", "/v1/trees/ask"+s.q(s.ours)+"&rest=1&wait=20&who="+two, strings.NewReader(line(big)))
	if took := time.Since(at); took > 3*time.Second {
		t.Error("goes on without its client for", took)
	}
	if treesWaitMost > 30*time.Second {
		t.Error("a client takes that for a broken link:", treesWaitMost)
	}
	defer func(d time.Duration) { treesWaitMost = d }(treesWaitMost)
	treesWaitMost, at = 200*time.Millisecond, time.Now()
	_, _ = s.ask(t.Context(), "POST", "/v1/trees/ask"+s.q(s.ours)+"&rest=1&wait=20&who="+two, strings.NewReader(line(big)))
	if took := time.Since(at); took > 3*time.Second {
		t.Error("waits longer than it may:", took)
	}
}
