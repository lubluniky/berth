package agent

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// What files may do that come before their task, and what becomes of them when it is called off.

func packed(s string) *bytes.Buffer {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	_, _ = io.WriteString(z, s)
	z.Close()
	return &b
}

func codeOf(out string) string {
	var f api.Fail
	_ = json.Unmarshal([]byte(out), &f)
	return f.Code
}

// upload is a PUT that stays open until end. begun says whether the agent reads it.
type upload struct {
	begun, done chan struct{}
	code        int
	out         string
	pw          *io.PipeWriter
	rest        []byte
	cancel      context.CancelFunc
}

func (s *earlyTest) opens(peer, query string, body []byte) *upload {
	ctx, cancel := context.WithCancel(s.t.Context())
	u := &upload{begun: make(chan struct{}), done: make(chan struct{}), cancel: cancel, rest: body[10:]}
	pr, pw := io.Pipe()
	u.pw = pw
	go func() {
		defer close(u.done)
		r := httptest.NewRequestWithContext(ctx, "PUT", "/v1/trees"+query, pr)
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		r.Header.Set(api.ClientHeader, peer)
		w := httptest.NewRecorder()
		s.a.Handler(true, nil).ServeHTTP(w, r)
		u.code, u.out = w.Code, w.Body.String()
		pr.Close()
	}()
	go func() { _, _ = pw.Write(body[:10]); close(u.begun) }()
	s.t.Cleanup(func() { cancel(); pw.CloseWithError(io.ErrUnexpectedEOF); u.ended(3 * time.Second) })
	return u
}

// patience is put back when every sending of the test has ended.
func patience(t *testing.T, d time.Duration) {
	old := takePatience
	takePatience = d
	t.Cleanup(func() { takePatience = old })
}

func (u *upload) reads(d time.Duration) bool {
	select {
	case <-u.begun:
		return true
	case <-time.After(d):
		return false
	}
}

func (u *upload) ended(d time.Duration) bool {
	select {
	case <-u.done:
		return true
	case <-time.After(d):
		return false
	}
}

func (u *upload) finish() { _, _ = u.pw.Write(u.rest); u.pw.Close(); <-u.done }

func (s *earlyTest) reserve(peer, id string, coming bool, change ...func(q *api.BoxRequest)) string {
	q := req(id, 1, 512)
	q.DiskGB, q.CacheKey, q.LateCores, q.Coming = 1, strings.Repeat("c", 32), true, coming
	for _, f := range change {
		f(&q)
	}
	b, f := s.a.Reserve(peer, q)
	if f != nil {
		return f.Code
	}
	return b.ID
}

// The name of a request is not mixed up with that of a box.
func TestTrustNameClash(t *testing.T) {
	for _, clash := range []bool{false, true} {
		for _, way := range []string{"trees", "tree"} {
			s := newEarlyTest(t)
			b, why := s.wants("r", 1, 512, false)
			if b == nil {
				t.Fatal(why)
			}
			if clash {
				if code := s.reserve("laptop", b.ID, true); code != "files" {
					t.Fatal(code)
				}
			}
			path := "/v1/trees" + s.q(b.ID)
			if way == "tree" {
				path = "/v1/box/" + b.ID + "/tree"
			}
			if code, out := s.as("desk", "PUT", path, poured("mine")); code != 200 {
				t.Fatal(out)
			}
			s.a.mu.Lock()
			got, alien := s.a.boxes[b.ID].tally.all.SendBytes, int64(0)
			if w := s.a.waiters[b.ID]; w != nil {
				alien = w.sent.SendBytes
			}
			s.a.mu.Unlock()
			if got == 0 || alien != 0 {
				t.Errorf("clash %v, %s: the box has %d bytes, the request of another machine %d", clash, way, got, alien)
			}
		}
	}
}

// Another machine does not take the place of a request away.
func TestTrustPlaceOfAnother(t *testing.T) {
	for _, coming := range []bool{false, true} {
		s := newEarlyTest(t)
		if b, _ := s.wants("a", 1, 12000, false); b == nil {
			t.Fatal("no room")
		}
		for range 30 {
			s.wants("big", 1, 12000, false)
			s.c.add(5 * time.Second)
		}
		s.wants("big", 1, 12000, false)
		if k := s.a.Status().Machine.Free.KeptFor; k != "big" {
			t.Fatal("the test itself: kept for", k)
		}
		s.reserve("laptop", "big", coming, func(q *api.BoxRequest) { q.MemMB = 12000 })
		if k := s.a.Status().Machine.Free.KeptFor; k != "big" {
			t.Errorf("laptop asks under the name of a request of desk, coming %v: kept for %q", coming, k)
		}
	}
}

// The name of the machine is what the network says.
func TestTrustPeer(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true)
	for remote, want := range map[string]string{"desk": "", "laptop": "not-found"} {
		r := httptest.NewRequest("PUT", "/v1/trees"+s.early("r"), poured("x"))
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		r.Header.Set(api.ClientHeader, "desk")
		w := httptest.NewRecorder()
		s.a.Handler(false, fakeID{r.RemoteAddr: remote}).ServeHTTP(w, r)
		if got := codeOf(w.Body.String()); got != want {
			t.Errorf("from %s, who says he is desk: %q", remote, got)
		}
	}
}

// No path of the client reaches the disk of the server.
func TestTrustPaths(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true)
	root := filepath.Dir(s.dir)
	before := listed(t, root)
	for _, key := range []string{"../../x", "/etc", strings.Repeat("a", 31) + "/", strings.Repeat("a", 32) + "\n", strings.Repeat("A", 32), ""} {
		r := httptest.NewRequest("PUT", "/v1/trees", poured("x"))
		q := r.URL.Query()
		q.Set("request", "r")
		q.Set("key", key)
		r.URL.RawQuery = q.Encode()
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		r.Header.Set(api.ClientHeader, "desk")
		w := httptest.NewRecorder()
		s.a.Handler(true, nil).ServeHTTP(w, r)
		if codeOf(w.Body.String()) != "bad-request" {
			t.Errorf("key %q: %d %s", key, w.Code, w.Body)
		}
	}
	for _, name := range []string{"../../../x", "/etc/passwd", strings.Repeat("a", 62) + "/.", strings.Repeat("0", 63), strings.Repeat("A", 64)} {
		if code, out := s.as("desk", "PUT", "/v1/trees"+s.early("r"), packed(name+" 1\nx")); code == 200 {
			t.Errorf("piece %q: %s", name, out)
		}
	}
	if after := listed(t, root); after != before {
		t.Errorf("new on the disk: %s, before %s", after, before)
	}
	s.brings("r", "x")
	_ = filepath.Walk(s.dir, func(p string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() && fi.Mode() != 0o600 {
			t.Errorf("%s has %s", p, fi.Mode())
		}
		return nil
	})
}

func listed(t *testing.T, root string) string {
	var l []string
	_ = filepath.Walk(root, func(p string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			l = append(l, p)
		}
		return nil
	})
	return strings.Join(l, "\n")
}

// On a guest the files of tasks without a box leave a turn for a box that is there.
func TestTrustGuestTurns(t *testing.T) {
	patience(t, 300*time.Millisecond)
	for n := range 3 {
		s := newEarlyTest(t)
		s.a.Cfg.Class = "guest"
		s.h.has(14000, 500)
		if err := s.a.KeepTrees(filepath.Join(t.TempDir(), "guest")); err != nil {
			t.Fatal(err)
		}
		id := s.reserve("laptop", "box", false)
		if s.a.boxes[id] == nil {
			t.Fatal(id)
		}
		ready(t, s.a, id)
		for i := range n {
			name := fmt.Sprint("e", i)
			if code := s.reserve("desk", name, true); code != "files" {
				t.Fatal(code)
			}
			if u := s.opens("desk", s.early(name), poured(name).Bytes()); !u.reads(time.Second) {
				t.Log("one does not send yet")
			}
		}
		if code, out := s.as("laptop", "PUT", "/v1/trees"+s.q(id), poured("mine")); code != 200 {
			t.Errorf("%d tasks without a box send: a box of another machine gets %q", n, codeOf(out))
		}
	}
}

// What stands in the lane is looked at again when its turn comes.
func TestTrustLaneLooksAgain(t *testing.T) {
	for _, what := range []string{"nothing", "want", "called off", "turned off"} {
		s := newEarlyTest(t)
		var l []*upload
		for i := range 3 {
			name := fmt.Sprint("e", i)
			s.reserve("desk", name, true)
			u := s.opens("desk", s.early(name), poured(name).Bytes())
			if u.reads(500*time.Millisecond) != (i < 2) {
				t.Fatal("the lane does not hold")
			}
			l = append(l, u)
		}
		switch what {
		case "want":
			s.a.mu.Lock()
			s.a.strain = "its services wait"
			s.a.mu.Unlock()
		case "called off":
			if s.a.Unwait("e2"); !l[2].ended(time.Second) {
				t.Error("it goes on to stand there")
			}
		case "turned off":
			_ = os.WriteFile(filepath.Join(s.a.Dir, "files-first-off"), nil, 0o600)
		}
		l[0].finish()
		l[2].reads(time.Second)
		go l[2].finish()
		if !l[2].ended(3 * time.Second) {
			t.Fatal("it hangs")
		}
		if (l[2].code == 200) != (what == "nothing") {
			t.Errorf("%s while it stood in the lane: %d %s", what, l[2].code, codeOf(l[2].out))
		}
	}
}

// A box that keeps cores does not wait for one that stands in the lane.
func TestTrustBoxWaitsForTheLane(t *testing.T) {
	big := strings.Repeat("x", 100<<10)
	for _, lane := range []bool{false, true} {
		t.Run(fmt.Sprint(lane), func(t *testing.T) {
			if !lane {
				patience(t, 300*time.Millisecond)
			}
			s := newEarlyTest(t)
			b, _ := s.wants("box", 1, 512, false)
			if lane {
				silence(t, time.Minute) // he does not get in
				for i := range 2 {
					name := fmt.Sprint("e", i)
					s.reserve("desk", name, true)
					s.opens("desk", s.early(name), poured(name).Bytes()).reads(time.Second)
				}
			} else { // the same with no turn at all: the limit from before
				s.a.trees.takes = make(chan struct{}, 1)
				s.a.trees.takes <- struct{}{}
			}
			s.reserve("desk", "r", true)
			s.as("desk", "POST", "/v1/trees/ask"+s.early("r")+"&wait=1&who="+one, strings.NewReader(line(big)))
			s.opens("desk", s.early("r")+"&who="+one, poured(big).Bytes())
			time.Sleep(50 * time.Millisecond)
			at := time.Now()
			_, out := s.as("desk", "POST", "/v1/trees/ask"+s.q(b.ID)+"&wait=12&who="+two, strings.NewReader(line(big)))
			var p api.Pieces
			_ = json.Unmarshal([]byte(out), &p)
			if took := time.Since(at); took > 8*time.Second {
				t.Errorf("lane %v: the box hears %q after %s", lane, p.Have, took.Round(100*time.Millisecond))
			}
		})
	}
}

// What was called off does not go on sending.
func TestTrustCalledOffWhileItSends(t *testing.T) {
	s := newEarlyTest(t)
	s.reserve("desk", "r", true)
	u := s.opens("desk", s.early("r"), poured("x").Bytes())
	u.reads(time.Second)
	s.a.Unwait("r")
	if !u.ended(3 * time.Second) {
		t.Errorf("3 s later it still has %d turns and %d places in the lane", len(s.a.trees.takes), len(s.a.trees.lane("desk")))
	}
}

// The next request of that name has nothing of the one before.
func TestTrustNameAgain(t *testing.T) {
	s := newEarlyTest(t)
	for i := range 2 {
		name := fmt.Sprint("e", i)
		s.reserve("desk", name, true)
		s.opens("desk", s.early(name), poured(name).Bytes()).reads(time.Second)
	}
	s.reserve("desk", "r", true)
	u := s.opens("desk", s.early("r"), poured("of desk").Bytes())
	u.reads(300 * time.Millisecond)
	s.a.Unwait("r")
	s.reserve("laptop", "r", true)
	for len(s.a.trees.lane("desk")) > 1 {
		<-s.a.trees.lane("desk") // the turn comes
	}
	u.reads(time.Second)
	s.a.mu.Lock()
	n := s.a.waiters["r"].sending
	s.a.mu.Unlock()
	if n != 0 {
		t.Errorf("the request of laptop has %d transfers of desk", n)
	}
}

// A sending that breaks off leaves nothing.
func TestTrustBrokenOff(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true)
	time.Sleep(100 * time.Millisecond)
	used, n := s.a.trees.store.Used()
	routines, files := runtime.NumGoroutine(), listed(t, s.dir)
	body := packed(fmt.Sprintf("%064x %d\n%s", 1, 1<<20, strings.Repeat("y", 1000)))
	for i := range 30 {
		u := s.opens("desk", s.early("r"), body.Bytes())
		u.reads(time.Second)
		if i%2 == 0 {
			_, _ = u.pw.Write(u.rest[:len(u.rest)/2])
		}
		u.pw.CloseWithError(io.ErrUnexpectedEOF)
		if !u.ended(3 * time.Second) {
			t.Fatal("it hangs")
		}
		u.cancel()
	}
	time.Sleep(300 * time.Millisecond)
	if u2, n2 := s.a.trees.store.Used(); u2 != used || n2 != n {
		t.Errorf("%d bytes in %d pieces are counted, before %d in %d", u2, n2, used, n)
	}
	if l := listed(t, s.dir); l != files {
		t.Error("left on the disk:", l)
	}
	if g := runtime.NumGoroutine(); g > routines+3 {
		t.Errorf("%d goroutines, before %d", g, routines)
	}
	s.a.mu.Lock()
	defer s.a.mu.Unlock()
	if s.a.waiters["r"].sending != 0 || len(s.a.trees.takes) != 0 || len(s.a.trees.lane("desk")) != 0 {
		t.Error("a turn is kept", s.a.waiters["r"].sending, len(s.a.trees.takes), len(s.a.trees.lane("desk")))
	}
}

// Who stands in the lane does not hold up a replacement of the agent.
func TestTrustLaneAndTheSwap(t *testing.T) {
	s := newEarlyTest(t)
	for i := range 3 {
		name := fmt.Sprint("e", i)
		s.reserve("desk", name, true)
		s.opens("desk", s.early(name), poured(name).Bytes()).reads(200 * time.Millisecond)
	}
	defer s.a.gate.open()
	if !s.a.gate.close(200*time.Millisecond, 2*time.Second) {
		t.Error("the gate does not close")
	}
}

// Whose connection is gone does not stand in the lane any more, and nobody waits for him.
// Over a real connection: the server hears of its end only while somebody reads.
func TestTrustGoneFromTheLane(t *testing.T) {
	s := newEarlyTest(t)
	h := httptest.NewServer(s.a.Handler(true, nil))
	defer h.Close()
	for i := range 2 {
		name := fmt.Sprint("e", i)
		s.reserve("desk", name, true)
		u := s.opens("desk", s.early(name), poured(name).Bytes())
		u.reads(time.Second)
		defer func() { u.pw.CloseWithError(io.ErrUnexpectedEOF); <-u.done }() // before h.Close, which waits
	}
	s.reserve("desk", "r", true)
	s.reserve("desk", "r2", true)
	big := strings.Repeat("x", 100<<10)
	ask := func(id, who string) (p api.Pieces) {
		_, out := s.as("desk", "POST", "/v1/trees/ask"+s.early(id)+"&wait=1&who="+who, strings.NewReader(line(big)))
		_ = json.Unmarshal([]byte(out), &p)
		return
	}
	ask("r", one)
	before := s.a.gate.underWay()
	c, err := net.Dial("tcp", strings.TrimPrefix(h.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(c, "PUT /v1/trees%s&who=%s HTTP/1.1\r\nHost: t\r\n%s: 1\r\n%s: desk\r\nTransfer-Encoding: chunked\r\n\r\na\r\n%s\r\n", s.early("r"), one, api.Header, api.ClientHeader, poured(big).Bytes()[:10])
	time.Sleep(300 * time.Millisecond)
	if s.a.gate.underWay() != before+1 {
		t.Fatal("the test itself: it does not stand there")
	}
	c.Close() // Ctrl-C
	s.a.Unwait("r")
	time.Sleep(3 * time.Second)
	if n := s.a.gate.underWay(); n != before {
		t.Errorf("3 s after its client has gone %d more is under way", n-before)
	}
	if p := ask("r2", two); p.Have != "0" {
		t.Errorf("another task still waits for what it was to bring: %q", p.Have)
	}
}

// Who says that he is urgent passes the lane, but not all the turns of the server are his.
func TestTrustUrgentTurns(t *testing.T) {
	patience(t, 300*time.Millisecond)
	s := newEarlyTest(t)
	b, _ := s.wants("box", 1, 512, false)
	n := cap(s.a.trees.takes)
	for i := range n {
		name := fmt.Sprint("e", i)
		s.reserve("desk", name, true, func(q *api.BoxRequest) { q.Urgent = true })
		if !s.opens("desk", s.early(name), poured(name).Bytes()).reads(time.Second) {
			t.Log("one does not send yet")
		}
	}
	if code, out := s.as("laptop", "PUT", "/v1/trees"+s.q(b.ID), poured("mine")); code != 200 {
		t.Errorf("%d urgent ones of one machine send without a box: a box of another machine gets %q", n, codeOf(out))
	}
}

// Who has waited for long enough in the lane comes again. That is no reason to go another way, on
// a guest neither, where one of a machine sends at a time.
func TestTrustLaneHasAnEnd(t *testing.T) {
	patience(t, 300*time.Millisecond)
	for class, width := range map[string]int{"primary": 2, "guest": 1} {
		s := newEarlyTest(t)
		s.a.Cfg.Class = class
		s.h.has(14000, 500)
		if err := s.a.KeepTrees(filepath.Join(t.TempDir(), class)); err != nil {
			t.Fatal(err)
		}
		for i := range width + 1 {
			name := fmt.Sprint("e", i)
			if code := s.reserve("desk", name, true); code != "files" {
				t.Fatal(code)
			}
			if u := s.opens("desk", s.early(name), poured(name).Bytes()); i < width {
				u.reads(time.Second)
			} else if !u.ended(3*time.Second) || codeOf(u.out) != "again" {
				t.Errorf("%s: %d %s", class, u.code, u.out)
			}
		}
	}
}

// What another machine says under the name of a request is not told to the next agent either.
func TestTrustPlaceAfterTheSwap(t *testing.T) {
	s := newEarlyTest(t)
	b, _ := s.wants("a", 1, 12000, false)
	if code := s.reserve("desk", "r", false, func(q *api.BoxRequest) { q.MemMB = 12000 }); code != "full" {
		t.Fatal(code)
	}
	s.a.Close(b.ID, "stopped", "")
	if code := s.reserve("laptop", "r", true); code != "files" {
		t.Fatal(code)
	}
	s.a.mu.Lock()
	defer s.a.mu.Unlock()
	if w := s.a.waiters["r"]; w.Coming || slices.Contains(w.lacks, api.WaitFiles) {
		t.Errorf("coming %v, it lacks %v", w.Coming, w.lacks)
	}
}

// Who has waited to the end for a turn speaks for all who stand behind him, until there is one.
func TestTrustOneWaitsForAll(t *testing.T) {
	patience(t, 300*time.Millisecond)
	s := newEarlyTest(t)
	s.a.trees.takes = make(chan struct{}, 2) // so one before the boxes
	s.reserve("laptop", "x", true)
	x := s.opens("laptop", s.early("x"), poured("x").Bytes())
	x.reads(time.Second)
	for i := range 4 {
		name, at := fmt.Sprint("e", i), time.Now()
		s.reserve("desk", name, true)
		u := s.opens("desk", s.early(name), poured(name).Bytes())
		if !u.ended(3 * time.Second) {
			t.Fatal("it hangs")
		}
		if took := time.Since(at); codeOf(u.out) != "unsupported" || (took > 2*takePatience) != (i == 0) {
			t.Errorf("%d: %s after %s", i, codeOf(u.out), took)
		}
	}
	x.finish()
	for i := range 10 { // now it is free, and nobody hears of the past
		name := fmt.Sprint("f", i)
		s.reserve("desk", name, true)
		if code, out := s.as("desk", "PUT", "/v1/trees"+s.early(name), poured(name)); code != 200 {
			t.Fatal(i, out)
		}
		s.a.trees.mu.Lock()
		s.a.trees.vain = time.Now()
		s.a.trees.mu.Unlock()
	}
}

// silence of a sender in the lane, put back like patience.
func silence(t *testing.T, d time.Duration) {
	old := laneSilence
	laneSilence = d
	t.Cleanup(func() { laneSilence = old })
}

// empty says whether everything in the lane and beside it has been given back.
func (s *earlyTest) empty(machine string) string {
	lane := s.a.trees.lane(machine)
	s.a.trees.mu.Lock()
	defer s.a.trees.mu.Unlock()
	if j := s.a.trees.jamLocked(machine); len(lane)+j.beside+j.stuck+len(s.a.trees.early)+len(s.a.trees.takes) != 0 {
		return fmt.Sprintf("%d in the lane, %d beside it, %d stuck, %d and %d turns", len(lane), j.beside, j.stuck, len(s.a.trees.early), len(s.a.trees.takes))
	}
	return ""
}

// Who stands still loses his place in the lane to the next one, and nothing else: when he goes on
// his files get there. Only a few may do that, and then nobody waits there any more.
func TestLanePasses(t *testing.T) {
	silence(t, 400*time.Millisecond)
	for class, c := range map[string]struct{ wide, beside int }{"primary": {laneWide, laneBeside}, "guest": {1, 0}} {
		s := newEarlyTest(t)
		s.a.Cfg.Class = class
		s.h.has(14000, 500)
		if err := s.a.KeepTrees(filepath.Join(t.TempDir(), class)); err != nil {
			t.Fatal(err)
		}
		var l []*upload
		for i := range c.wide + c.beside + 1 {
			name := fmt.Sprint("e", i)
			if code := s.reserve("desk", name, true); code != "files" {
				t.Fatal(code)
			}
			at, file, who := time.Now(), strings.Repeat(name, 64<<10), ""
			room := func(who string) int64 {
				_, out := s.as("desk", "POST", "/v1/trees/ask"+s.early(name)+"&wait=1&who="+who, strings.NewReader(line(file)))
				var p api.Pieces
				_ = json.Unmarshal([]byte(out), &p)
				return p.Room
			}
			if i == c.wide+c.beside {
				who = strings.Repeat("a", 16)
				room(who)
			}
			u := s.opens("desk", s.early(name)+"&who="+who, poured(file).Bytes())
			if i == c.wide+c.beside {
				if !u.ended(3*time.Second) || codeOf(u.out) != "unsupported" {
					t.Errorf("%s: nobody gets on, and one more hears %q after %s", class, u.out, time.Since(at))
				}
				if room(strings.Repeat("b", 16)) == 0 {
					t.Errorf("%s: his files may not come with his box either", class)
				}
				break
			}
			if !u.reads(3 * time.Second) {
				t.Fatalf("%s: number %d has to wait for who stands still", class, i)
			}
			if took := time.Since(at); i == c.wide && took < laneSilence/2 {
				t.Errorf("%s: number %d does not wait at all: %s", class, i, took)
			}
			l = append(l, u)
		}
		if class == "primary" { // another machine has its own
			s.reserve("laptop", "x", true)
			if code, out := s.as("laptop", "PUT", "/v1/trees"+s.early("x"), poured("x")); code != 200 {
				t.Error("another machine:", out)
			}
		}
		for i, u := range l {
			if u.finish(); u.code != 200 {
				t.Errorf("%s: number %d goes on: %d %s", class, i, u.code, u.out)
			}
		}
		if out := s.empty("desk"); out != "" {
			t.Errorf("%s: %s", class, out)
		}
		s.reserve("desk", "last", true)
		if code, out := s.as("desk", "PUT", "/v1/trees"+s.early("last"), poured("last")); code != 200 {
			t.Errorf("%s: afterwards: %s", class, out)
		}
	}
}

// Who gets on keeps his place, however slow he is, and so does one for whom only our own disk is
// slow. A few bytes now and then are no getting on.
func TestLaneIsKept(t *testing.T) {
	silence(t, 400*time.Millisecond)
	for name, c := range map[string]struct {
		step int
		kept bool
	}{"slow": {64 << 10, true}, "drops": {100, false}} {
		s := newEarlyTest(t)
		done := make(chan struct{})
		var all sync.WaitGroup
		for i := range laneWide {
			id := fmt.Sprint("e", i)
			s.reserve("desk", id, true)
			pr, pw := io.Pipe()
			all.Go(func() { s.as("desk", "PUT", "/v1/trees"+s.early(id), pr); pr.Close() })
			all.Go(func() { drips(pw, i, c.step, nil, done) })
		}
		time.Sleep(200 * time.Millisecond)
		s.reserve("desk", "next", true)
		u := s.opens("desk", s.early("next"), poured("next").Bytes())
		if got := !u.reads(1500 * time.Millisecond); got != c.kept {
			t.Errorf("%s: the place is kept: %v", name, got)
		}
		close(done)
		all.Wait()
		u.finish()
		if out := s.empty("desk"); u.code != 200 || out != "" {
			t.Errorf("%s: %d %s; %s", name, u.code, u.out, out)
		}
	}
}

// drips sends so many bytes ten times a second, but nothing while it stands still.
func drips(pw *io.PipeWriter, i, step int, still *atomic.Bool, done chan struct{}) {
	defer pw.CloseWithError(io.ErrUnexpectedEOF)
	g := gzip.NewWriter(pw)
	fmt.Fprintf(g, "%064x %d\n", i, 100<<20)
	b := make([]byte, step)
	for {
		if still == nil || !still.Load() {
			_, _ = rand.Read(b)
			if _, err := g.Write(b); err != nil || g.Flush() != nil {
				return
			}
		}
		select {
		case <-done:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// As many stand beside the lane as may, and one more in it. While the other one in it gets on, the
// next one waits for that. He does not when that one stands still too, and does when it goes on.
func TestLaneWaitsForWhoGetsOn(t *testing.T) {
	silence(t, 400*time.Millisecond)
	s := newEarlyTest(t)
	open := func(name string) *upload {
		s.reserve("desk", name, true)
		return s.opens("desk", s.early(name), poured(name).Bytes())
	}
	var l []*upload
	for i := range laneBeside + 1 {
		if l = append(l, open(fmt.Sprint("e", i))); !l[i].reads(3 * time.Second) {
			t.Fatal("no turn for number", i)
		}
	}
	var still atomic.Bool
	var all sync.WaitGroup
	done := make(chan struct{})
	pr, pw := io.Pipe()
	s.reserve("desk", "slow", true)
	all.Go(func() { s.as("desk", "PUT", "/v1/trees"+s.early("slow"), pr); pr.Close() })
	all.Go(func() { drips(pw, 1, 64<<10, &still, done) })
	time.Sleep(time.Second)
	next := open("next")
	if next.ended(time.Second) {
		t.Error("one gets on, and the next one hears", next.out)
	}
	still.Store(true)
	if !next.ended(3*time.Second) || codeOf(next.out) != "unsupported" {
		t.Errorf("nobody gets on, and the next one hears %q", next.out)
	}
	still.Store(false)
	time.Sleep(500 * time.Millisecond)
	if next = open("again"); next.ended(time.Second) {
		t.Error("it goes on, and the next one hears", next.out)
	}
	close(done)
	all.Wait()
	for _, u := range append(l, next) {
		if u.finish(); u.code != 200 {
			t.Error(u.code, u.out)
		}
	}
	if out := s.empty("desk"); out != "" {
		t.Error(out)
	}
}

// The time that our own disk takes is not his.
func TestLaneCountsHisSilenceOnly(t *testing.T) {
	silence(t, 200*time.Millisecond)
	s := newEarlyTest(t)
	lane := s.a.trees.lane("desk")
	lane <- struct{}{}
	p := s.a.trees.place("desk", func() { <-lane })
	r := p.from(strings.NewReader("a few bytes"))
	_, _ = r.Read(make([]byte, 1))
	time.Sleep(600 * time.Millisecond)
	if len(lane) != 1 {
		t.Error("he has lost his place while nobody read")
	}
	pr, pw := io.Pipe()
	go func() { _, _ = p.from(pr).Read(make([]byte, 1)) }()
	time.Sleep(600 * time.Millisecond)
	if len(lane) != 0 {
		t.Error("he keeps it though nothing comes")
	}
	pw.Close()
	if p.end(); s.empty("desk") != "" {
		t.Error(s.empty("desk"))
	}
}
