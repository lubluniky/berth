package agent

import (
	"encoding/json"
	"fmt"
	"io"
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

// earlyTest is an agent whose clients bring their files before they have a box.
type earlyTest struct {
	*treesTest
	c *clock
}

func newEarlyTest(t *testing.T) *earlyTest {
	s := &earlyTest{newTreesTest(t), &clock{t: time.Unix(1e9, 0)}}
	s.a.Close(s.ours, "stopped", "")
	s.a.mu.Lock()
	s.a.Now = s.c.now
	s.a.mu.Unlock()
	return s
}

// wants asks for room the way a client does whose files are there or not. It gives the box or
// the code of the refusal.
func (s *earlyTest) wants(id string, cpu, mem int, coming bool, change ...func(q *api.BoxRequest)) (*api.Box, string) {
	s.t.Helper()
	q := req(id, cpu, mem)
	q.DiskGB, q.CacheKey, q.LateCores, q.Coming = 1, strings.Repeat("c", 32), true, coming
	for _, f := range change {
		f(&q)
	}
	b, f := s.a.Reserve("desk", q)
	if f != nil {
		return nil, f.Code
	}
	ready(s.t, s.a, b.ID)
	return b, ""
}

func (s *earlyTest) as(peer, method, path string, body io.Reader) (int, string) {
	r := httptest.NewRequestWithContext(s.t.Context(), method, path, body)
	r.Host = "t"
	r.Header.Set(api.Header, "1")
	r.Header.Set(api.ClientHeader, peer)
	w := httptest.NewRecorder()
	s.a.Handler(true, nil).ServeHTTP(w, r)
	return w.Code, w.Body.String()
}

func (s *earlyTest) early(request string) string { return "?request=" + request + "&key=" + s.key }

// lies says which contents are there for a request, or the code of the refusal.
func (s *earlyTest) lies(request string, l ...string) string {
	s.t.Helper()
	var b strings.Builder
	for _, c := range l {
		b.WriteString(line(c))
	}
	_, out := s.as("desk", "POST", "/v1/trees/ask"+s.early(request), strings.NewReader(b.String()))
	var p api.Pieces
	var f api.Fail
	_ = json.Unmarshal([]byte(out), &p)
	_ = json.Unmarshal([]byte(out), &f)
	return p.Have + f.Code
}

func (s *earlyTest) brings(request string, l ...string) {
	s.t.Helper()
	if code, out := s.as("desk", "PUT", "/v1/trees"+s.early(request), poured(l...)); code != 200 {
		s.t.Fatal(out)
	}
}

func (s *earlyTest) booked() (cpu, mem int) {
	m := s.a.Status().Machine
	return m.CPUReserved, m.MemReserved
}

// While files travel nothing is taken, and the record says so.
func TestFilesBeforeRoom(t *testing.T) {
	s := newEarlyTest(t)
	if !slices.Contains(s.a.Status().Features, api.FilesFirst) {
		t.Fatal("clients do not hear of it")
	}
	if b, code := s.wants("r", 4, 4096, true); b != nil || code != "files" {
		t.Fatalf("%v %s", b, code)
	}
	if got := s.lies("r", "one", "two"); got != "00" {
		t.Fatal(got)
	}
	if cpu, mem := s.booked(); cpu+mem != 0 {
		t.Errorf("%d cores and %d MB are taken for files on their way", cpu, mem)
	}
	if q := s.a.Status().Queue; len(q) != 1 || !q[0].Coming {
		t.Errorf("%+v", q)
	}
	b := poured("one", "two")
	n := int64(b.Len())
	first := s.c.now()
	code, out := s.as("desk", "PUT", "/v1/trees"+s.early("r"), readFunc(func(p []byte) (int, error) {
		s.c.add(time.Second) // each read takes a while
		return b.Read(p)
	}))
	last := s.c.now()
	if code != 200 {
		t.Fatal(out)
	}
	if got := s.lies("r", "one", "two"); got != "11" {
		t.Error(got)
	}
	box, why := s.wants("r", 4, 4096, false)
	if box == nil {
		t.Fatal(why)
	}
	s.a.mu.Lock()
	w := s.a.boxes[box.ID].tally.next
	s.a.mu.Unlock()
	if w.SendBytes != n || w.SendFromMS != first.UnixMilli() || w.SendToMS != last.UnixMilli() || w.SendToMS > box.CreatedMS || w.WaitFor != api.WaitFiles {
		t.Errorf("%+v for %d bytes from %d to %d", w, n, first.UnixMilli(), last.UnixMilli())
	}
	if w.SendCoreS == nil || *w.SendCoreS != 0 || *w.SendMemGBS != 0 {
		t.Errorf("held meanwhile: %v %v", w.SendCoreS, w.SendMemGBS)
	}
	// The box finds them on the shelf where the request has put them.
	if got := s.have(box.ID, "one", "two"); got != "11" {
		t.Error("in the box:", got)
	}
}

// What a box keeps from others until its files are there is counted, from the moment it is ready.
func TestWhatASendingHolds(t *testing.T) {
	s := newEarlyTest(t)
	b, why := s.wants("r", 4, 4096, false, func(q *api.BoxRequest) { q.Files = api.FilesDisk })
	if b == nil {
		t.Fatal(why)
	}
	s.c.add(5 * time.Second) // it waits for what another one is sending
	put := func(d time.Duration) {
		in := poured("x")
		once := false
		if code, out := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(b.ID), readFunc(func(p []byte) (int, error) {
			if !once {
				once = true
				s.c.add(d)
			}
			return in.Read(p)
		})); code != 200 {
			t.Fatal(out)
		}
	}
	put(10 * time.Second)
	sums := func() string {
		s.a.mu.Lock()
		defer s.a.mu.Unlock()
		w := s.a.boxes[b.ID].tally.all
		return fmt.Sprint(*w.SendCoreS, *w.SendMemGBS)
	}
	if got := sums(); got != "60 60" {
		t.Errorf("4 cores and 4 GB for 15 s are %s", got)
	}
	s.c.add(time.Second)
	put(4 * time.Second)
	if got := sums(); got != "80 80" {
		t.Errorf("and for 20 s %s", got)
	}
}

// It is what others do not get, no more: files in memory count once, and a task whose past runs
// needed little is booked with less than it asks for.
func TestWhatASendingHoldsIsWhatIsBooked(t *testing.T) {
	for name, c := range map[string]struct {
		files   string
		mem, gb int
		past    int
		want    float64
	}{
		"files on the disk":  {api.FilesDisk, 4096, 4, 0, 40},
		"files in memory":    {api.FilesMemory, 4096 - 4*288, 4, 0, 40},
		"by the runs before": {api.FilesDisk, 4096, 4, 1024, 10},
	} {
		s := newEarlyTest(t)
		b, why := s.wants("r", 4, c.mem, false, func(q *api.BoxRequest) { q.Files, q.DiskGB = c.files, c.gb })
		if b == nil {
			t.Fatal(name, why)
		}
		s.a.mu.Lock()
		s.a.boxes[b.ID].pastMB = c.past
		s.a.mu.Unlock()
		in := poured("x")
		var once sync.Once
		if code, out := s.ask(t.Context(), "PUT", "/v1/trees"+s.q(b.ID), readFunc(func(p []byte) (int, error) {
			once.Do(func() { s.c.add(10 * time.Second) })
			return in.Read(p)
		})); code != 200 {
			t.Fatal(name, out)
		}
		s.a.mu.Lock()
		if got := *s.a.boxes[b.ID].tally.all.SendMemGBS; got != c.want {
			t.Errorf("%s: %v GB seconds, not %v", name, got, c.want)
		}
		s.a.mu.Unlock()
	}
}

// The same words decide on the shelf before there is a box and after.
func TestTheRequestDecidesOnTheShelf(t *testing.T) {
	yes := true
	for name, change := range map[string]func(q *api.BoxRequest){
		"ours":              func(*api.BoxRequest) {},
		"--no-cache":        func(q *api.BoxRequest) { q.CacheKey, q.Foreign = "", &yes },
		"no word about it":  func(q *api.BoxRequest) { q.Foreign = nil },
		"no cache, trusted": func(q *api.BoxRequest) { q.CacheKey = "" },
	} {
		s := newEarlyTest(t)
		s.wants("ours", 1, 512, true)
		s.brings("ours", "shared")
		s.wants("r", 1, 512, true, change)
		if name != "ours" {
			if got := s.lies("r", "shared"); got != "0" {
				t.Errorf("%s: it sees what everybody shares", name)
			}
		}
		s.brings("r", "mine")
		if got := s.lies("ours", "mine"); (got == "1") != (name == "ours") {
			t.Errorf("%s: what everybody shares has %s of it", name, got)
		}
		b, why := s.wants("r", 1, 512, false, change)
		if b == nil {
			t.Fatal(why)
		}
		if got := s.have(b.ID, "mine"); got != "1" {
			t.Errorf("%s: its box does not find it: %s", name, got)
		}
	}
}

func TestFilesOfNobody(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true)
	for _, c := range []struct{ peer, request, want string }{{"other", "r", "not-found"}, {"desk", "x", "not-found"}, {"desk", "r", ""}} {
		_, out := s.as(c.peer, "PUT", "/v1/trees"+s.early(c.request), poured("x"))
		var f api.Fail
		if _ = json.Unmarshal([]byte(out), &f); f.Code != c.want {
			t.Errorf("%s as %s: %s", c.request, c.peer, out)
		}
	}
	s.key = "../../x"
	if got := s.lies("r", "x"); got != "bad-request" {
		t.Error(got)
	}
}

// Who has no files there holds no room back. When they are there it has its old place, and
// smaller ones do not pass it for ever.
func TestAPlaceWithoutFiles(t *testing.T) {
	s := newEarlyTest(t)
	a, _ := s.wants("a", 1, 12000, false)
	if a == nil {
		t.Fatal("no room for the first")
	}
	coming := true
	big := func() string { _, code := s.wants("big", 1, 12000, coming); return code }
	small := 0
	next := func() (string, bool) {
		small++
		b, code := s.wants(fmt.Sprint("small", small), 1, 1024, false)
		if b != nil {
			s.a.Close(b.ID, "stopped", "")
		}
		return code, b != nil
	}
	for range 30 { // five minutes
		if code := big(); code != "full" {
			t.Fatal(code)
		}
		if code, ok := next(); !ok {
			t.Fatal("room is held back for files that are not there:", code)
		}
		if k := s.a.Status().Machine.Free.KeptFor; k != "" {
			t.Fatal("kept for", k)
		}
		s.c.add(10 * time.Second)
		if _, f := s.a.Renew(a.ID, 0); f != nil {
			t.Fatal(f)
		}
	}
	s.brings("big", "x")
	coming = false
	big()
	if code, ok := next(); ok || code != "full" {
		t.Error("a younger one passes it still:", code)
	}
	if k := s.a.Status().Machine.Free.KeptFor; k != "big" {
		t.Error("kept for", k)
	}
	s.a.Close(a.ID, "stopped", "")
	b, code := s.wants("big", 1, 12000, false)
	if b == nil {
		t.Fatal(code)
	}
	s.a.mu.Lock()
	defer s.a.mu.Unlock()
	if d := s.a.boxes[b.ID].roomWait; d != 5*time.Minute {
		t.Errorf("it has waited %s, by its place", d)
	}
}

// One that measures needs empty cores. They are not cleared before its files are there.
func TestNoCoresForFilesOnTheirWay(t *testing.T) {
	s := newEarlyTest(t)
	own := func(q *api.BoxRequest) { q.LateCores, q.OwnCores = false, true }
	s.wants("r", 4, 1024, true, own)
	empty := func() bool {
		s.a.mu.Lock()
		defer s.a.mu.Unlock()
		return s.a.emptyWantedLocked(s.c.now())
	}
	if empty() {
		t.Error("cores are kept empty for one whose files are on their way")
	}
	// Nor are any put by, or the last place kept, before they are there.
	for _, coming := range []bool{true, false} {
		s := newEarlyTest(t)
		cpu := s.a.Cfg.CPU
		if b, code := s.wants("full", cpu, 1024, false, func(q *api.BoxRequest) { q.LateCores = false }); b == nil {
			t.Fatal(code)
		}
		s.wants("r", cpu, 1024, coming, func(q *api.BoxRequest) { q.LateCores = false })
		s.wants("on", 4, 1024, coming, func(q *api.BoxRequest) { q.CoresNow, q.Prefer = true, true })
		s.a.mu.Lock()
		now := s.c.now()
		s.a.physical = [][]int{{0, 1}, {2, 3}} // else nobody is chosen while no core is spare
		if s.a.waiters["r"] == nil || s.a.waiters["on"] == nil {
			t.Fatal("they got in")
		}
		if n := len(s.a.claimsLocked(now)); (n > 0) == coming {
			t.Errorf("coming %v: cores are put by for %d", coming, n)
		}
		if kept := s.a.lastPlaceLocked(now, now.Add(time.Second), 2, 5, memoryRoom{mem: 20000, full: 20000, files: 20000, disk: 20000}); kept == coming {
			t.Errorf("coming %v: the last place is kept %v", coming, kept)
		}
		s.a.mu.Unlock()
	}
}

// A long sending is no silence, whatever becomes of the questions beside it.
func TestWhoSendsIsNotSilent(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true, func(q *api.BoxRequest) { q.Urgent = true })
	if f := s.a.Front("r"); f != nil {
		t.Fatal(f)
	}
	in := poured("x")
	seen := false
	code, out := s.as("desk", "PUT", "/v1/trees"+s.early("r"), readFunc(func(p []byte) (int, error) {
		s.c.add(waiterTTL + time.Second)
		seen = len(s.a.Status().Queue) == 1
		return in.Read(p)
	}))
	if code != 200 || !seen {
		t.Errorf("forgotten while it sends: %d %s", code, out)
	}
	if s.wants("r", 1, 512, true); !s.a.waiters["r"].front {
		t.Error("it is not in front any more")
	}
	s.c.add(waiterTTL + time.Second)
	if q := s.a.Status().Queue; len(q) != 0 {
		t.Error("it stays for ever:", q)
	}
}

// The switch works at once. Who asks the new way then gets a box and goes on in there.
func TestFilesFirstIsTurnedOff(t *testing.T) {
	for _, file := range []string{"files-first-off", "trees-off"} {
		s := newEarlyTest(t)
		s.wants("r", 1, 512, true)
		off := filepath.Join(s.a.Dir, file)
		if err := os.WriteFile(off, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if slices.Contains(s.a.Status().Features, api.FilesFirst) {
			t.Error(file, "is not looked at")
		}
		if got := s.lies("r", "x"); got != "unsupported" {
			t.Error(file, got)
		}
		if b, code := s.wants("r", 1, 512, true); b == nil {
			t.Error(file, "and no box:", code)
		}
		if _ = os.Remove(off); s.lies("r", "x") != "not-found" || !slices.Contains(s.a.Status().Features, api.FilesFirst) {
			t.Error(file, "is gone, and nothing has changed")
		}
	}
}

// Who holds nothing can wait longer for its turn to send. It is not for ever, and then all who
// wait for the same files hear it at once.
func TestTurnsBeforeRoom(t *testing.T) {
	old := takePatience
	takePatience = 300 * time.Millisecond
	defer func() { takePatience = old }()
	s := newEarlyTest(t)
	s.a.trees.takes = make(chan struct{}, 1)
	s.a.trees.takes <- struct{}{}
	s.wants("r", 1, 512, true)
	s.wants("r2", 1, 512, true)
	big, at := strings.Repeat("x", 100<<10), time.Now()
	ask := func(request, who string) (p api.Pieces) {
		_, out := s.as("desk", "POST", "/v1/trees/ask"+s.early(request)+"&wait=20&who="+who, strings.NewReader(line(big)))
		_ = json.Unmarshal([]byte(out), &p)
		return
	}
	if p := ask("r", one); p.Have != "0" || p.Room == 0 {
		t.Fatalf("%+v", p)
	}
	other := make(chan api.Pieces, 1)
	go func() { other <- ask("r2", two) }()
	_, out := s.as("desk", "PUT", "/v1/trees"+s.early("r")+"&who="+one, poured(big))
	if took := time.Since(at); !strings.Contains(out, `"unsupported"`) || took < 3*takePatience || took > 3*time.Second {
		t.Error(took, out)
	}
	if p := <-other; p.Have != "0" || p.Room != 0 || time.Since(at) > 3*time.Second {
		t.Errorf("the other one: %+v after %s", p, time.Since(at))
	}
}

// Tasks of one machine share its link, so two of them send at a time. Another machine does not
// wait for them, nor does who is urgent.
func TestTwoOfAMachineSendAtOnce(t *testing.T) {
	s := newEarlyTest(t)
	var all sync.WaitGroup
	defer all.Wait()
	send := func(peer, id string, urgent bool) (begun func() bool, end func()) {
		q := req(id, 1, 512)
		q.DiskGB, q.CacheKey, q.LateCores, q.Coming, q.Urgent = 1, strings.Repeat("c", 32), true, true, urgent
		if _, f := s.a.Reserve(peer, q); f == nil || f.Code != "files" {
			t.Fatal(f)
		}
		pr, pw := io.Pipe()
		all.Go(func() {
			if code, out := s.as(peer, "PUT", "/v1/trees"+s.early(id), pr); code != 200 {
				t.Error(id, out)
			}
			pr.Close()
		})
		b, read, written := poured(id).Bytes(), make(chan struct{}), make(chan struct{})
		all.Go(func() { _, _ = pw.Write(b[:10]); close(read); _, _ = pw.Write(b[10:]); close(written) })
		return func() bool {
			select {
			case <-read:
				return true
			case <-time.After(200 * time.Millisecond):
				return false
			}
		}, func() { <-written; pw.Close() }
	}
	one, endOne := send("desk", "r1", false)
	two, endTwo := send("desk", "r2", false)
	if !one() || !two() {
		t.Error("the first two do not send")
	}
	three, endThree := send("desk", "r3", false)
	laptop, endAir := send("laptop", "r4", false)
	now, endNow := send("desk", "r5", true)
	if three() {
		t.Error("a third one of the same machine sends")
	}
	if !laptop() || !now() {
		t.Error("another machine, or the urgent one, has to wait")
	}
	endOne()
	if !three() {
		t.Error("the turn is free, and the third one does not get it")
	}
	endTwo()
	endThree()
	endAir()
	endNow()
}

// Whoever waits for the same pieces hears who brings them.
func TestWhoBringsThem(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true)
	s.wants("r2", 1, 512, true)
	c := strings.Repeat("x", 100<<10)
	ask := func(request, who string) (p api.Pieces) {
		_, out := s.as("desk", "POST", "/v1/trees/ask"+s.early(request)+"&wait=1&who="+who, strings.NewReader(line(c)))
		_ = json.Unmarshal([]byte(out), &p)
		return
	}
	if p := ask("r", "0123456789abcdef"); p.Have != "0" {
		t.Fatalf("%+v", p)
	}
	if p := ask("r2", "0123456789abcdee"); p.Have != "2" || p.By != "x" {
		t.Errorf("%+v", p)
	}
}

// An agent from before can take over while files are on their way and after they were measured.
// Nothing of ours is in what it gets, and we go on with it if it does not.
func TestFilesFirstCanGoBack(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true)
	s.brings("r", "x")
	s.wants("r2", 1, 512, false)
	s.a.mu.Lock()
	defer s.a.mu.Unlock()
	five := 5.0
	for _, b := range s.a.boxes {
		b.tally.all.SendCoreS, b.tally.all.SendMemGBS, b.tally.next.SendCoreS, b.tally.next.SendMemGBS = &five, &five, &five, &five
		b.tally.heldTo = s.a.Now()
		full := b.tally.all
		b.mine = &execState{id: b.ID, box: b, waited: full, done: &api.Done{ID: b.ID, Waited: full}, crash: &crashRun{}}
	}
	h, err := s.a.stateLocked(nil)
	if err != nil || len(h.Boxes) != 1 || len(h.Waiters) != 1 {
		t.Fatal(err, h)
	}
	if n := len(h.Boxes[0].Commands); n != 1 {
		t.Fatal(n, "commands")
	}
	h.Waiters[0].Lacked = nil // it has a key of ours; an older agent takes any
	checkRollback(t, h)
	if h.Waiters[0].Ask.CPU != 1 || h.Waiters[0].Ask.Foreign == nil {
		t.Errorf("lost the request: %+v", h.Waiters[0].Ask)
	}
	w := s.a.waiters["r"]
	if !w.Coming || !w.ask.Coming || w.sent.SendBytes == 0 {
		t.Errorf("changed the live request: %+v", w)
	}
	for _, b := range s.a.boxes {
		if b.tally.all.SendCoreS == nil || b.tally.next.SendMemGBS == nil {
			t.Error("changed the live box")
		}
		if b.mine.waited.SendCoreS == nil || b.mine.done.SendCoreS == nil {
			t.Error("changed the live command")
		}
	}
}

// A booking changes while files come, with what the box is seen to use and with time. Each part
// of the way counts with its own, however many transfers there are.
func TestWhatASendingHoldsChanges(t *testing.T) {
	type sums struct{ cores, mem float64 }
	for name, c := range map[string]struct {
		keep  bool
		grows bool          // after half of it the box uses 2 GB: 2.5 are booked instead of 1
		takes time.Duration // of its first files
		more  bool          // 5 s of others after 100 s without any
		twice bool          // another transfer beside it
		want  sums
	}{
		"steady":                 {takes: 10 * time.Second, want: sums{20, 10}},
		"it grows":               {grows: true, takes: 10 * time.Second, want: sums{20, 17.5}},
		"two at once":            {grows: true, twice: true, takes: 10 * time.Second, want: sums{20, 17.5}},
		"the promise ends":       {takes: 605 * time.Second, want: sums{1200, 605}},
		"nothing is promised":    {keep: true, takes: 10 * time.Second, want: sums{0, 40}},
		"and more files later":   {keep: true, more: true, takes: 10 * time.Second, want: sums{0, 60}},
		"after a command, later": {more: true, takes: 10 * time.Second, want: sums{20, 30}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newEarlyTest(t)
			rt := &workRT{fakeRT: s.rt.fakeRT}
			s.a.RT = rt
			q := pastRequest("x", 4096)
			q.LateCores, q.CPU, q.Keep = true, 2, c.keep
			if c.keep {
				q.Command = api.LongLived
			}
			previous(s.a, q.Command, 512, 5)
			id := takePast(t, s.a, q)
			begin := func() func() { return s.a.sending(id, nil, httptest.NewRequest("PUT", "/", nil)) }
			sees := func(mb int) {
				rt.use = Usage{CPUSeconds: 1, MemMB: mb}
				s.a.Tick()
			}
			end := begin()
			s.c.add(c.takes / 2)
			if c.twice {
				defer begin()()
			}
			if c.grows {
				sees(2048)
			}
			s.c.add(c.takes / 2)
			end()
			if c.more {
				s.a.mu.Lock()
				if !c.keep {
					s.a.boxes[id].execs = 1
				}
				s.a.mu.Unlock()
				s.c.add(100 * time.Second)
				end = begin()
				s.c.add(5 * time.Second)
				end()
			}
			s.a.mu.Lock()
			defer s.a.mu.Unlock()
			for _, w := range []api.Waited{s.a.boxes[id].tally.all, s.a.boxes[id].tally.next} {
				if got := (sums{*w.SendCoreS, *w.SendMemGBS}); got != c.want {
					t.Errorf("%v core and GB seconds, not %v", got, c.want)
				}
			}
		})
	}
}

// A task whose files travel holds nobody up after the agent was replaced either: not even an
// old one, and before its client has asked again.
func TestAPlaceWithoutFilesAfterTheSwap(t *testing.T) {
	for _, coming := range []bool{true, false} {
		for _, full := range []bool{true, false} { // for the old one, before
			s := newEarlyTest(t)
			big := 16384
			if !full {
				big = 1024
				if !coming { // it would get in
					continue
				}
			} else if b, why := s.wants("other", 1, 1024, false); b == nil {
				t.Fatal(why)
			}
			for range 14 {
				if b, _ := s.wants("old", 2, big, coming); b != nil {
					t.Fatal("it got in")
				}
				s.c.add(10 * time.Second)
			}
			s.a.mu.Lock()
			h, err := s.a.stateLocked(nil)
			s.a.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			h.Boxes = nil
			a, _, c := setup(t, newRT())
			c.add(140 * time.Second)
			if err := a.adopt(h); err != nil {
				t.Fatal(err)
			}
			if err := a.KeepTrees(t.TempDir()); err != nil {
				t.Fatal(err)
			}
			if _, no := a.Reserve("desk", req("young", 1, 512)); (no == nil) != coming {
				t.Errorf("files travel: %v, full: %v: the young one gets %v", coming, full, no)
			}
		}
	}
}

// Who is put first need not wait for the link of his machine either.
func TestReviewFrontIsUrgent(t *testing.T) {
	s := newEarlyTest(t)
	s.wants("r", 1, 512, true)
	if s.a.urgent(s.a.waiters["r"]) {
		t.Error("urgent before")
	}
	if f := s.a.Front("r"); f != nil {
		t.Fatal(f)
	}
	if !s.a.urgent(s.a.waiters["r"]) {
		t.Error("not urgent after")
	}
}
