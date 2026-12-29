package agent

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

type fakeRT struct {
	mu        sync.Mutex
	boxes     map[string]BoxSpec
	peak      struct{ cores, mem, files, disk int }
	deleting  chan struct{} // the files of a stopped box go only when this closes
	block     chan struct{} // Exec waits for it, or for ctx, or for the end of its box
	blocked   int           // so many have come to wait for it
	dead      map[string]chan struct{}
	slow      time.Duration
	kills     int
	killedNow []string
	killedAll int
	held      map[string]int
	packKills int
	code      int  // of every command
	broken    bool // no container can be made
	cgroup    string
	twice     bool // the same core given to two live boxes
}

func newRT() *fakeRT { return &fakeRT{boxes: map[string]BoxSpec{}} }

func (f *fakeRT) Create(ctx context.Context, s BoxSpec) error {
	time.Sleep(f.slow)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if f.broken {
		return errors.New("broken")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.boxes[s.ID] = s
	used := map[int]bool{}
	c, m, d, fm := 0, 0, 0, 0
	for _, b := range f.boxes {
		for _, n := range b.CPUs {
			f.twice = f.twice || used[n]
			used[n] = true
		}
		c, m, d = c+len(b.CPUs), m+b.MemMB, d+b.poolGB()
		if b.InMemory {
			m, fm = m+bookedMB(b.DiskGB), fm+bookedMB(b.DiskGB)
		}
	}
	f.peak.files = max(f.peak.files, fm)
	f.peak.cores, f.peak.mem, f.peak.disk = max(f.peak.cores, c), max(f.peak.mem, m), max(f.peak.disk, d)
	return nil
}
func (f *fakeRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if f.block != nil {
		f.mu.Lock()
		f.blocked++
		dead := f.deadLocked(id)
		f.mu.Unlock()
		select {
		case <-f.block:
		case <-dead:
			return 137, nil
		case <-ctx.Done():
			return -1, ctx.Err()
		}
	}
	if e.Stdout != nil {
		_, _ = io.WriteString(e.Stdout, "hello\n")
	}
	return f.code, nil
}

// deadLocked is closed when all processes of a box are killed.
func (f *fakeRT) deadLocked(id string) chan struct{} {
	if f.dead == nil {
		f.dead = map[string]chan struct{}{}
	}
	if f.dead[id] == nil {
		f.dead[id] = make(chan struct{})
	}
	return f.dead[id]
}
func (f *fakeRT) KillAll(string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.kills++
	return nil
}
func (f *fakeRT) KillNow(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Contains(f.killedNow, id) {
		close(f.deadLocked(id))
	}
	f.killedNow = append(f.killedNow, id)
	return nil
}
func (f *fakeRT) KillEverything() error { f.mu.Lock(); defer f.mu.Unlock(); f.killedAll++; return nil }
func (f *fakeRT) Weigh() map[string]int { f.mu.Lock(); defer f.mu.Unlock(); return maps.Clone(f.held) }
func (f *fakeRT) KillPack(string, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.packKills++
	return nil
}
func (f *fakeRT) Destroy(id string, stopped func()) error {
	if f.deleting != nil {
		if stopped != nil {
			stopped()
		}
		<-f.deleting
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.boxes, id)
	return nil
}
func (f *fakeRT) Alive(string) bool            { return true }
func (f *fakeRT) SetWeight(string, int) error  { return nil }
func (f *fakeRT) SetCores(string, []int) error { return nil }
func (f *fakeRT) Usage(string) Usage           { return Usage{CPUSeconds: 1, MemMB: 1, PeakMB: 2} }
func (f *fakeRT) Cgroup(id string) string      { return f.cgroup }
func (f *fakeRT) List() ([]string, error)      { return nil, nil }

type fakeHost struct {
	mu     sync.Mutex
	strain string
	memory [2]int // free and floor
	open   error
	cores  map[int]float64
}

func (h *fakeHost) Stats() api.Machine { return api.Machine{} }
func (h *fakeHost) Strain() (string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.strain, h.strain != "" && h.strain != "stay"
}
func (h *fakeHost) Memory() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.memory[0], h.memory[1]
}
func (h *fakeHost) has(free, floor int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.memory = [2]int{free, floor}
}
func (h *fakeHost) Cores() map[int]float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return maps.Clone(h.cores)
}
func (h *fakeHost) Busy()           {}
func (h *fakeHost) Isolated() error { h.mu.Lock(); defer h.mu.Unlock(); return h.open }

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func setup(t *testing.T, rt *fakeRT) (*Agent, *fakeHost, *clock) {
	t.Helper()
	cores := make([]int, 16)
	for i := range cores {
		cores[i] = i
	}
	h := &fakeHost{}
	c := &clock{t: time.Unix(1e9, 0)}
	a, err := New(&Config{Name: "t", Class: "primary", CPU: 8, MemMB: 16384, DiskGB: 200, Port: 7733}, rt, h, t.TempDir(), t.TempDir(), cores)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.book.flush(true) })
	a.Now = c.now
	return a, h, c
}

func req(id string, cpu, mem int) api.BoxRequest {
	return api.BoxRequest{RequestID: id, CPU: cpu, MemMB: mem, DiskGB: 5, Image: "base", Agent: "x", Foreign: new(bool)}
}

func ready(t *testing.T, a *Agent, id string) {
	t.Helper()
	if _, f := a.Wait(context.Background(), id, 5*time.Second); f != nil {
		t.Fatal(f)
	}
}

func idle(t *testing.T, a *Agent, id string) {
	t.Helper()
	for range 1000 {
		a.mu.Lock()
		busy := a.boxes[id].cur != nil
		a.mu.Unlock()
		if !busy {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the command never ended")
}

func gone(t *testing.T, a *Agent, id string) {
	t.Helper()
	for range 200 {
		a.mu.Lock()
		b := a.boxes[id]
		a.mu.Unlock()
		if b == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s is still there", id)
}

func TestNeverOverbooks(t *testing.T) {
	rt := newRT()
	a, _, _ := setup(t, rt)
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			for {
				b, f := a.Reserve("desk", req("r"+string(rune('0'+i%10))+string(rune('a'+i/10)), 1+i%3, 1024*(1+i%5)))
				if f != nil {
					time.Sleep(time.Millisecond)
					continue
				}
				_, _ = a.Wait(context.Background(), b.ID, time.Second)
				a.Close(b.ID, "ok", "")
				return
			}
		})
	}
	wg.Wait()
	if rt.twice || rt.peak.cores > 8 || rt.peak.mem > 16384 || rt.peak.files > a.Cfg.FilesMemMB() || rt.peak.files == 0 || rt.peak.disk > a.Cfg.TaskDiskGB() {
		t.Fatalf("overbooked: %+v twice=%v", rt.peak, rt.twice)
	}
	if runtime.GOMAXPROCS(0) > 1 && rt.peak.cores < 6 { // one processor hardly overlaps them
		t.Fatalf("suspiciously idle: %+v", rt.peak)
	}
	if c, m, fm, d := a.freeLocked(); c != 8 || m != 16384 || fm != a.Cfg.FilesMemMB() || d != a.Cfg.TaskDiskGB() {
		t.Fatalf("room leaked: %d cores, %d MB", c, m)
	}
}

// 16 GB of memory, 9.6 GB of it for files; 70 GB of disk.
func TestFilesInMemory(t *testing.T) {
	a, _, _ := setup(t, newRT())
	ask := func(id, files string, mem, gb int) (string, string) {
		r := req(id, 1, mem)
		r.Files, r.DiskGB = files, gb
		b, f := a.Reserve("desk", r)
		if f != nil {
			return "", f.Code
		}
		ready(t, a, b.ID)
		return b.ID, b.Files
	}
	one, where := ask("a", "", 1024, 6)
	if where != "memory" {
		t.Fatal(where)
	}
	if _, m, fm, d := a.freeLocked(); m != 16384-1024-6*288 || fm != 9830-6*288 || d != 100-3 {
		t.Error("booked wrong:", m, fm, d)
	}
	for _, c := range []struct {
		files   string
		mem, gb int
		want    string
	}{
		{"auto", 1024, 6, "memory"}, // on paper both could fill 14 GB of the 16
		{"auto", 9728, 6, "disk"},   // no memory left for files, but for the process
		{"auto", 13568, 1, "disk"},  // the same
		{"memory", 9000, 6, "memory"},
		{"memory", 13568, 1, "full"}, // waits for memory
		{"disk", 1024, 1, "disk"},
		{"memory", 1024, 9, "never-fits"}, // more than files may ever take
		{"memory", 12288, 5, "never-fits"},
		{"auto", 1024, 90, "disk"},
		{"auto", 1024, 101, "never-fits"},
		{"disk", 1024, 101, "never-fits"},
		{"ram", 1024, 1, "bad-request"},
	} {
		id, got := ask("r", c.files, c.mem, c.gb)
		if got != c.want {
			t.Errorf("%+v: %s", c, got)
		}
		if id != "" {
			a.Close(id, "ok", "")
		}
	}
	a.Close(one, "ok", "")
	if _, where := ask("b", "memory", 1024, 6); where != "memory" {
		t.Error("the memory of a finished task is not free:", where)
	}
	if g := (&Config{Class: "guest", MemMB: 65536}); g.FilesMemMB() != 0 {
		t.Error("a guest keeps files in memory")
	}
}

// Tasks ask for 10 GB of files and keep one. What they keep counts, not what they ask for;
// and when the memory is really gone nobody new comes in, whatever the paper says.
func TestMemoryIsBookedByWhatIsThere(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(16000, 800)
	ask := func(id string) (string, string) {
		r := req(id, 1, 512)
		r.DiskGB, r.Files = 6, "memory"
		b, f := a.Reserve("desk", r)
		if f != nil {
			return "", f.Code
		}
		ready(t, a, b.ID)
		return b.ID, b.Files
	}
	var ids []string
	for i := range 5 { // booked in full it was one: 9.6 GB for files, 6.75 each
		id, got := ask(strconv.Itoa(i))
		if got != "memory" {
			t.Fatal(i, got)
		}
		ids = append(ids, id)
	}
	if _, got := ask("sixth"); got != "full" {
		t.Error("more than what is booked fits:", got)
	}
	a.Close(ids[0], "ok", "")
	booked := func() int { m := a.Status().Machine; return m.MemReserved }
	if n := booked(); n != 4*(512+6*288) {
		t.Error("booked:", n)
	}
	// One fills its files: 5 GB, and 1 GB as root, which is on the disk.
	a.mu.Lock()
	a.boxes[ids[1]].usage = Usage{MemMB: 100, DiskMB: 6144, LayerMB: 1024}
	a.mu.Unlock()
	if n := booked(); n != 3*(512+6*288)+512+5120 {
		t.Error("what it holds is not booked:", n)
	}
	if _, got := ask("late"); got != "full" {
		t.Error("the room for files is taken:", got)
	}
	a.mu.Lock()
	a.boxes[ids[1]].usage = Usage{}
	a.mu.Unlock()
	h.has(2900, 800) // 2400 are kept
	if f := a.Status().Machine.Free; f.MemMB != 500 {
		t.Errorf("%+v", f)
	}
	if _, got := ask("short"); got != "full" {
		t.Error("let in with 500 MB really free:", got)
	}
	// More than there can ever be free is refused at once, or it would hold up all others.
	big := req("big", 1, 16384-2400+1)
	if _, f := a.Reserve("desk", big); f == nil || f.Code != "never-fits" {
		t.Error("it waits for memory that is never free:", f)
	}
	h.has(4700, 800)
	if _, got := ask("again"); got != "memory" {
		t.Error("the memory is back:", got)
	}
}

func TestSameRequestTwiceIsOneBox(t *testing.T) {
	a, _, _ := setup(t, newRT())
	x, _ := a.Reserve("desk", req("r", 2, 1024))
	y, _ := a.Reserve("desk", req("r", 2, 1024))
	if x.ID != y.ID || len(a.boxes) != 1 {
		t.Fatal("a repeated request booked twice")
	}
}

func TestBigTaskIsNotStarved(t *testing.T) {
	a, _, c := setup(t, newRT())
	small, _ := a.Reserve("desk", req("s0", 2, 1024))
	ready(t, a, small.ID)
	if _, f := a.Reserve("desk", req("big", 8, 1024)); f == nil || f.Code != "full" {
		t.Fatal(f)
	}
	if _, f := a.Reserve("desk", req("s1", 1, 1024)); f != nil {
		t.Fatal("small tasks may overtake at first:", f)
	}
	for range 13 {
		c.add(10 * time.Second)
		a.Reserve("desk", req("big", 8, 1024))
	}
	if _, f := a.Reserve("desk", req("s2", 1, 1024)); f == nil {
		t.Fatal("a small task overtook one that waits for over two minutes")
	}
	c.add(50 * time.Second) // the big one gave up
	if _, f := a.Reserve("desk", req("s3", 1, 1024)); f != nil {
		t.Fatal(f)
	}
}

func TestLeaseEndsWithoutRenewal(t *testing.T) {
	rt := newRT()
	rt.block = make(chan struct{})
	a, _, c := setup(t, rt)
	b, _ := a.Reserve("desk", req("r", 1, 1024))
	ready(t, a, b.ID)
	if _, f := a.Start(b.ID, api.ExecRequest{Command: "x"}); f != nil {
		t.Fatal(f)
	}
	for runs := false; !runs; time.Sleep(time.Millisecond) { // else it is taken off before it has begun
		rt.mu.Lock()
		runs = rt.blocked > 0
		rt.mu.Unlock()
	}
	c.add(100 * time.Second)
	if _, f := a.RenewExec(b.ID, "", "", 0); f != nil {
		t.Fatal(f)
	}
	c.add(100 * time.Second)
	a.Tick()
	if _, f := a.RenewExec(b.ID, "", "", 0); f != nil {
		t.Fatal("renewed lease ended early")
	}
	if h := a.Status().History; len(h) != 0 {
		t.Fatalf("its command ended early: %+v", h)
	}
	c.add(121 * time.Second)
	a.Tick()
	gone(t, a, b.ID)
	if h := a.Status().History; len(h) != 1 || h[0].Result != "client-lost" {
		t.Fatalf("%+v", h)
	}
}

func TestKeptBoxOutlivesItsCaller(t *testing.T) {
	rt := newRT()
	rt.block = make(chan struct{})
	a, _, c := setup(t, rt)
	r := req("r", 1, 1024)
	r.Keep, r.HoldS = true, 3600
	b, _ := a.Reserve("desk", r)
	ready(t, a, b.ID)
	if _, f := a.Start(b.ID, api.ExecRequest{Command: "x"}); f != nil {
		t.Fatal(f)
	}
	if _, f := a.Start(b.ID, api.ExecRequest{Command: "y"}); f == nil || f.Code != "busy" {
		t.Fatal("two commands at once")
	}
	c.add(121 * time.Second)
	a.Tick()
	for range 100 {
		if s := a.Status(); len(s.History) == 1 {
			if s.History[0].Result != "client-lost" || len(s.Boxes) != 1 || s.Boxes[0].State != "idle" {
				t.Fatalf("%+v", s)
			}
			c.add(3601 * time.Second)
			a.Tick()
			gone(t, a, b.ID)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the command of a lost caller went on")
}

func TestStrainEvictsYoungestAndRefuses(t *testing.T) {
	a, h, c := setup(t, newRT())
	old, _ := a.Reserve("desk", req("a", 1, 1024))
	c.add(time.Second)
	young, _ := a.Reserve("desk", req("b", 1, 1024))
	ready(t, a, old.ID)
	ready(t, a, young.ID)
	h.mu.Lock()
	h.strain, h.memory = "busy", [2]int{1, 2}
	h.mu.Unlock()
	a.Tick()
	a.Tick()
	gone(t, a, young.ID)
	if _, f := a.Renew(old.ID, 0); f != nil {
		t.Fatal("evicted both at once")
	}
	if _, f := a.Reserve("desk", req("c", 1, 1024)); f == nil || f.Code != "pressured" {
		t.Fatal(f)
	}
	h.mu.Lock()
	h.strain, h.memory = "", [2]int{16000, 1000}
	h.mu.Unlock()
	a.Tick()
	c.add(61 * time.Second)
	a.Tick()
	if _, f := a.Reserve("desk", req("c", 1, 1024)); f != nil {
		t.Fatal(f)
	}
}

func TestNoTasksWithoutFirewall(t *testing.T) {
	a, h, _ := setup(t, newRT())
	x, _ := a.Reserve("desk", req("a", 1, 1024))
	y, _ := a.Reserve("desk", req("b", 1, 1024))
	ready(t, a, x.ID)
	ready(t, a, y.ID)
	h.mu.Lock()
	h.open = errors.New("no nft")
	h.mu.Unlock()
	if _, f := a.Reserve("desk", req("c", 1, 1024)); f == nil {
		t.Fatal("a task started without isolation")
	}
	a.Tick()
	gone(t, a, x.ID)
	gone(t, a, y.ID)
}

func TestCloseDuringCreate(t *testing.T) {
	rt := newRT()
	rt.slow = 100 * time.Millisecond
	a, _, _ := setup(t, rt)
	b, _ := a.Reserve("desk", req("a", 8, 1024))
	a.Close(b.ID, "stopped", "")
	if len(rt.boxes) != 0 || len(a.boxes) != 0 {
		t.Fatal("a container outlived its box")
	}
}

type fakeID map[string]string

func (f fakeID) Identify(_ context.Context, r string) (string, error) {
	if p := f[r]; p != "" {
		return p, nil
	}
	return "", errors.New("unknown")
}

func TestWhoMayTalk(t *testing.T) {
	a, _, _ := setup(t, newRT())
	h := a.Handler(false, fakeID{"100.64.0.1:5": "desk"})
	try := func(host, remote string, hdr map[string]string) int {
		r := httptest.NewRequest("GET", "/v1/status", nil)
		r.Host = host
		r.RemoteAddr = remote
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	ok := map[string]string{api.Header: "1"}
	if c := try("s1", "100.64.0.1:5", ok); c != 200 {
		t.Fatal("known machine:", c)
	}
	if c := try("s1", "100.64.0.9:5", ok); c != 403 {
		t.Fatal("stranger:", c)
	}
	if c := try("rebound.example:7733", "100.64.0.1:5", ok); c != 403 {
		t.Fatal("a page pointed here:", c)
	}
	if c := try("s1", "100.64.0.1:5", nil); c != 403 {
		t.Fatal("plain web request:", c)
	}
	if c := try("s1", "100.64.0.1:5", map[string]string{api.Header: "1", "Origin": "https://evil.example"}); c != 403 {
		t.Fatal("web page:", c)
	}
}

func TestTailscaleIdentity(t *testing.T) {
	who := `{"Node":{"StableID":"n1","Name":"desk."},"UserProfile":{"LoginName":"me@x"}}`
	dir, err := tempSock(t)
	if err != nil {
		t.Skip(err)
	}
	l := listenUnix(t, dir)
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, who) }))
	ts := &Tailscale{Socket: dir, Peers: []Peer{{"desk", "n1", "me@x"}}}
	if p, err := ts.Identify(context.Background(), "100.64.0.1:5"); err != nil || p != "desk" {
		t.Fatal(p, err)
	}
	for _, bad := range []string{
		`{"Node":{"StableID":"n2","Name":"desk."},"UserProfile":{"LoginName":"me@x"}}`,
		`{"Node":{"StableID":"n1"},"UserProfile":{"LoginName":"other@x"}}`,
		`{"Node":{"StableID":"n1","Tags":["tag:berth"]},"UserProfile":{"LoginName":"me@x"}}`,
		`{"Node":{"StableID":""},"UserProfile":{"LoginName":""}}`, `{}`, `nonsense`,
	} {
		who = bad
		if p, err := ts.Identify(context.Background(), "100.64.0.1:5"); err == nil {
			t.Fatalf("%s let in as %s", bad, p)
		}
	}
	l.Close()
	if _, err := ts.Identify(context.Background(), "100.64.0.1:5"); err == nil {
		t.Fatal("let in without an answer from tailscaled")
	}
}

func TestImages(t *testing.T) {
	c := &Config{Images: DefaultImages}
	for img, want := range map[string]bool{"base": true, "docker.io/library/node:22": true, "mcr.microsoft.com/playwright:v1.60.0-noble": true,
		"docker.io/evil/x": false, "--privileged": false, "docker.io/library/../evil/x": false, "localhost/berth/base": false, "node": false} {
		if c.ImageAllowed(img) != want {
			t.Errorf("%s: want %v", img, want)
		}
	}
}

func TestLogSurvivesReconnect(t *testing.T) {
	l, err := newExecLog(t.TempDir()+"/l", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	w := l.writer(api.FrameStdout)
	_, _ = w.Write([]byte("one\n"))
	var first strings.Builder
	if err := l.stream(context.Background(), &first, func() error { return nil }, 0, false); err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte("two\n"))
	l.finish([]byte("{}"))
	var rest strings.Builder
	_ = l.stream(context.Background(), &rest, func() error { return nil }, int64(first.Len()), true)
	if strings.Contains(rest.String(), "one") || !strings.Contains(rest.String(), "two") {
		t.Fatalf("%q", rest.String())
	}
}

func TestCloseReturnsOnlyWhenRoomIsFree(t *testing.T) {
	rt := newRT()
	rt.slow = 150 * time.Millisecond
	a, _, _ := setup(t, rt)
	b, _ := a.Reserve("desk", req("a", 4, 1024))
	go a.Close(b.ID, "stopped", "")
	time.Sleep(20 * time.Millisecond)
	a.Shutdown("bye") // the second caller must wait for the first
	if len(a.boxes) != 0 || len(rt.boxes) != 0 {
		t.Fatal("shutdown came back with a box still there")
	}
}

func TestStoppedBoxGivesCoresBackBeforeItsFilesAreDeleted(t *testing.T) {
	rt := newRT()
	rt.deleting = make(chan struct{})
	a, _, _ := setup(t, rt)
	r := req("a", a.Cfg.CPU, 1024)
	b, f := a.Reserve("desk", r)
	if f != nil {
		t.Fatal(f)
	}
	<-a.boxes[b.ID].ready
	_, _, _, before := a.freeLocked()
	for range 2 { // a repeated request is answered as well
		if f := a.Stop(b.ID, "stopped", ""); f != nil {
			t.Fatal(f)
		}
	}
	if s := a.Status(); len(s.Boxes) != 0 || s.Machine.CPUReserved != 0 || s.Machine.MemReserved != 0 {
		t.Errorf("%+v", s)
	}
	a.mu.Lock()
	if _, _, _, d := a.freeLocked(); d != before {
		t.Errorf("the disk is free before the files are gone: %d, %d", d, before)
	}
	a.mu.Unlock()
	if _, f := a.Reserve("desk", req("b", a.Cfg.CPU, 1024)); f != nil {
		t.Error(f)
	}
	close(rt.deleting)
	gone(t, a, b.ID)
}

func TestGuardKillsWhatHoldsTheMemory(t *testing.T) {
	rt := newRT()
	a, h, c := setup(t, rt)
	var ids []string
	rt.held = map[string]int{}
	for i, r := range []string{"a", "b", "c", "d"} {
		b, _ := a.Reserve("desk", req(r, 1, 1024))
		ready(t, a, b.ID)
		ids = append(ids, b.ID)
		rt.held[b.ID] = []int{900, 300, 200, 10}[i]
		c.add(time.Second)
	}
	h.has(1500, 1500)
	a.Guard()
	if len(rt.killedNow) != 0 {
		t.Fatal("killed without need")
	}
	h.has(1000, 1500)
	a.Guard()
	a.Guard() // what the first one holds is on its way back: enough
	if !slices.Equal(rt.killedNow, ids[:1]) {
		t.Fatal(rt.killedNow, ids)
	}
	gone(t, a, ids[0])
	h.has(800, 1500) // not even with that
	a.Guard()
	if h.has(1000, 1500); !slices.Equal(rt.killedNow, ids[:1]) {
		// 800+900 is enough again
		t.Fatal(rt.killedNow, ids)
	}
	c.add(guardPatience) // it did not come
	delete(rt.held, ids[0])
	a.Guard()
	a.Guard()
	if want := []string{ids[0], ids[1], ids[2]}; !slices.Equal(rt.killedNow, want) {
		t.Fatal(rt.killedNow, want)
	}
	c.add(guardPatience)
	a.Guard()
	if len(rt.killedNow) != 3 || rt.killedAll != 0 {
		t.Fatal("ended a task that holds next to nothing")
	}
	gone(t, a, ids[1])
	gone(t, a, ids[2])
	h.has(700, 1500)
	a.Guard()
	if rt.killedAll != 1 {
		t.Fatal("did not end everything at half the floor")
	}
	gone(t, a, ids[3])
	if _, f := a.Reserve("desk", req("e", 1, 1024)); f == nil || f.Code != "pressured" {
		t.Fatal("a new task right after", f)
	}
}

// Whatever holds the agent's lock, also a slow disk, must not hold up Guard. And the
// command that was killed is told as evicted, so that the client starts it elsewhere.
func TestGuardWaitsForNoLock(t *testing.T) {
	rt := newRT()
	rt.block, rt.code = make(chan struct{}), 137
	a, h, _ := setup(t, rt)
	b, _ := a.Reserve("desk", req("a", 1, 1024))
	ready(t, a, b.ID)
	id, f := a.Start(b.ID, api.ExecRequest{RequestID: "x", Command: "make", TimeoutS: 60})
	if f != nil {
		t.Fatal(f)
	}
	rt.mu.Lock()
	rt.held = map[string]int{b.ID: 900}
	rt.mu.Unlock()
	h.has(100, 1000)
	done := make(chan bool)
	a.mu.Lock()
	go func() { a.Guard(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Guard waits for the agent")
	}
	close(rt.block) // its end is noticed before anybody could say why
	a.mu.Unlock()
	gone(t, a, b.ID)
	a.mu.Lock()
	defer a.mu.Unlock()
	if d := a.history[len(a.history)-1]; d.ID != id || d.Result != "evicted" || d.ExitCode != 125 {
		t.Fatalf("%+v", d)
	}
}

func TestGuestGivesOnlyMemoryThatIsThere(t *testing.T) {
	a, h, _ := setup(t, newRT())
	a.Cfg.Class = "guest"
	h.has(5000, 1000)
	one, f := a.Reserve("desk", req("a", 1, 2048))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, one.ID)
	// 5000 are free, but the first task will want its 2048, and 1000 are for the services.
	if _, f := a.Reserve("desk", req("b", 1, 2048)); f == nil || f.Code != "pressured" || len(a.waiters) != 0 {
		t.Fatal(f, len(a.waiters))
	}
	if _, f := a.Reserve("desk", req("c", 1, 1900)); f != nil {
		t.Fatal(f)
	}
}

// What the first task holds already is no longer among the free memory: it counts once.
func TestGuestCountsHeldMemoryOnce(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	a.Cfg.Class = "guest"
	h.has(5000, 1000)
	one, _ := a.Reserve("desk", req("a", 1, 2048))
	ready(t, a, one.ID)
	rt.mu.Lock()
	rt.held = map[string]int{one.ID: 2000}
	rt.mu.Unlock()
	h.has(3000, 1000)
	if _, f := a.Reserve("desk", req("b", 1, 1960)); f == nil {
		t.Fatal("more than there is")
	}
	if _, f := a.Reserve("desk", req("b", 1, 1950)); f != nil {
		t.Fatal(f)
	}
	h.has(0, 0) // the kernel does not say
	if _, f := a.Reserve("desk", req("c", 1, 512)); f == nil {
		t.Fatal("a task without knowing the memory")
	}
}

// When everything is ended, a box that is only being made goes too, and its client hears
// why, so that it asks another server.
func TestGuardEndsWhatIsBeingMade(t *testing.T) {
	rt := newRT()
	rt.slow = 200 * time.Millisecond
	a, h, _ := setup(t, rt)
	b, _ := a.Reserve("desk", req("a", 1, 1024))
	h.has(100, 1000)
	a.Guard()
	if _, f := a.Wait(context.Background(), b.ID, 5*time.Second); f == nil || f.Code != "pressured" {
		t.Fatal(f)
	}
	gone(t, a, b.ID)
	a.mu.Lock()
	defer a.mu.Unlock()
	if d := a.history[len(a.history)-1]; d.ID != b.ID || d.Result != "evicted" {
		t.Fatalf("%+v", d)
	}
}

// The container of a box can be gone before anybody has marked the box.
func TestMakingFailsBecauseAllWasEnded(t *testing.T) {
	rt := newRT()
	rt.slow, rt.broken = 200*time.Millisecond, true
	a, _, _ := setup(t, rt)
	b, _ := a.Reserve("desk", req("a", 1, 1024))
	a.guard.Lock()
	a.allAt = a.Now()
	a.guard.Unlock()
	if _, f := a.Wait(context.Background(), b.ID, 5*time.Second); f == nil || f.Code != "pressured" {
		t.Fatal(f)
	}
	gone(t, a, b.ID)
	a.mu.Lock()
	defer a.mu.Unlock()
	if d := a.history[len(a.history)-1]; d.Result != "evicted" {
		t.Fatalf("%+v", d)
	}
}

// A command that ended well a moment before its box was taken has ended well.
func TestGuardLeavesASuccess(t *testing.T) {
	rt := newRT()
	rt.block = make(chan struct{})
	a, _, _ := setup(t, rt)
	b, _ := a.Reserve("desk", req("a", 1, 1024))
	ready(t, a, b.ID)
	_, _ = a.Start(b.ID, api.ExecRequest{RequestID: "x", Command: "make", TimeoutS: 60})
	a.markKilled(b.ID, a.Now(), "short of memory")
	close(rt.block)
	idle(t, a, b.ID)
	a.mu.Lock()
	defer a.mu.Unlock()
	if d := a.history[len(a.history)-1]; d.Result != "ok" || d.ExitCode != 0 {
		t.Fatalf("%+v", d)
	}
}

func TestNoTasksBeforeTheSelfTest(t *testing.T) {
	a, _, _ := setup(t, newRT())
	if err := os.WriteFile(unprovenPath(a.Dir), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	a.SetDrain(true)
	r := req("probe", 1, 512)
	r.Agent = "self-test"
	if _, f := a.Reserve("desk", r); f == nil {
		t.Fatal("somebody else calls itself self-test")
	}
	if _, f := a.Reserve("root", r); f != nil {
		t.Fatal(f)
	}
	a.SetDrain(false)
	if s := a.Status(); s.Machine.State != "draining" {
		t.Fatal(s.Machine.State)
	}
	if _, f := a.Reserve("desk", req("a", 1, 512)); f == nil || f.Code != "draining" || len(a.waiters) != 0 {
		t.Fatal(f, len(a.waiters)) // nobody queues here, or the self-test would wait for them
	}
	os.Remove(unprovenPath(a.Dir))
	if _, f := a.Reserve("desk", req("a", 1, 512)); f != nil {
		t.Fatal(f)
	}
}

func TestUnclaimedKeptBoxHasOnlyAShortLease(t *testing.T) {
	a, _, c := setup(t, newRT())
	r := req("r", 1, 1024)
	r.Keep, r.HoldS = true, 12*3600
	b, _ := a.Reserve("desk", r)
	<-a.boxes[b.ID].ready
	c.add(121 * time.Second)
	a.Tick()
	gone(t, a, b.ID)
}

func TestRepeatedExecRunsOnce(t *testing.T) {
	rt := newRT()
	rt.block = make(chan struct{})
	a, _, _ := setup(t, rt)
	b, _ := a.Reserve("desk", req("r", 1, 1024))
	ready(t, a, b.ID)
	x, f := a.Start(b.ID, api.ExecRequest{Command: "x", RequestID: "q"})
	y, g := a.Start(b.ID, api.ExecRequest{Command: "x", RequestID: "q"})
	if f != nil || g != nil || x != y || a.boxes[b.ID].execs != 1 {
		t.Fatal(x, y, f, g)
	}
	close(rt.block)
	idle(t, a, b.ID)
}

func TestResultSurvivesAFullDisk(t *testing.T) {
	l, err := newExecLog(t.TempDir()+"/l", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	l.f.Close() // every write fails from here on
	l.finish([]byte("{}"))
	var b strings.Builder
	_ = l.stream(context.Background(), &b, func() error { return nil }, 0, true)
	if k, p, err := api.ReadFrame(strings.NewReader(b.String())); err != nil || k != api.FrameExit || string(p) != "{}" {
		t.Fatal(k, p, err)
	}
}

func TestNothingOfTheCommandRunsWhileFilesAreTaken(t *testing.T) {
	for _, keep := range []bool{false, true} {
		rt := newRT()
		a, _, _ := setup(t, rt)
		h := a.Handler(true, nil)
		call := func(method, path string) {
			r := httptest.NewRequest(method, path, strings.NewReader(""))
			r.Host = "s1"
			r.Header.Set(api.Header, "1")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != 200 {
				t.Fatal(method, path, w.Code, w.Body)
			}
		}
		q := req("r", 1, 1024)
		q.Keep = keep
		b, f := a.Reserve("desk", q)
		if f != nil {
			t.Fatal(f)
		}
		_, _ = a.Wait(context.Background(), b.ID, time.Second)
		call("PUT", "/v1/box/"+b.ID+"/tree")
		if rt.kills != 0 {
			t.Fatal("killed while the files were sent")
		}
		if _, f := a.Start(b.ID, api.ExecRequest{Command: "x", TimeoutS: 5}); f != nil {
			t.Fatal(f)
		}
		idle(t, a, b.ID)
		call("GET", "/v1/box/"+b.ID+"/tree?path=out")
		if want := map[bool]int{false: 1, true: 0}[keep]; rt.kills != want {
			t.Fatalf("kept %v: killed %d times, want %d", keep, rt.kills, want)
		}
		// The client left while the files were packed.
		rt.block = make(chan struct{})
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		r := httptest.NewRequestWithContext(ctx, "GET", "/v1/box/"+b.ID+"/tree?path=out", nil)
		r.Host = "s1"
		r.Header.Set(api.Header, "1")
		h.ServeHTTP(httptest.NewRecorder(), r)
		cancel()
		if rt.packKills != 1 {
			t.Fatalf("kept %v: the packing goes on without a reader", keep)
		}
	}
}

func TestGuestTakesNoForeignCode(t *testing.T) {
	a, _, _ := setup(t, newRT())
	yes, no := true, false
	for _, c := range []struct {
		class, image string
		foreign      *bool
		ok           bool
	}{
		{"primary", BaseName, &yes, true},
		{"primary", BaseName, nil, true},
		{"primary", "docker.io/library/redis", &no, true},
		{"guest", BaseName, &no, true},
		{"guest", BaseName, &yes, false},
		{"guest", BaseName, nil, false}, // a client from before the question
		{"guest", "docker.io/library/redis", &no, false},
	} {
		a.Cfg.Class, a.Cfg.Images = c.class, DefaultImages
		r := req("r", 1, 1024)
		r.Foreign, r.Image = c.foreign, c.image
		if f := a.check(&r); c.ok && f != nil || !c.ok && (f == nil || f.Code != "never-fits") {
			t.Errorf("%+v: %v", c, f)
		}
	}
}

// Services that wait for the processor keep new tasks out; the ones that run stay.
func TestStrainWithoutEviction(t *testing.T) {
	a, h, c := setup(t, newRT())
	b, _ := a.Reserve("desk", req("a", 1, 512))
	ready(t, a, b.ID)
	h.mu.Lock()
	h.strain = "stay"
	h.mu.Unlock()
	for range 5 {
		c.add(9 * time.Second)
		a.Renew(b.ID, 0)
		a.Tick()
	}
	time.Sleep(20 * time.Millisecond)
	if s := a.Status(); len(s.Boxes) != 1 || s.Machine.State != "pressured" {
		t.Fatalf("%+v", s.Machine)
	}
	if _, f := a.Reserve("desk", req("b", 1, 512)); f == nil || f.Code != "pressured" {
		t.Fatal(f)
	}
}

// The list of Macs outlives the agent, and a silent one leaves it only when somebody says so.
func TestMacsStay(t *testing.T) {
	a, _, c := setup(t, newRT())
	a.ReportClient(api.Machine{Name: "laptop", CPUTotal: 8})
	a.ReportClient(api.Machine{Name: "desk", CPUTotal: 10})
	c.add(20 * time.Second)
	a.ReportClient(api.Machine{Name: "desk", CPUTotal: 10})
	at := c.now().UnixMilli()
	a.Shutdown("test")
	start := func() *Agent {
		b, err := New(a.Cfg, newRT(), a.Host, a.Dir, a.LogDir, []int{0, 1, 2, 3, 4, 5, 6, 7})
		if err != nil {
			t.Fatal(err)
		}
		b.Now = c.now
		return b
	}
	b := start()
	got := map[string]api.Machine{}
	for _, m := range b.Status().Clients {
		got[m.Name] = m
	}
	if len(got) != 2 || got["laptop"].CPUTotal != 8 || got["desk"].LastSeenMS != at || got["laptop"].LastSeenMS != at-20_000 {
		t.Fatal(got)
	}
	c.add(80 * time.Second)
	if f := b.ForgetMac("desk"); f == nil || f.Code != "busy" {
		t.Fatal("it would be back at once", f)
	}
	if f := b.ForgetMac("laptop"); f != nil {
		t.Fatal(f)
	}
	if f := b.ForgetMac("laptop"); f == nil || f.Code != "not-found" {
		t.Fatal(f)
	}
	if l := start().Status().Clients; len(l) != 1 || l[0].Name != "desk" {
		t.Fatal(l)
	}
}

// orderRT is a server whose podman takes its time to give up a box that is called off.
type orderRT struct {
	*fakeRT
	making atomic.Bool
	early  atomic.Int32
}

func (o *orderRT) Create(ctx context.Context, s BoxSpec) error {
	o.making.Store(true)
	defer o.making.Store(false)
	<-ctx.Done()
	time.Sleep(20 * time.Millisecond)
	return ctx.Err()
}

func (o *orderRT) Destroy(id string, stopped func()) error {
	if o.making.Load() {
		o.early.Add(1)
	}
	return o.fakeRT.Destroy(id, stopped)
}

// Podman cut off in the middle of a new box may leave the images mounted in it, and to remove
// the box at that moment deletes them. So nothing is removed that is still being made.
func TestNothingIsRemovedWhileItIsMade(t *testing.T) {
	a, _, _ := setup(t, &fakeRT{boxes: map[string]BoxSpec{}})
	rt := &orderRT{fakeRT: a.RT.(*fakeRT)}
	a.RT = rt
	for i := range 40 {
		b, f := a.Reserve("desk", req("r"+strconv.Itoa(i), 1, 1024))
		if f != nil {
			t.Fatal(f)
		}
		if i%2 == 0 { // half of them before the box is even begun
			time.Sleep(2 * time.Millisecond)
		}
		if f := a.Stop(b.ID, "stopped", "test"); f != nil {
			t.Fatal(f)
		}
	}
	if n := rt.early.Load(); n > 0 {
		t.Fatalf("%d of 40 boxes were removed while podman was still making them", n)
	}
}
