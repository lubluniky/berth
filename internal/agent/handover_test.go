package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/lubluniky/berth/internal/api"
)

// carried is a runtime without containers whose commands could go on.
type carried struct{ *fakeRT }

func (carried) Resume(context.Context, *Child, ExecSpec) (int, error) { return 0, nil }
func (carried) Carry() ([]byte, error)                                { return []byte(`{}`), nil }
func (carried) Adopt([]byte) error                                    { return nil }
func (carried) Under(*gate)                                           {}

// anew are the fields that the next agent makes itself, each for its reason. Any other field
// has to arrive as it was.
var anew = map[string]string{
	"execState.brief":     "after adoption, use normal queue order until the next command",
	"execState.coreRule":  "record only, the new agent cannot attest to an earlier grant",
	"BoxSpec.cacheNote":   "output pointer only on Create's local copy",
	"Box.CacheNote":       "creation notice for the client only, omitted for live downgrades",
	"Box.MemoryStep":      "admission notice for the client only, omitted for live downgrades",
	"Box.MemBookedMB":     "computed only for status, omitted for live downgrades",
	"boxState.pastMB":     "recomputed from local history; inherited tmpfs stays fixed",
	"boxState.quietCPU":   "measure a new interval before releasing idle memory",
	"execState.pastMB":    "recomputed from local history",
	"execState.width":     "measure fresh CPU intervals after adoption",
	"boxState.memoryWake": "made by the new memory watcher",
	"Agent.notifications": "reopen memory.events on resume",
	"boxState.ready":      "closed", "boxState.cancel": "made", "boxState.stopped": "made", "boxState.gone": "made", "boxState.filling": "nobody fills it at rest",
	"boxState.procs": "measured", "boxState.moving": "nothing moves at rest", "boxState.saving": "is begun once more", "boxState.sweeping": "a lock",
	"boxState.cur": "compared by itself", "boxState.prep": "", "boxState.mine": "", "boxState.queue": "",
	"execState.box": "the box", "execState.cancel": "made", "execState.ctx": "made", "execState.log": "compared by itself", "execState.finished": "made",
	"execState.pass": "made by resume", "execState.child": "compared by itself", "execState.crash": "compared by itself",
	"waiter.ask": "compared as text", "waiter.sending": "nobody sends at rest", "waiter.left": "made when needed",
	"execLog.mu": "a lock", "execLog.f": "opened", "execLog.change": "made", "execLog.path": "made from the id",
	"Agent.Cfg": "from the disk", "Agent.RT": "made", "Agent.Host": "made", "Agent.Dir": "given", "Agent.LogDir": "given", "Agent.Now": "given", "Agent.cores": "given", "Agent.physical": "read from the host topology",
	"Agent.mu": "a lock", "Agent.boxes": "compared by itself", "Agent.taken": "made", "Agent.waiters": "compared by itself", "Agent.history": "from the disk",
	"Agent.appended": "only when to shorten a file", "Agent.saved": "only when to save next", "Agent.logs": "compared by itself", "Agent.persist": "from the disk", "Agent.owners": "from the disk, in files of its own: an older version refuses new fields here",
	"Agent.ending": "is empty, or there is no next one", "Agent.guard": "a lock", "Agent.rec": "from the disk", "Agent.fs": "made", "Agent.crashes": "made",
	"Agent.book": "from the disk", "Agent.extraCores": "a constant", "Agent.extraMem": "a constant", "Agent.hears": "begins anew", "Agent.kept": "from the disk", "Agent.trees": "from the disk",
	"Agent.gate": "open", "Agent.swapping": "a lock", "Agent.swapped": "one more", "Agent.busy": "measured", "Agent.at": "measured",
}

var things atomic.Int64

// fill gives everything a value of its own, private fields included.
func fill(v reflect.Value) {
	if !v.CanSet() {
		v = reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
	}
	n := things.Add(1)
	switch x := v.Addr().Interface().(type) {
	case *time.Time:
		*x = time.UnixMilli(1_800_000_000_000 + n*1000).UTC()
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString(fmt.Sprint("s", n))
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int64, reflect.Int32:
		v.SetInt(n)
	case reflect.Uint8:
		v.SetUint(uint64(n % 200))
	case reflect.Float64:
		v.SetFloat(float64(n) + 0.5)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 2, 2))
		for i := range 2 {
			fill(v.Index(i))
		}
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		k, e := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fill(k)
		fill(e)
		v.SetMapIndex(k, e)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if _, ok := anew[v.Type().Name()+"."+f.Name]; !ok && !under(v.Type(), f.Name) {
				fill(v.Field(i))
			}
		}
	default:
		panic("cannot fill " + v.Type().String())
	}
}

// under finds fields of embedded parts, which are listed with the whole.
func under(t reflect.Type, name string) bool {
	for whole, parts := range map[string][]string{"boxState": {"hands", "will"}, "execState": {"inLine"}, "Agent": {"felt"}} {
		if _, ok := anew[whole+"."+name]; ok && slices.Contains(parts, t.Name()) {
			return true
		}
	}
	return false
}

// differ names what is not the same in two values of a kind.
func differ(at string, x, y reflect.Value) (l []string) {
	t := x.Type()
	if t.Kind() == reflect.Struct && t != reflect.TypeFor[time.Time]() {
		for i := range t.NumField() {
			f := t.Field(i)
			if _, ok := anew[t.Name()+"."+f.Name]; ok || under(t, f.Name) {
				continue
			}
			l = append(l, differ(at+"."+f.Name, x.Field(i), y.Field(i))...)
		}
		return
	}
	get := func(v reflect.Value) any {
		if !v.CanInterface() {
			v = reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
		}
		if tm, ok := v.Interface().(time.Time); ok {
			return tm.UnixNano()
		}
		return v.Interface()
	}
	if a, b := get(x), get(y); !reflect.DeepEqual(a, b) {
		l = append(l, fmt.Sprintf("%s: %v became %v", at, a, b))
	}
	return
}

// Everything that an agent knows only by heart arrives at the next one. A field that is new
// and not handed over fails here, unless it is said why.
func TestHandoverForgetsNothing(t *testing.T) {
	a, _, _ := setup(t, newRT())
	a.RT = carried{newRT()}
	pipe := func() *os.File {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close(); w.Close() })
		return r
	}
	newLog := func(id string) *execLog {
		l, err := newExecLog(filepath.Join(a.LogDir, id+".log"), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		a.logs[id] = l
		return l
	}
	mk := func(b *boxState, id string) *execState {
		e := &execState{}
		fill(reflect.ValueOf(e).Elem())
		e.id, e.box, e.log, e.crash, e.done = id, b, newLog(id), &crashRun{what: "node: " + id}, nil
		_, _ = e.log.writer(api.FrameStdout).Write([]byte("out of " + id))
		return e
	}
	b := &boxState{}
	fill(reflect.ValueOf(b).Elem())
	b.ID, b.spec.ID, b.State = "s1-abcdef", "s1-abcdef", "running"
	b.closing, b.stopped, b.Keep = false, make(chan struct{}), true
	b.cur, b.prep, b.mine = mk(b, "s1-abcdef.2"), mk(b, "s1-abcdef.0"), mk(b, "s1-abcdef")
	b.queue = []*execState{mk(b, "s1-abcdef.3"), mk(b, "s1-abcdef.4")}
	b.cur.coreRule = "use"
	b.queue[0].brief = true
	b.cur.child = &Child{PID: 11, Out: pipe(), Err: pipe()}
	b.prep.child = &Child{PID: 12, Out: pipe(), Err: pipe()}
	b.mine.done = &api.Done{ID: b.mine.id, Result: "ok"}
	b.mine.log.finish([]byte(`{}`))
	a.boxes[b.ID] = b
	w := &waiter{}
	fill(reflect.ValueOf(w).Elem())
	a.waiters[w.RequestID] = w
	fill(reflect.ValueOf(&a.killed).Elem())
	for _, f := range []string{"steps", "strain", "calm", "evicted", "allAt"} {
		fill(reflect.ValueOf(a).Elem().FieldByName(f))
	}
	for f := range reflect.ValueOf(a).Elem().NumField() {
		n := reflect.TypeFor[Agent]().Field(f).Name
		if _, ok := anew["Agent."+n]; !ok && !slices.Contains([]string{"steps", "strain", "calm", "evicted", "allAt", "killed", "felt"}, n) {
			t.Errorf("Agent.%s is new: hand it over, or say in this test why not", n)
		}
	}

	fd := 100
	a.mu.Lock()
	h, err := a.stateLocked(func(*os.File) (int, error) { fd++; return fd, nil })
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	j, _ := json.Marshal(h)
	h2, err := readHandover(j)
	if err != nil {
		t.Fatal(err)
	}
	if got := h2.files(); !slices.Equal(got, []int{101, 102, 103, 104, 105, 106, 107, 108, 109}) {
		t.Error("descriptors:", got)
	}
	// What was written of a frame that was never whole goes.
	if f, err := os.OpenFile(b.cur.log.path, os.O_APPEND|os.O_WRONLY, 0); err == nil {
		_, _ = f.WriteString("half")
		f.Close()
	}
	n, _, _ := setup(t, newRT())
	n.RT, n.LogDir = carried{newRT()}, a.LogDir
	for i := range h2.Boxes[0].Commands { // files of this test instead of those numbers
		if x := &h2.Boxes[0].Commands[i]; x.PID != 0 {
			for _, p := range []*int{&x.Out, &x.Err} {
				if *p <= 100 {
					t.Error("no pipe came along:", *p)
				}
				*p = dup(t, pipe())
			}
		}
	}
	for i := range h2.Logs {
		x := &h2.Logs[i]
		if x.File == 0 {
			t.Errorf("%s: its file did not come along", x.ID)
		}
		if x.File != 0 {
			f, err := os.OpenFile(filepath.Join(a.LogDir, x.ID+".log"), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			x.File = dup(t, f)
		}
	}
	if err := n.adopt(h2); err != nil {
		t.Fatal(err)
	}
	c := n.boxes[b.ID]
	if c == nil {
		t.Fatal("no box")
	}
	// What stays behind on purpose, because an older agent would not take over with it.
	for _, x := range []*api.Waited{&b.tally.all, &b.tally.next, &b.cur.waited, &b.prep.waited, &b.mine.waited, &b.queue[0].waited, &b.queue[1].waited} {
		*x = older(*x)
	}
	b.tally.heldTo, b.tally.sends, b.tally.coreS, b.tally.memGBS, w.sent = time.Time{}, 0, 0, 0, api.Waited{}
	w.lacks = []string{api.WaitFiles} // this is how it says that its files are on their way
	at := func(v any) reflect.Value { return reflect.ValueOf(v).Elem() }
	bad := differ("box", at(b), at(c))
	if c.queue[0].brief {
		t.Error("an adopted request must wait in order")
	}
	if c.cur.coreRule != "" {
		t.Error("an adopted command must not be attributed to a new admission rule")
	}
	pairs := [][2]*execState{{b.cur, c.cur}, {b.prep, c.prep}, {b.mine, c.mine}}
	if len(c.queue) != 2 {
		t.Fatal("the queue:", len(c.queue))
	}
	for i := range b.queue {
		pairs = append(pairs, [2]*execState{b.queue[i], c.queue[i]})
	}
	for _, p := range pairs {
		bad = append(bad, differ(p[0].id, at(p[0]), at(p[1]))...)
		bad = append(bad, differ(p[0].id+" log", at(p[0].log), at(p[1].log))...)
		if p[1].crash.what != p[0].crash.what || p[1].box != c || n.logs[p[0].id] != p[1].log {
			bad = append(bad, p[0].id+": its crash, box or log")
		}
		if fi, err := os.Stat(p[1].log.path); err != nil || fi.Size() != p[1].log.size {
			bad = append(bad, fmt.Sprint(p[0].id, ": the log on the disk: ", fi, err))
		}
	}
	if c.cur.child == nil || c.cur.child.PID != 11 || c.prep.child == nil || c.prep.child.PID != 12 || c.mine.child != nil {
		bad = append(bad, "the children")
	}
	select {
	case <-c.mine.finished:
	default:
		bad = append(bad, "a command that has ended counts as running")
	}
	if v := n.waiters[w.RequestID]; v == nil {
		bad = append(bad, "the one who waits")
	} else {
		bad = append(bad, differ("waiter", at(w), at(v))...)
		x, _ := json.Marshal(w.ask)
		if y, _ := json.Marshal(v.ask); !bytes.Equal(x, y) {
			bad = append(bad, "what it asks for")
		}
	}
	for _, f := range []string{"steps", "strain", "calm", "evicted", "allAt", "killed"} {
		bad = append(bad, differ("agent."+f, at(a).FieldByName(f), at(n).FieldByName(f))...)
	}
	if n.swapped != 1 {
		bad = append(bad, "the count")
	}
	if len(bad) > 0 {
		t.Error(strings.Join(bad, "\n"))
	}

	j = bytes.Replace(j, []byte(`"strain"`), []byte(`"strainge"`), 1)
	if _, err := readHandover(j); err == nil {
		t.Error("something unknown was taken for nothing")
	}
	f := h.Logs[0].File
	h.Logs[0].File = 0
	if err := h.check(); err == nil {
		t.Error("an output without its file was accepted")
	}
	h.Logs[0].File = f
	h.Format++
	j, _ = json.Marshal(h)
	if _, err := readHandover(j); err == nil {
		t.Error("another format was read")
	}
}

// At rest nothing is under way: requests wait, steps end with all that follows from them.
func TestGate(t *testing.T) {
	t.Parallel()
	g := &gate{}
	g.join()
	if g.close(5*time.Millisecond, 20*time.Millisecond) {
		t.Fatal("a step is under way")
	}
	in := make(chan struct{})
	go func() { g.enter(); close(in) }()
	select {
	case <-in:
		t.Fatal("a request got in")
	case <-time.After(20 * time.Millisecond):
	}
	g.join() // what the step begins gets in
	g.leave()
	time.AfterFunc(20*time.Millisecond, g.leave)
	if !g.close(time.Second, 5*time.Second) || !g.seal(false) {
		t.Fatal("no rest")
	}
	more := make(chan struct{})
	go func() { g.join(); close(more) }()
	select {
	case <-more:
		t.Fatal("something began at rest")
	case <-time.After(20 * time.Millisecond):
	}
	g.open()
	<-more
	<-in
	g.leave()
	g.leave()
	g.enterSoft()
	if begun := time.Now(); !g.close(30*time.Millisecond, 5*time.Second) || time.Since(begun) < 30*time.Millisecond || time.Since(begun) > time.Second {
		t.Fatal("a transfer holds it up for its time and no longer")
	}
	if g.seal(false) || !g.seal(true) {
		t.Fatal("only the transfer is under way")
	}
	g.open()
	g.leaveSoft()

	// A command is a step at its start and from its end on.
	p := newPass(g)
	p.runs()
	if g.underWay() != 0 {
		t.Fatal("it runs by itself")
	}
	p.ends()
	p.runs() // late word of its start
	p.ends()
	if g.underWay() != 1 {
		t.Fatal("its end is a step")
	}
	p.over()
	p.over()
	if g.underWay() != 0 {
		t.Fatal("it is over")
	}
}

func dup(t *testing.T, f *os.File) int {
	r, err := f.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	if e := r.Control(func(fd uintptr) { n, err = syscall.Dup(int(fd)) }); e != nil || err != nil {
		t.Fatal(e, err)
	}
	return n
}

type slowSweep struct {
	carried
	begun, end chan struct{}
}

func (s slowSweep) KillAll(string) error {
	close(s.begun)
	<-s.end
	return errors.New("not all are gone")
}

// While the rest of a command is being ended nobody takes over: it would count as done.
func TestSwapWaitsForSweep(t *testing.T) {
	rt := slowSweep{carried{newRT()}, make(chan struct{}), make(chan struct{})}
	a, _, _ := setup(t, rt.fakeRT)
	a.RT = rt
	b, f := a.Reserve("mac", req("r", 1, 500))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	if _, f := a.Start(b.ID, api.ExecRequest{Command: "build", RequestID: "build"}); f != nil {
		t.Fatal(f)
	}
	idle(t, a, b.ID)
	done := make(chan error, 1)
	go func() { done <- a.endRest(a.boxes[b.ID]) }()
	<-rt.begun
	if a.gate.close(0, 50*time.Millisecond) {
		t.Error("it did not wait")
	}
	a.gate.open()
	close(rt.end)
	if err := <-done; err == nil {
		t.Error("no error")
	}
	if !a.gate.close(0, time.Second) {
		t.Error("it waits for ever")
	}
	a.gate.open()
}

// doorRT lets something happen once, just before the agent takes its lock for a new task.
type doorRT struct {
	*fakeRT
	then func()
}

func (r *doorRT) Weigh() map[string]int {
	if then := r.then; then != nil {
		r.then = nil
		then()
	}
	return r.fakeRT.Weigh()
}

// Setup counts the tasks and then restarts the agent. None may come in between.
func TestShutDoor(t *testing.T) {
	tasks := func(a *Agent) func() (int, error) {
		return func() (int, error) { return len(a.Status().Boxes), nil }
	}
	var err error
	marked := func(a *Agent) bool { return a.unproven() }

	a, _, _ := setup(t, newRT())
	if err := shutDoor(a.Dir, tasks(a), false); err != nil || !marked(a) {
		t.Fatal("an empty server was not shut:", err)
	}
	if _, f := a.Reserve("desk", req("late", 1, 512)); f == nil || f.Code != "draining" {
		t.Fatal("a task came in behind the count:", f)
	}
	if err := shutDoor(a.Dir, func() (int, error) { return 1, nil }, false); err == nil || !marked(a) {
		t.Fatal("the mark of another setup must stay:", err)
	}

	a, _, _ = setup(t, newRT())
	b, f := a.Reserve("desk", req("first", 1, 512))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	if err := shutDoor(a.Dir, tasks(a), false); err == nil || marked(a) {
		t.Fatal("it must refuse and open again:", err)
	}
	if err := shutDoor(a.Dir, func() (int, error) { return 0, errors.New("no answer") }, false); err == nil || marked(a) {
		t.Fatal("no answer is not an empty server:", err)
	}
	if err := shutDoor(a.Dir, tasks(a), true); err == nil || !marked(a) {
		t.Fatal("a restart is owed, the door stays shut:", err)
	}

	// Setup comes while a request is being looked at.
	a, _, _ = setup(t, newRT())
	late := &doorRT{fakeRT: a.RT.(*fakeRT)}
	late.then = func() { err = shutDoor(a.Dir, tasks(a), false) }
	err = errors.New("nobody came")
	a.RT = late
	if _, f = a.Reserve("desk", req("race", 1, 512)); err != nil || f == nil {
		t.Fatalf("setup found the server empty (%v), and a task came in after that", err)
	}
}

// Only what holds now decides whether the agent starts anew.
func TestRestartOwed(t *testing.T) {
	runs := func(on bool, err error) func() (bool, error) { return func() (bool, error) { return on, err } }
	silent := errors.New("no bus")
	for _, c := range []struct {
		name            string
		marked, changed bool
		active          func() (bool, error)
		want            bool
		err             error
	}{
		{"it runs and nothing changed", false, false, runs(true, nil), false, nil},
		{"it does not run", false, false, runs(false, nil), true, nil},
		{"nobody knows", false, false, runs(false, silent), true, silent},
		{"changed", false, true, runs(true, nil), true, nil},
		{"marked before", true, false, runs(true, nil), true, nil},
	} {
		dir := t.TempDir()
		if c.marked {
			if err := os.WriteFile(unprovenPath(dir), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := restartOwed(dir, c.changed, c.active); err != c.err || err == nil && got != c.want {
			t.Errorf("%s: %v, %v", c.name, got, err)
		}
	}
}

// Whoever reads an output when it is removed gets the rest of it, and then the file is closed.
func TestRemovedOutputIsReadToItsEnd(t *testing.T) {
	l, err := newExecLog(filepath.Join(t.TempDir(), "l"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	one, two := bytes.Repeat([]byte("1"), 1000), bytes.Repeat([]byte("2"), 1000)
	l.add(api.FrameStdout, one)
	l.add(api.FrameStdout, two)
	var got bytes.Buffer
	first := true
	w := writerFunc(func(p []byte) (int, error) {
		if first {
			first = false
			l.remove()
		}
		return got.Write(p)
	})
	if err := l.stream(t.Context(), w, func() error { return nil }, 0, true); err != nil {
		t.Fatal(err)
	}
	if got.Len() != 2*(5+1000) {
		t.Errorf("%d bytes came", got.Len())
	}
	if _, err := l.f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Error("the file stayed open:", err)
	}
	if err := l.stream(t.Context(), w, func() error { return nil }, 0, true); !errors.Is(err, os.ErrNotExist) {
		t.Error("read after it was removed:", err)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// e157544 rejects any field it does not recognise. A client notice is
// not needed to continue a box, and must not prevent a live downgrade.
func TestHandoverCacheNoteRollback(t *testing.T) {
	a, _, _ := setup(t, newRT())
	b := &boxState{Box: api.Box{ID: "s1-abcdef", State: "idle", CacheNote: "new shared cache"}}
	h, err := a.held(b, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(h.Box)
	if err != nil {
		t.Fatal(err)
	}
	var old struct {
		api.MemoryGrowth
		ID         string  `json:"id"`
		Machine    string  `json:"machine"`
		State      string  `json:"state"`
		Error      string  `json:"error,omitempty"`
		Agent      string  `json:"agent"`
		Client     string  `json:"client"`
		Project    string  `json:"project"`
		Command    string  `json:"command"`
		Image      string  `json:"image"`
		Keep       bool    `json:"keep"`
		CPU        int     `json:"cpu"`
		CPUs       string  `json:"cpus"`
		MemMB      int     `json:"mem_mb"`
		DiskGB     int     `json:"disk_gb"`
		Files      string  `json:"files"`
		CPUUsed    float64 `json:"cpu_used"`
		MemUsedMB  int     `json:"mem_used_mb"`
		DiskUsedMB int     `json:"disk_used_mb"`
		CreatedMS  int64   `json:"created_ms"`
		StartedMS  int64   `json:"started_ms"`
		ExpiresMS  int64   `json:"expires_ms"`
		IdleMS     int64   `json:"idle_ms,omitempty"`
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&old); err != nil {
		t.Fatal(err)
	}
	if old.ID != b.ID || old.State != b.State || b.CacheNote == "" {
		t.Fatal("lost the box or changed the live copy")
	}
}
