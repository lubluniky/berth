package agent

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// coreRT is a container engine that watches over cores. It knows what each box may really
// use, which is not what the agent believes: a change takes a moment, and can fail half way.
type coreRT struct {
	*fakeRT
	mu    sync.Mutex
	on    map[string][]int // cores that a box has for itself; nil when it is set aside
	want  map[string]int
	dead  map[string]chan struct{}
	take  time.Duration                     // of a change
	fails func(id string, cpus []int) error // it does nothing then
	half  bool                              // or it fails after the change
	began map[string]time.Time              // command -> when it really started
	ran   map[string][]int                  // and on which cores
	wrong []string
	rms   []string                                  // what the agent itself removed in a box
	uses  func(id string) (cores float64, own bool) // set: boxes may share, except those of their own
}

func newCoreRT() *coreRT {
	return &coreRT{fakeRT: newRT(), on: map[string][]int{}, want: map[string]int{}, dead: map[string]chan struct{}{}, take: 10 * time.Millisecond,
		began: map[string]time.Time{}, ran: map[string][]int{}}
}

func (c *coreRT) check() {
	owner := map[int]string{}
	for id, cpus := range c.on {
		for _, n := range cpus {
			if o := owner[n]; o != "" && !c.mayShare(o, id) {
				c.wrong = append(c.wrong, fmt.Sprintf("core %d belongs to %s and %s", n, o, id))
			}
			owner[n] = id
		}
	}
}

func (c *coreRT) mayShare(a, b string) bool {
	if c.uses == nil {
		return false
	}
	_, x := c.uses(a)
	_, y := c.uses(b)
	return !x && !y
}

func (c *coreRT) Create(ctx context.Context, s BoxSpec) error {
	time.Sleep(c.slow)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dead[s.ID] = make(chan struct{})
	c.on[s.ID] = nil
	if !s.Late {
		c.on[s.ID] = s.CPUs
	}
	c.check()
	return nil
}

func (c *coreRT) SetCores(id string, cpus []int) error {
	c.mu.Lock()
	fails, half := c.fails, c.half
	c.mu.Unlock()
	time.Sleep(c.take)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dead[id] == nil {
		return errors.New("no such container")
	}
	var err error
	if fails != nil {
		err = fails(id, cpus)
	}
	if err == nil || half {
		c.on[id] = slices.Clone(cpus)
		c.check()
	}
	return err
}

// Exec takes a command like "name 30s": it runs for so long.
func (c *coreRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if e.Args[0] != "box-exec" {
		return 0, nil
	}
	if strings.HasPrefix(e.Args[1], "rm -f ") {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.rms = append(c.rms, e.Args[1])
		return 0, nil
	}
	name, long, _ := strings.Cut(e.Args[1], " ")
	d, err := time.ParseDuration(long)
	if err != nil {
		return 2, nil
	}
	c.mu.Lock()
	dead := c.dead[id]
	c.began[name], c.ran[name] = time.Now(), slices.Clone(c.on[id])
	if n := c.want[id]; n > 0 && len(c.on[id]) != n && name != "own" {
		c.wrong = append(c.wrong, fmt.Sprintf("%s runs on cores %v instead of %d", name, c.on[id], n))
	}
	c.mu.Unlock()
	if dead == nil {
		return -1, errors.New("no such container")
	}
	if e.Begun != nil {
		e.Begun()
	}
	select {
	case <-time.After(d):
		return c.code, nil
	case <-dead:
		return 137, nil
	case <-ctx.Done():
		return -1, ctx.Err()
	}
}

func (c *coreRT) Destroy(id string, stopped func()) error {
	time.Sleep(c.take)
	c.mu.Lock()
	if d := c.dead[id]; d != nil {
		close(d)
	}
	delete(c.dead, id)
	delete(c.on, id)
	c.mu.Unlock()
	if stopped != nil {
		stopped()
	}
	return nil
}

// KillNow ends all processes at once. The box itself stays, dead.
func (c *coreRT) KillNow(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d := c.dead[id]; d != nil {
		close(d)
		delete(c.dead, id)
	}
	return c.fakeRT.KillNow(id)
}

func (c *coreRT) cleaned() []string { c.mu.Lock(); defer c.mu.Unlock(); return slices.Clone(c.rms) }

func (c *coreRT) start(name string) time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.began[name] }

// yard is a server with cores to hand out, in a time of its own.
type yard struct {
	*testing.T
	*Agent
	rt   *coreRT
	host *fakeHost
	from time.Time
	beat sync.Mutex // held by a heartbeat, and while there is another agent
}

// inYard runs f with a server whose heartbeat goes on until f returns.
func inYard(t *testing.T, cpu int, f func(y *yard)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		y := &yard{T: t, rt: newCoreRT(), host: &fakeHost{}, from: time.Now()}
		y.open(cpu)
		ctx, stop := context.WithCancel(context.Background())
		over := make(chan struct{})
		go func() {
			defer close(over)
			for tick := time.NewTicker(2 * time.Second); ; {
				select {
				case <-tick.C:
					y.beat.Lock()
					y.Tick()
					y.beat.Unlock()
				case <-ctx.Done():
					return
				}
			}
		}()
		f(y)
		y.settle()
		stop()
		<-over
		y.Shutdown("the test is over")
		synctest.Wait()
		for _, w := range y.rt.wrong {
			t.Error(w)
		}
	})
}

func (y *yard) open(cpu int) {
	cores := make([]int, cpu)
	for i := range cores {
		cores[i] = i + 1
	}
	dir := y.TempDir()
	if y.Agent != nil {
		dir = y.Dir
	}
	a, err := New(&Config{Name: "t", Class: "primary", CPU: cpu, MemMB: 65536, DiskGB: 1000}, y.rt, y.host, dir, y.TempDir(), cores)
	if err != nil {
		y.Fatal(err)
	}
	y.Agent = a
}

// settle waits until nothing is on its way any more, and looks at what came out.
func (y *yard) settle() {
	y.Helper()
	time.Sleep(3 * y.rt.take)
	synctest.Wait()
	y.stands()
}

// stands is the rule of the whole queue: no core has two owners, and nobody waits for cores
// that are there. Only who has waited for over two minutes may keep them from younger ones.
func (y *yard) stands() {
	y.Helper()
	y.mu.Lock()
	defer y.mu.Unlock()
	now := y.Now()
	owner := map[int]string{}
	free := y.Cfg.CPU
	for id, b := range y.boxes {
		if b.isStopped() {
			continue
		}
		for _, n := range b.cores {
			if owner[n] != "" && !y.rt.mayShare(owner[n], id) {
				y.Errorf("core %d was given to %s and %s", n, owner[n], id)
			}
			owner[n] = id
		}
		if b.moving || b.unsure || b.closing {
			return // not at rest
		}
		if !(b.late && !b.keeps && b.cur == nil) {
			free -= len(b.cores)
		}
	}
	if y.strain != "" || y.busy != nil { // then it is not a matter of counting
		return
	}
	type want struct {
		id     string
		n      int
		place  time.Time
		waited time.Duration
	}
	var l []want
	for _, b := range y.boxes {
		if len(b.queue) == 0 || b.cur != nil {
			continue
		}
		if len(b.cores) == b.CPU && (b.keeps || !b.late) {
			y.Errorf("%s has its cores and does not start %s", b.ID, b.queue[0].id)
		}
		l = append(l, want{b.queue[0].id, b.CPU, b.queue[0].place(), b.queue[0].stood(now)})
	}
	ever := y.Cfg.CPU // what there is when all commands have ended
	for _, b := range y.boxes {
		if b.Keep && (b.keeps || !b.late) && !b.isStopped() {
			ever -= len(b.cores)
		}
	}
	_, mem, files, disk := y.freeLocked()
	inside := len(l)
	for id, w := range y.waiters {
		if w.ask.LateCores || now.Sub(w.last) > stillThere+2*time.Second { // it is noticed on a heartbeat
			continue
		}
		// Whoever may not come in is no reason to leave cores alone.
		older := func(place time.Time, waited time.Duration, n int) bool {
			return waited > backfillFor && n <= ever && place.Before(w.place())
		}
		no := !fits(w.ask, true, mem, files, disk) && !fits(w.ask, false, mem, files, disk)
		for _, o := range y.waiters {
			no = no || older(o.place(), now.Sub(o.first), o.CPU)
		}
		for _, o := range l[:inside] {
			no = no || older(o.place, o.waited, o.n)
		}
		if !no {
			l = append(l, want{id, w.CPU, w.place(), now.Sub(w.first)})
		}
	}
	slices.SortFunc(l, func(a, b want) int { return cmp.Or(a.place.Compare(b.place), cmp.Compare(a.id, b.id)) })
	for _, w := range l {
		_, outside := y.waiters[w.id]
		kept := slices.ContainsFunc(l, func(o want) bool {
			return o.waited > backfillFor && o.n > free && o.n <= ever && !o.place.After(w.place)
		})
		switch {
		case w.n > free || kept:
		case outside:
			free -= w.n // put by for it
		default:
			y.Errorf("%s waits for %d cores and %d are free", w.id, w.n, free)
		}
	}
}

func late(id string, cpu int) api.BoxRequest {
	r := req(id, cpu, 1024)
	r.LateCores, r.DiskGB, r.Named = true, 1, true
	return r
}

// box books room, waiting for it like a client.
func (y *yard) box(r api.BoxRequest) string {
	y.Helper()
	from := time.Now()
	for {
		r.WaitedMS = time.Since(from).Milliseconds()
		b, f := y.Reserve("desk", r)
		if f == nil {
			y.rt.mu.Lock()
			y.rt.want[b.ID] = r.CPU
			y.rt.mu.Unlock()
			if _, f := y.Wait(context.Background(), b.ID, 5*time.Second); f != nil {
				y.Fatal(f)
			}
			return b.ID
		}
		if f.Code != "full" || time.Since(from) > time.Hour {
			y.Fatal(r.RequestID, f)
		}
		time.Sleep(2 * time.Second)
	}
}

// run sends a command and keeps it alive until it has ended.
func (y *yard) run(box, command string, wait time.Duration) (id string, done func() api.Done) {
	y.Helper()
	id, f := y.Start(box, api.ExecRequest{RequestID: command, Command: command, Queue: true, WaitS: int(wait / time.Second)})
	if f != nil {
		y.Fatal(command, f)
	}
	return id, y.watch(box, id)
}

func (y *yard) has(box string) bool { y.mu.Lock(); defer y.mu.Unlock(); return y.boxes[box] != nil }

func (y *yard) exec(id string) *execState {
	y.mu.Lock()
	defer y.mu.Unlock()
	for _, b := range y.boxes {
		for _, e := range append(slices.Clone(b.queue), b.cur) {
			if e != nil && e.id == id {
				return e
			}
		}
	}
	return nil
}

func (y *yard) watch(box, id string) func() api.Done {
	e, a := y.exec(id), y.Agent
	if e != nil {
		go func() {
			for {
				select {
				case <-e.finished:
					return
				case <-time.After(30 * time.Second):
					_, _ = a.RenewExec(box, id, "", 0)
				}
			}
		}()
	}
	return func() api.Done {
		if e != nil {
			<-e.finished
		}
		y.mu.Lock()
		defer y.mu.Unlock()
		for _, d := range y.history {
			if d.ID == id {
				return d
			}
		}
		y.Fatal(id, "left no trace")
		return api.Done{}
	}
}

// at says when a command started, in seconds since the start of the test, or -1.
func (y *yard) at(name string) int {
	t := y.rt.start(name)
	if t.IsZero() {
		return -1
	}
	return int(t.Sub(y.from).Seconds())
}

func (y *yard) want(name string, sec int) {
	y.Helper()
	if got := y.at(name); got != sec {
		y.Errorf("%s started at %d s instead of %d", name, got, sec)
	}
}

// Files travel and boxes stand idle without cores: with 17 of them, three tasks of 17 cores
// are inside at once, and each starts when the one before has ended.
func TestCoresComeWithTheCommand(t *testing.T) {
	inYard(t, 17, func(y *yard) {
		a, b := y.box(late("a", 17)), y.box(late("b", 17))
		if s := y.Status(); s.Machine.CPUReserved != 0 || s.Boxes[0].CPUs != "" || s.Boxes[0].CPU != 17 {
			t.Errorf("a box without a command has cores: %+v", s.Boxes[0])
		}
		time.Sleep(10 * time.Second)
		_, da := y.run(a, "a 20s", time.Hour)
		eb, db := y.run(b, "b 5s", time.Hour)
		y.settle()
		s := y.Status()
		if len(s.Queue) != 1 || s.Queue[0].RequestID != eb || s.Queue[0].Box != b || s.Machine.CPUReserved != 17 {
			t.Errorf("%+v", s)
		}
		if da(); da().CPUs != "1-17" || da().Waited.CoresWaitMS > 100 {
			t.Errorf("%+v", da())
		}
		d := db()
		y.want("a", 10)
		y.want("b", 30)
		if d.CPUs != "1-17" || d.Waited.CoresWaitMS/1000 != 20 || d.DurationMS != 5000 || d.StartedMS-y.from.UnixMilli() < 30000 {
			t.Errorf("%+v", d)
		}
		var out strings.Builder
		l, _ := y.Log(eb, true)
		_ = l.stream(context.Background(), &out, func() error { return nil }, 0, false)
		if !strings.Contains(out.String(), "waiting for 17 cores") {
			t.Errorf("%q", out.String())
		}
	})
}

// A box that a person holds keeps its cores only until somebody needs them.
func TestIdleBoxGivesCoresBack(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		r := late("long", 8)
		r.Keep, r.HoldS = true, 36000
		long := y.box(r)
		_, d := y.run(long, "one 10s", time.Hour)
		d()
		y.settle()
		if s := y.Status(); s.Boxes[0].CPUs != "1-8" || s.Machine.CPUReserved != 0 || s.Machine.Free.CPU != 8 {
			t.Errorf("%+v %+v", s.Machine, s.Boxes)
		}
		time.Sleep(50 * time.Second)
		_, d2 := y.run(y.box(late("x", 3)), "two 10s", 0)
		y.settle()
		y.want("two", 60)
		_, d3 := y.run(long, "three 1s", time.Hour)
		d2()
		d3()
		y.want("three", 70)
	})
}

// Its client may be dead, so nobody else would take the input away.
func TestInputOfACommandThatNeverStarted(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		r := late("dev", 4)
		r.Keep, r.HoldS = true, 36000
		dev := y.box(r)
		_, d := y.run(dev, "one 60s", time.Hour)
		const in = "/work/.berth-stdin-0123456789abcdef"
		id, _ := y.run(dev, "exec <'"+in+"' && rm -f '"+in+"' || exit 125\ncat", time.Hour)
		if w := y.Status().Queue; len(w) != 1 || w[0].Command != "cat" {
			t.Errorf("shown as %+v", w)
		}
		if y.rt.cleaned() != nil {
			t.Error("the input went before its command")
		}
		if f := y.Cancel(context.Background(), dev, id, "", "desk"); f != nil {
			t.Error(f)
		}
		y.settle()
		if got := y.rt.cleaned(); len(got) != 1 || got[0] != "rm -f '"+in+"'" {
			t.Errorf("%q", got)
		}
		d()
	})
}

// What goes on after a command loses its cores to others, and nobody would guess why.
func TestLeftBehindIsTold(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		p := newProcs(t)
		y.fs, y.rt.cgroup = p.fs, p.fs.cgroup+"/jobs/a"
		told := func(box, command, procs string) bool {
			p.write("cg/jobs/a/cgroup.procs", procs)
			id, d := y.run(box, command+" 1s", time.Hour)
			e := y.exec(id)
			d()
			b, err := os.ReadFile(e.log.path)
			if err != nil {
				t.Fatal(err)
			}
			return strings.Contains(string(b), "processes that go on")
		}
		r := late("dev", 4)
		r.Keep, r.HoldS = true, 36000
		dev := y.box(r)
		for _, c := range []struct {
			command, procs string
			want           bool
		}{{"clean", "10\n", false}, {"server", "10\n20\n", true}, {"again", "10\n20\n", false}, {"more", "10\n20\n30\n", true}, {"none", "10\n", false}, {"anew", "10\n40\n", true}} {
			if got := told(dev, c.command, c.procs); got != c.want {
				t.Errorf("%s: told %v", c.command, got)
			}
		}
		r = late("held", 4)
		r.Keep, r.HoldS, r.HoldCores = true, 36000, true
		if told(y.box(r), "held", "10\n20\n") {
			t.Error("its cores stay")
		}
		if told(y.box(late("once", 1)), "once", "10\n20\n") {
			t.Error("it goes with its command")
		}
	})
}

// The box of an old client, or one with --hold-cores, has all cores. Its second command
// would wait for ever if it stood in line behind somebody who wants cores too.
func TestHeldCoresWaitForNobody(t *testing.T) {
	for _, how := range []string{"hold", "old"} {
		t.Run(how, func(t *testing.T) {
			inYard(t, 17, func(y *yard) {
				r := late("r", 17)
				r.Keep, r.HoldS, r.HoldCores = true, 36000, how == "hold"
				r.LateCores = how == "hold"
				held := y.box(r)
				_, d := y.run(held, "one 10s", time.Hour)
				time.Sleep(time.Second)
				b := y.Status().Machine
				if b.CPUReserved != 17 {
					t.Error("free:", b.CPUReserved)
				}
				ctx, stop := context.WithCancel(context.Background())
				defer stop()
				y.asks(ctx, late("other", 4))
				d()
				time.Sleep(3 * time.Minute)
				_, d = y.run(held, "two 10s", 0)
				_, d3 := y.run(held, "three 10s", time.Hour)
				d()
				d3()
				y.want("two", 190)
				y.want("three", 200)
				if y.at("other") != -1 {
					t.Error("held cores were taken")
				}
				y.Close(held, "ok", "")
				time.Sleep(3 * time.Second)
				if got := y.at("other"); got < 210 || got > 213 {
					t.Error("the other one came in at", got)
				}
			})
		})
	}
}

// While the big one waits, small ones may use what it cannot, but not for ever.
func TestBigCommandAfterSmallOnes(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		y.extraCores = 1000
		_, _ = y.run(y.box(late("s0", 4)), "s0 60s", time.Hour)
		time.Sleep(time.Second)
		_, big := y.run(y.box(late("big", 8)), "big 10s", time.Hour)
		for i := range 20 {
			name := fmt.Sprintf("s%d", i+1)
			_, _ = y.run(y.box(late(name, 2)), name+" 50s", time.Hour)
			time.Sleep(20 * time.Second)
			y.settle()
		}
		big()
		at := y.at("big")
		if at < 120 || at > 180 {
			t.Error("the big one started after", at)
		}
		for i := range 20 {
			if s := y.at(fmt.Sprintf("s%d", i+1)); s > 122 && s < at {
				t.Errorf("s%d started at %d, before the big one at %d", i+1, s, at)
			}
		}
	})
}

// Urgent ones go first, and yet cannot keep others waiting for good.
func TestUrgentGoesFirst(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		_, _ = y.run(y.box(late("now", 4)), "now 30s", time.Hour)
		_, plain := y.run(y.box(late("plain", 4)), "plain 30s", time.Hour)
		for i := range 25 {
			r := late(fmt.Sprintf("u%d", i), 4)
			r.Urgent = true
			_, _ = y.run(y.box(r), fmt.Sprintf("u%d 30s", i), time.Hour)
			time.Sleep(30 * time.Second)
			y.settle()
		}
		plain()
		y.want("u0", 30)
		if at := y.at("plain"); at < 60 || at > 330 {
			t.Error("the ordinary one started at", at)
		}
	})
}

// One that was put in front goes before those that came earlier and before urgent ones,
// whether it waits for cores or still for room.
func TestFront(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		y.extraCores, y.extraMem = 900, 100 // all of them have a box and wait for cores
		if f := y.Front("nobody"); f == nil || f.Code != "not-found" {
			t.Error(f)
		}
		_, _ = y.run(y.box(late("now", 4)), "now 30s", time.Hour)
		for _, n := range []string{"a", "b"} {
			_, _ = y.run(y.box(late(n, 4)), n+" 30s", time.Hour)
			time.Sleep(time.Second)
		}
		u := late("u", 4)
		u.Urgent = true
		_, _ = y.run(y.box(u), "u 30s", time.Hour)
		c := y.box(late("c", 4))
		_, done := y.run(c, "c 30s", time.Hour)
		if f := y.Front(c); f != nil {
			t.Error(f)
		}
		time.Sleep(3 * time.Minute)
		y.want("c", 30)
		if y.at("u") < 60 || y.at("a") < y.at("u") || y.at("b") < y.at("a") {
			t.Error("u, a, b:", y.at("u"), y.at("a"), y.at("b"))
		}
		if d := done(); d.Way != (api.Way{Urgent: true, Front: true, CPUWeight: 150}) || d.PatienceS < 3600 {
			t.Errorf("the record does not tell why it was first: %+v, %d s", d.Way, d.PatienceS)
		}
	})
	a, _, c := setup(t, newRT())
	hog, _ := a.Reserve("desk", req("hog", 8, 1024))
	ready(t, a, hog.ID)
	old, one := req("old", 8, 1024), req("one", 8, 1024)
	if _, f := a.Reserve("desk", old); f == nil {
		t.Fatal("room for two")
	}
	c.add(time.Second)
	if _, f := a.Reserve("desk", one); f == nil {
		t.Fatal("room for two")
	}
	if f := a.Front("one"); f != nil {
		t.Fatal(f)
	}
	a.Close(hog.ID, "stopped", "")
	if _, f := a.Reserve("desk", old); f == nil {
		t.Error("the older one went first")
	}
	if _, f := a.Reserve("desk", one); f != nil {
		t.Error(f)
	}
}

// To be put in front is for one command, not for all that its box will ever run.
func TestFrontIsForOneCommand(t *testing.T) {
	kept := func(id string) api.BoxRequest { r := late(id, 4); r.Keep = true; return r }
	inYard(t, 4, func(y *yard) {
		y.extraCores, y.extraMem = 900, 100
		_, _ = y.run(y.box(late("now", 4)), "now 100s", time.Hour)
		k := y.box(kept("k"))
		time.Sleep(time.Second)
		_, _ = y.run(y.box(late("old", 4)), "old 10s", time.Hour)
		time.Sleep(time.Second)
		id, _ := y.run(k, "gone 10s", time.Hour)
		if f := y.Front(k); f != nil {
			t.Error(f)
		}
		if f := y.Cancel(context.Background(), k, id, "", "desk"); f != nil {
			t.Error(f)
		}
		_, done := y.run(k, "new 10s", time.Hour)
		time.Sleep(3 * time.Minute)
		y.want("old", 100)
		if d := done(); d.Way != (api.Way{CPUWeight: 100}) || y.at("new") < 110 {
			t.Errorf("the next command went first too: %+v at %d s", d.Way, y.at("new"))
		}

		// By the ID of a command: those before it in its box go first too, the next does not.
		_, _ = y.run(y.box(late("hog", 4)), "hog 20s", time.Hour)
		_, _ = y.run(k, "k1 5s", time.Hour)
		two, _ := y.run(k, "k2 5s", time.Hour)
		_, _ = y.run(k, "k3 5s", time.Hour)
		if f := y.Front(two); f != nil {
			t.Error(f)
		}
		if f := y.Front(k + ".99"); f == nil {
			t.Error("a command that is not there was put in front")
		}
		y.mu.Lock()
		var ways []bool
		for _, e := range y.boxes[k].queue {
			ways = append(ways, e.way().Front)
		}
		y.mu.Unlock()
		if !slices.Equal(ways, []bool{true, true, false}) {
			t.Error("in front:", ways)
		}
		time.Sleep(3 * time.Minute)

		// And when it was put in front while it still waited for room.
		y.from = time.Now()
		_, _ = y.run(y.box(late("now2", 4)), "now2 30s", time.Hour)
		time.Sleep(5 * time.Second) // the kept box gives its cores back
		y.mu.Lock()
		y.waiters["w"] = &waiter{first: time.Now(), last: time.Now(), front: true, ask: &api.BoxRequest{}, Waiter: api.Waiter{RequestID: "w"}}
		y.mu.Unlock()
		w := y.box(kept("w"))
		_, _ = y.run(y.box(late("old2", 4)), "old2 10s", time.Hour)
		time.Sleep(time.Second)
		_, _ = y.run(w, "first 10s", time.Hour)
		_, _ = y.run(w, "second 10s", time.Hour)
		time.Sleep(3 * time.Minute)
		if y.at("first") > y.at("old2") || y.at("second") < y.at("old2") {
			t.Error("first, old, second:", y.at("first"), y.at("old2"), y.at("second"))
		}
	})
}

func TestCommandLeavesTheQueue(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		first := y.box(late("a", 4))
		ea, da := y.run(first, "a 5m", time.Hour)
		y.settle()

		// It cannot wait any longer.
		id, d := y.run(y.box(late("b", 4)), "b 1s", 20*time.Second)
		if d := d(); d.ExitCode != api.ExitNoRoom || d.Result != "stopped" || d.Waited.CoresWaitMS/1000 < 20 || d.Waited.CoresWaitMS/1000 > 26 {
			t.Errorf("%+v", d)
		}
		if f := y.Cancel(context.Background(), strings.Split(id, ".")[0], id, "", "desk"); f != nil {
			t.Error("what is over cannot be cancelled twice:", f)
		}

		// Somebody cancels it, and only it.
		c := y.box(late("c", 4))
		id, d = y.run(c, "c 1s", time.Hour)
		id2, d2 := y.run(c, "c2 1s", time.Hour)
		if f := y.Cancel(context.Background(), c, id, "", "desk"); f != nil {
			t.Error(f)
		}
		if d := d(); d.ExitCode != 130 || d.Result != "stopped" {
			t.Errorf("%+v", d)
		}
		if y.exec(id2) == nil {
			t.Error("the one after it is gone too")
		}
		if f := y.Cancel(context.Background(), c, c+".9", "", "desk"); f == nil || f.Code != "not-found" {
			t.Error(f)
		}

		// Nobody asks for it, although others keep the box alive.
		id, _ = y.Start(c, api.ExecRequest{RequestID: "left", Command: "left 1s", Queue: true, WaitS: 3600})
		dl := y.watch("", id)
		if d := dl(); d.Result != "client-lost" || d.ExitCode != 125 {
			t.Errorf("%+v", d)
		}

		// The one that runs is cancelled: the next starts.
		if f := y.Cancel(context.Background(), first, ea, "", "desk"); f != nil {
			t.Error(f)
		}
		if d := da(); d.Result != "stopped" || !y.has(first) {
			t.Errorf("%+v", d)
		}
		if d2(); y.at("c2") < 120 || y.at("c") != -1 || y.at("b") != -1 || y.at("left") != -1 {
			t.Error(y.rt.began)
		}
	})
}

// A box that is removed gives a new command to nobody, whatever was on its way to it.
func TestRemovalInTheMiddleOfAChange(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		y.rt.take = time.Second
		a := y.box(late("a", 4))
		_, d := y.run(a, "a 10s", time.Hour) // the kernel takes a second to give it cores
		time.Sleep(500 * time.Millisecond)
		b := y.box(late("b", 4))
		_, db := y.run(b, "b 10s", time.Hour)
		y.Close(a, "stopped", "")
		if d := d(); d.Result != "stopped" || y.at("a") != -1 {
			t.Errorf("%+v %d", d, y.at("a"))
		}
		db()

		// And Guard, while the cores are being taken back.
		c := y.box(late("c", 4)) // b holds them still
		_, dc := y.run(c, "c 10s", time.Hour)
		time.Sleep(500 * time.Millisecond)
		y.rt.fakeRT.mu.Lock()
		y.rt.held = map[string]int{b: 900}
		y.rt.fakeRT.mu.Unlock()
		y.host.has(900, 1000)
		y.Guard()
		y.host.has(9000, 1000)
		dc()
		if y.has(b) || y.at("c") < 0 {
			t.Error("Guard did not end the box, or the next one did not start")
		}
	})
}

// Cores that could not be taken back are not free, and the box that has them goes in the end.
func TestCoresThatDoNotComeBack(t *testing.T) {
	for _, tries := range []int{1, 100} {
		t.Run(fmt.Sprint(tries), func(t *testing.T) {
			inYard(t, 4, func(y *yard) {
				a := y.box(late("a", 4))
				r := late("a2", 4)
				_, d := y.run(a, "a 10s", time.Hour)
				d()
				n := 0
				y.rt.mu.Lock()
				y.rt.fails = func(id string, cpus []int) error {
					if id != a || cpus != nil {
						return nil
					}
					if n++; n <= tries {
						return errors.New("device or resource busy")
					}
					return nil
				}
				y.rt.mu.Unlock()
				_, db := y.run(y.box(r), "b 10s", time.Hour)
				time.Sleep(20 * time.Millisecond)
				y.mu.Lock()
				if !y.boxes[a].unsure || len(y.boxes[a].cores) != 4 {
					t.Error("the cores count as free:", y.boxes[a].hands)
				}
				y.mu.Unlock()
				db()
				if y.has(a) != (tries < parkTries) {
					t.Error("still there:", y.has(a))
				}
				if at := y.at("b"); at < 11 || at > 20 {
					t.Error("started at", at)
				}
			})
		})
	}
}

// If the cores did not arrive the command does not start on something else.
func TestCoresThatDoNotArrive(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		y.rt.half = true
		n := 0
		y.rt.fails = func(id string, cpus []int) error {
			if n++; n == 1 {
				return errors.New("cpuset.cpus.effective is \"1-4\" instead of \"1-2\"")
			}
			return nil
		}
		a := y.box(late("a", 2))
		_, d := y.run(a, "a 10s", time.Hour)
		if d := d(); d.Result != "lost" || y.at("a") != -1 {
			t.Errorf("%+v", d)
		}
		y.settle()
		_, d = y.run(a, "again 1s", time.Hour)
		if d := d(); d.Result != "ok" {
			t.Errorf("%+v", d)
		}
	})
}

// A client that knows nothing of all this gets cores for good, or none, as before. While it
// waits outside, those inside do not take what it needs from under its nose.
func TestOldClientAmongNewOnes(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		_, _ = y.run(y.box(late("a", 8)), "a 30s", time.Hour)
		time.Sleep(time.Second)
		go func() {
			b := y.box(req("old", 6, 1024))
			if f := y.Status().Boxes; f[len(f)-1].CPUs == "" {
				t.Error("no cores for an old client")
			}
			if _, f := y.Start(b, api.ExecRequest{Command: "old 20s"}); f != nil {
				t.Error(f)
			}
			if _, f := y.Start(b, api.ExecRequest{Command: "old2 20s"}); f == nil || f.Code != "busy" {
				t.Error("two commands at once:", f)
			}
			time.Sleep(20*time.Second + y.rt.take)
			y.Close(b, "ok", "")
		}()
		time.Sleep(time.Second)
		_, d := y.run(y.box(late("b", 6)), "b 10s", time.Hour)
		d()
		if o, b := y.at("old"), y.at("b"); o < 30 || o > 33 || b < o+20 {
			t.Error("old, new:", o, b)
		}
	})
}

// It takes cores that are free at once, also when they are too few for a command that has
// waited here for longer. That one is overtaken for two minutes and no more.
func TestOldClientStaysBehindABigCommand(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		_, _ = y.run(y.box(late("a", 6)), "a 400s", time.Hour)
		_, d := y.run(y.box(late("big", 8)), "big 10s", time.Hour)
		time.Sleep(time.Minute)
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		y.asks(ctx, req("soon", 2, 1024))
		time.Sleep(2 * time.Minute)
		y.asks(ctx, req("small", 2, 1024))
		d()
		time.Sleep(5 * time.Second)
		if soon, big, small := y.at("soon"), y.at("big"), y.at("small"); soon > 70 || big > 402 || small < big+10 {
			t.Errorf("soon %d, big %d, small %d", soon, big, small)
		}
	})
}

// How many may come in without cores, and what they may take from the others.
func TestHowManyComeInWithoutCores(t *testing.T) {
	inYard(t, 8, func(y *yard) { // 64 GB
		ask := func(id string, cpu, mem int, change func(*api.BoxRequest)) string {
			r := late(id, cpu)
			r.MemMB = mem
			if change != nil {
				change(&r)
			}
			b, f := y.Reserve("desk", r)
			if f != nil {
				return f.Code
			}
			return b.ID
		}
		y.extraCores, y.extraMem = 100, 50
		now := func(r *api.BoxRequest) { r.CoresNow = true }
		first := ask("a", 6, 1024, now)
		if len(first) != 8 {
			t.Fatal(first)
		}
		if c := ask("b", 3, 1024, now); c != "full" {
			t.Error("cores were promised twice:", c)
		}
		if f := y.Status().Machine.Free; f.CPU != 2 || f.LateCPU != 8 || f.LateMemMB != 32768-1024-288 { // it has no cores yet either
			t.Errorf("%+v", f)
		}
		if c := ask("b", 3, 33000, nil); c != "full" {
			t.Error("more than half of the memory for one that waits:", c)
		}
		b := ask("c", 6, 25000, nil)
		if c := ask("d", 5, 1024, nil); c != "full" {
			t.Error("more than all cores again:", c)
		}
		if f := y.Status().Machine.Free; f.LateCPU != 4 || f.CPU != 0 {
			t.Errorf("%+v", f)
		}
		if c := ask("e", 2, 1024, nil); len(c) != 8 {
			t.Error(c)
		}
		time.Sleep(time.Second)
		// Both are here. The one that sends its command first gets the cores.
		_, d := y.run(b, "c 10s", 0)
		d()
		y.want("c", 1)
		// A box that sends nothing is no reason to keep others out.
		if c := ask("f", 8, 1024, now); c != "full" {
			t.Error(c)
		}
		y.Close(b, "ok", "")
		stop := time.Now().Add(promiseFor + time.Minute)
		for time.Now().Before(stop) {
			time.Sleep(20 * time.Second)
			_, _ = y.Renew(first, 0)
		}
		if c := ask("g", 8, 1024, now); len(c) != 8 {
			t.Error(c)
		}
	})
}

// asks is a client in the queue outside: it knocks every two seconds until it is let in.
func (y *yard) asks(ctx context.Context, r api.BoxRequest) {
	from := time.Now()
	go func() {
		for ctx.Err() == nil {
			r.WaitedMS = time.Since(from).Milliseconds()
			if b, f := y.Reserve("old", r); f == nil {
				y.rt.mu.Lock()
				y.rt.began[r.RequestID] = time.Now()
				y.rt.mu.Unlock()
				y.Close(b.ID, "ok", "")
				return
			}
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

// The oldest waits for memory, so nobody younger comes in. Cores put by for an older kind of
// client behind it would be missing to the box that has the memory.
func TestNoCoresForSomebodyWhoMayNotComeIn(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		busy := y.box(late("busy", 4))
		_, d := y.run(busy, "busy 130s", 0)
		time.Sleep(time.Second)
		all := late("all", 1)
		all.MemMB, all.DiskGB = 65536-1200, 1
		y.asks(ctx, all)
		time.Sleep(time.Second)
		old := req("old", 4, 1024)
		old.DiskGB = 1
		y.asks(ctx, old)
		time.Sleep(time.Second)
		in := y.box(late("in", 4))
		_, d2 := y.run(in, "in 5s", time.Hour)
		d()
		y.Close(busy, "ok", "")
		d2()
		y.Close(in, "ok", "")
		y.want("in", 130)
		time.Sleep(10 * time.Second)
		if y.at("all") < 0 || y.at("old") < y.at("all") {
			t.Errorf("the oldest came in at %d, the one behind it at %d", y.at("all"), y.at("old"))
		}
	})
}

// Who came first may be the last to send its command, and then waits as well.
func TestEarlyBoxesAreCountedByWhatTheyDo(t *testing.T) {
	inYard(t, 8, func(y *yard) { // 64 GB
		big := func(id string) api.BoxRequest { r := late(id, 8); r.MemMB = 10000; return r }
		y.extraCores, y.extraMem = 100, 50
		slow, quick := y.box(big("slow")), y.box(big("quick"))
		_, d := y.run(quick, "quick 60s", 0)
		time.Sleep(time.Second)
		_, d2 := y.run(slow, "slow 1s", time.Hour)
		if b, f := y.Reserve("desk", big("third")); f == nil {
			t.Errorf("%s is let in: three times the cores are promised", b.ID)
		}
		if f := y.Status().Machine.Free; f.LateCPU != 0 || f.LateMemMB != 32768-10000-288 {
			t.Errorf("%+v", f)
		}
		d()
		d2()
	})
}

// Both say how many cores are in use, and the record is what a night is judged by.
func TestRecordAndStatusCountTheSameCores(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		r := late("dev", 5)
		r.Keep, r.HoldS = true, 36000
		_, d := y.run(y.box(r), "one 10s", 0)
		_, d2 := y.run(y.box(late("other", 2)), "other 90s", 0)
		d()
		y.settle() // the cores of the first are still there, and anybody may have them
		time.Sleep(bookEvery)
		y.beat.Lock()
		y.minute()
		y.beat.Unlock()
		y.book.flush(true)
		var out bytes.Buffer
		if err := y.book.copySince(&out, 0); err != nil {
			t.Fatal(err)
		}
		var last api.Record
		for l := range bytes.Lines(out.Bytes()) {
			var r api.Record
			if json.Unmarshal(l, &r) == nil && r.Kind == api.RecordLoad {
				last = r
			}
		}
		if s := y.Status().Machine.CPUReserved; last.Load == nil || last.Load.CPUReserved != 2 || s != 2 {
			t.Errorf("record %+v, status %d", last.Load, s)
		}
		d2()
	})
}

func TestCancelWhileCoresAreGiven(t *testing.T) {
	t.Run("hold", func(t *testing.T) { cancelWhileCoresAreGiven(t, true) })
	t.Run("lend", func(t *testing.T) { cancelWhileCoresAreGiven(t, false) })
}

func cancelWhileCoresAreGiven(t *testing.T, hold bool) {
	inYard(t, 4, func(y *yard) {
		r := late("dev", 4)
		r.Keep, r.HoldS, r.HoldCores = true, 36000, hold
		dev := y.box(r)
		y.rt.take = time.Second
		const in = "/work/.berth-stdin-0123456789abcdef"
		id, _ := y.run(dev, "exec <'"+in+"' && rm -f '"+in+"' || exit 125\ncat", time.Hour)
		time.Sleep(500 * time.Millisecond)
		if f := y.Cancel(context.Background(), dev, id, "", "desk"); f != nil {
			t.Error(f)
		}
		y.settle()
		s := y.Status()
		if b := s.Boxes[0]; b.CPUs != "" || b.StartedMS != 0 || b.State != "idle" || s.Machine.CPUReserved != 0 || s.Machine.Free.CPU != 4 {
			t.Errorf("no command has run here: %+v %+v", b, s.Machine)
		}
		if len(y.rt.cleaned()) != 1 {
			t.Errorf("its input: %q", y.rt.cleaned())
		}
	})
}

func TestWaitIsOverWhileCoresAreGiven(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		a := y.box(late("a", 4))
		y.rt.take = 5 * time.Second
		_, d := y.run(a, "a 10s", 0)
		if r := d(); r.Result != "stopped" || r.ExitCode != api.ExitNoRoom || !strings.HasPrefix(r.Reason, "it did not start") || y.at("a") != -1 {
			t.Errorf("%+v, started at %d", r, y.at("a"))
		}
	})
}

// A step of ours ends in the moment in which the box loses its cores: for the race detector.
func TestOwnStepWhileCoresChange(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		r := late("dev", 4)
		r.Keep, r.HoldS = true, 36000
		dev := y.box(r)
		for i := range 300 {
			_, d := y.run(dev, fmt.Sprintf("c%d 1ms", i), time.Hour)
			d()
			if _, f := y.Start(dev, api.ExecRequest{RequestID: fmt.Sprint("p", i), Command: "own 10ms", Prep: true}); f != nil {
				t.Fatal(f)
			}
			y.mu.Lock()
			y.parkLocked(y.boxes[dev])
			y.mu.Unlock()
			y.settle()
		}
	})
}

// Cores of a box that stays do not come back when a command ends. Nobody is let in to wait
// for them, and who waits for them holds up nobody.
func TestHeldCoresAreNotWaitedFor(t *testing.T) {
	for _, how := range []string{"hold", "old"} {
		t.Run(how, func(t *testing.T) {
			inYard(t, 8, func(y *yard) {
				ctx, stop := context.WithCancel(context.Background())
				defer stop()
				r := late("big", 8)
				r.Keep, r.HoldS = true, 36000
				big := y.box(r)
				_, d := y.run(big, "first 1s", 0)
				d()
				r = late("held", 6)
				r.Keep, r.HoldS, r.HoldCores, r.LateCores = true, 36000, how == "hold", how == "hold"
				held := y.box(r)
				_, d = y.run(held, "held 1s", time.Hour)
				d()
				if f := y.Status().Machine.Free; f.CPU != 2 || f.LateCPU != 2 {
					t.Errorf("%+v", f)
				}
				if _, f := y.Reserve("desk", late("x", 4)); f == nil || f.Code != "full" {
					t.Error("let in to wait for cores that do not come back", f)
				}
				y.asks(ctx, late("outside", 8))
				_, d = y.run(big, "second 1s", time.Hour)
				time.Sleep(3 * time.Minute)
				at := int(time.Since(y.from) / time.Second)
				_, d2 := y.run(y.box(late("small", 2)), "small 1s", 0)
				d2()
				if got := y.at("small"); got < 0 || got > at+1 {
					t.Errorf("it started at %d instead of %d", got, at)
				}
				if y.at("second") != -1 {
					t.Error("where did it get its cores?")
				}
				y.Close(held, "ok", "")
				d()
				if y.at("second") < 0 {
					t.Error("it did not start when the box was gone")
				}
			})
		})
	}
}

func TestQueueOfOneBoxHasAnEnd(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		b := y.box(late("a", 4))
		for i := range maxQueued + 1 {
			y.run(b, fmt.Sprintf("c%d 1s", i), time.Hour)
		}
		if _, f := y.Start(b, api.ExecRequest{Command: "x 1s", Queue: true}); f == nil || f.Code != "busy" {
			t.Error(f)
		}
		time.Sleep(30 * time.Second)
		for i := 1; i <= maxQueued; i++ {
			if y.at(fmt.Sprintf("c%d", i)) < y.at(fmt.Sprintf("c%d", i-1))+1 {
				t.Error("out of order:", i)
			}
		}
	})
}

// After a restart nothing of the queue is left, and the first to ask is not the first to
// get room when somebody else has waited for longer.
// An empty long-lived box may stand there all day. It wants cores when somebody sends it a
// command, unlike a task whose files are on their way.
func TestEmptyBoxesPromiseThemselvesNothing(t *testing.T) {
	inYard(t, 8, func(y *yard) {
		for _, n := range []string{"one", "two", "three"} {
			r := late(n, 8)
			r.Keep, r.HoldS, r.Command, r.HoldCores = true, 36000, api.LongLived, n == "three"
			y.box(r)
		}
		if f := y.Status().Machine.Free; f.CPU != 8 || f.LateCPU != 8 || f.LateMemMB != 32768 {
			t.Errorf("%+v", f)
		}
		r := late("run", 6)
		r.CoresNow = true
		if _, f := y.Reserve("desk", r); f != nil {
			t.Fatal(f)
		}
		stays := late("run --keep", 2)
		stays.Keep, stays.HoldS, stays.Command = true, 36000, "make"
		y.box(stays)
		if f := y.Status().Machine.Free; f.CPU != 0 {
			t.Errorf("two tasks send their files, and their cores count as free: %+v", f)
		}
	})
}

// Six of eight cores are gone until somebody removes a box. A command that needs eight waits
// for that day, and must not keep the other two from those who can use them.
func TestCommandsThatCannotStartTakeNoRoom(t *testing.T) {
	for _, others := range []string{"held", "ordinary"} {
		t.Run(others, func(t *testing.T) {
			inYard(t, 8, func(y *yard) {
				up := func(id string, cpu int) string {
					r := late(id, cpu)
					r.Keep, r.HoldS, r.HoldCores, r.Command = true, 36000, true, api.LongLived
					return y.box(r)
				}
				six := up("six", 6)
				var big []string
				if others == "held" {
					big = append(big, up("eight", 8))
				} else {
					big = append(big, y.box(late("b1", 8)), y.box(late("b2", 8)))
				}
				_, d := y.run(six, "six 1s", 0)
				d()
				for i, b := range big {
					_, _ = y.run(b, fmt.Sprintf("big%d 1s", i), 10*time.Hour)
				}
				for _, wait := range []time.Duration{time.Second, 5 * time.Minute} {
					time.Sleep(wait)
					if f := y.Status().Machine.Free; f.CPU != 2 {
						t.Errorf("two cores are free: %+v", f)
					}
					for _, now := range []bool{true, false} {
						r := late(fmt.Sprintf("small-%v-%v", wait, now), 2)
						r.CoresNow = now
						b, f := y.Reserve("desk", r)
						if f != nil {
							t.Error(f)
							continue
						}
						if _, f := y.Wait(context.Background(), b.ID, 5*time.Second); f != nil {
							t.Fatal(f)
						}
						_, d := y.run(b.ID, r.RequestID+" 1s", 0)
						if d := d(); d.Result != "ok" {
							t.Errorf("%+v", d)
						}
						y.Close(b.ID, "ok", "")
					}
				}
			})
		})
	}
}

// An older client renews the box and not its command. When it goes, somebody else who has a
// command in the same box does not keep that one.
func TestOldCommandGoesWithItsClient(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		r := late("dev", 4)
		r.Keep, r.HoldS = true, 36000
		dev := y.box(r)
		id, f := y.Start(dev, api.ExecRequest{Command: "old 10m"})
		if f != nil {
			t.Fatal(f)
		}
		e := y.exec(id)
		for range 10 { // it is alive for five minutes
			time.Sleep(30 * time.Second)
			if _, f := y.RenewExec(dev, "", "", 0); f != nil {
				t.Fatal(f)
			}
		}
		_, d := y.run(dev, "new 1s", time.Hour)
		select {
		case <-e.finished:
			t.Error("it ended although its client was there")
		case <-time.After(lease - 5*time.Second):
		}
		if n := y.watch(dev, id); n().Result != "client-lost" {
			t.Errorf("%+v", n())
		}
		if d(); y.at("new") > 300+int(lease/time.Second)+5 {
			t.Errorf("new started at %d s", y.at("new"))
		}
	})
	inYard(t, 4, func(y *yard) { // the same while it waits for cores
		r := late("dev", 4)
		r.Keep, r.HoldS = true, 36000
		dev := y.box(r)
		_, busy := y.run(y.box(late("busy", 4)), "busy 180s", 0)
		if _, f := y.Start(dev, api.ExecRequest{Command: "old 10m"}); f != nil {
			t.Fatal(f)
		}
		_, d := y.run(dev, "new 1s", time.Hour)
		busy()
		d()
		if y.at("old") != -1 {
			t.Error("its client is gone for a minute, and it starts at", y.at("old"))
		}
		y.want("new", 180)
	})
}

// A box ends while it gives its cores back: they are free then, and not on their way as well.
func TestCoresAreCountedOnce(t *testing.T) {
	for _, leaves := range []bool{true, false} {
		inYard(t, 4, func(y *yard) {
			r := late("dev", 3)
			r.Keep, r.HoldS = true, 36000
			dev, other := y.box(r), y.box(late("other", 4))
			_, d := y.run(dev, "a 1s", 0)
			d()
			y.settle()
			y.rt.take = 4 * time.Second
			id, d2 := y.run(other, "b 10s", time.Hour)
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			y.rt.take = 500 * time.Millisecond
			if leaves {
				y.Cancel(context.Background(), other, id, "", "desk")
			}
			go y.Stop(dev, "stopped", "enough")
			time.Sleep(700 * time.Millisecond) // it has stopped, and the kernel is still at work
			want := 4
			if leaves {
				want = 0
			}
			if m := y.Status().Machine; m.CPUReserved != want {
				t.Errorf("%d cores in use instead of %d", m.CPUReserved, want)
			}
			d2()
			time.Sleep(5 * time.Second)
		})
	}
}

// Somebody else's command is no reason to stay for longer than was asked.
func TestNoWaitForTheCommandBefore(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		r := late("dev", 4)
		r.Keep, r.HoldS = true, 36000
		dev := y.box(r)
		_, a := y.run(dev, "a 2s", 0)
		_, b := y.run(dev, "b 1s", 0)
		if d := b(); !d.NeverStarted() || d.CoresWaitMS > 100 {
			t.Errorf("%+v", d)
		}
		_, c := y.run(dev, "c 1s", time.Second)
		if d := c(); !d.NeverStarted() || d.CoresWaitMS > 1000+2000 { // it ends on a heartbeat
			t.Errorf("%+v", d)
		}
		a()
		_, d := y.run(y.box(late("next", 4)), "d 1s", 0) // from an idle box they take a moment
		if d := d(); d.Result != "ok" {
			t.Errorf("%+v", d)
		}
	})
}

// Whoever got a box from an agent that is about to end would find it gone.
func TestNobodyComesInAtTheEnd(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		y.Shutdown("update")
		if b, f := y.Reserve("desk", late("a", 1)); f == nil || f.Code != "draining" {
			t.Error(b, f)
		}
	})
}

// Who waits outside for cores is in front as well.
func TestOldClientsAreCountedInTheLine(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		_, _ = y.run(y.box(late("a", 4)), "a 60s", time.Hour)
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		y.asks(ctx, req("old", 2, 1024))
		time.Sleep(time.Second)
		b := y.box(late("b", 4))
		id, d := y.run(b, "b 1s", time.Hour)
		if b, err := os.ReadFile(y.exec(id).log.path); !strings.Contains(string(b), "waiting for 4 cores, 1 before it") {
			t.Errorf("%q %v", b, err)
		}
		d()
	})
}

func TestRestartWithAQueue(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		y.run(y.box(late("a", 4)), "a 5m", time.Hour)
		w := y.box(late("b", 4))
		_, db := y.run(w, "b 1s", time.Hour)
		old := y.Agent
		y.Shutdown("update")
		if d := db(); d.Result != "lost" || d.ExitCode != 125 {
			t.Errorf("%+v", d)
		}
		if _, there := y.rt.on[w]; there || len(old.boxes) != 0 {
			t.Error("something is left")
		}
		y.beat.Lock()
		y.open(4)
		y.Hear(4 * time.Second)
		y.beat.Unlock()
		young, elder := late("young", 4), late("elder", 4)
		young.CoresNow, elder.CoresNow = true, true
		young.WaitedMS, elder.WaitedMS = 5000, 200_000
		if _, f := y.Reserve("desk", young); f == nil || f.Code != "full" {
			t.Error("the first to knock gets it:", f)
		}
		time.Sleep(time.Second)
		y.Reserve("desk", elder)
		time.Sleep(4 * time.Second)
		if _, f := y.Reserve("desk", young); f == nil {
			t.Error("the younger one gets it")
		}
		if b, f := y.Reserve("desk", elder); f != nil {
			t.Error(f)
		} else {
			y.rt.want[b.ID] = 4
		}
	})
}

func TestDrainForAllButOne(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		ask := func(id, who string) string {
			r := late(id, 1)
			r.Agent = who
			if _, f := y.Reserve("desk", r); f != nil {
				return f.Code
			}
			return ""
		}
		if c := ask("a", "other-one"); c != "" {
			t.Fatal(c)
		}
		if f := y.DrainFor("desk", "bench"); f != nil {
			t.Fatal(f)
		}
		look := func() {
			t.Helper()
			m := y.Status().Machine
			if m.State != "draining" || m.OnlyFor == nil || m.OnlyFor.Agent != "bench" || m.OnlyFor.Others > 1 {
				t.Errorf("%+v", m)
			}
			for who, want := range map[string]string{"bench": "", "bench-7": "", "benchmark": "draining", "other": "draining", "": "draining"} {
				if c := ask("r-"+who, who); c != want {
					t.Errorf("%q: %q instead of %q", who, c, want)
				}
			}
		}
		look()
		if m := y.Status().Machine; m.OnlyFor.Others != 1 || m.Free.CPU != 1 {
			t.Errorf("%+v", m)
		}
		y.Shutdown("update")
		y.beat.Lock()
		y.open(4)
		y.beat.Unlock()
		look()
		y.SetDrain(false)
		if c := ask("b", "other"); c != "" || y.Status().Machine.OnlyFor != nil {
			t.Error(c)
		}
	})
}

// Everything at once, in any order. The rules hold after each step.
func TestAnyOrder(t *testing.T) {
	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			inYard(t, 17, func(y *yard) {
				rnd, luck := rand.New(rand.NewPCG(seed, 1)), rand.New(rand.NewPCG(seed, 2))
				y.extraCores, y.extraMem = 50+rnd.IntN(250), 90
				y.rt.fails = func(string, []int) error {
					if luck.IntN(12) == 0 {
						return errors.New("the kernel says no")
					}
					return nil
				}
				type mine struct {
					id    string
					execs []string
				}
				var boxes []*mine
				var outside []api.BoxRequest // they go on asking
				knock := func(r api.BoxRequest) bool {
					b, f := y.Reserve("desk", r)
					if f == nil {
						y.rt.mu.Lock()
						y.rt.want[b.ID] = r.CPU
						y.rt.mu.Unlock()
						_, _ = y.Wait(context.Background(), b.ID, time.Second)
						boxes = append(boxes, &mine{id: b.ID})
					}
					return f == nil
				}
				for step := range 250 {
					switch k := rnd.IntN(20); {
					case k < 6:
						r := late(fmt.Sprint("r", step), 1+rnd.IntN(4))
						if rnd.IntN(4) == 0 {
							r.CPU = 5 + rnd.IntN(13)
						}
						r.LateCores = rnd.IntN(5) > 0
						r.Keep, r.HoldCores, r.Urgent, r.CoresNow = rnd.IntN(3) == 0, rnd.IntN(5) == 0, rnd.IntN(6) == 0, rnd.IntN(4) == 0
						r.HoldS = 1200
						if rnd.IntN(5) == 0 {
							r.MemMB = 10000 + rnd.IntN(50000) // memory runs out too
						}
						if !knock(r) && len(outside) < 6 && rnd.IntN(2) == 0 {
							r.CoresNow = false
							outside = append(outside, r)
						}
					case k < 13 && len(boxes) > 0:
						b := boxes[rnd.IntN(len(boxes))]
						q := api.ExecRequest{Command: fmt.Sprintf("c%d %ds", step, 1+rnd.IntN(90)), RequestID: fmt.Sprint(step), Queue: rnd.IntN(6) > 0, WaitS: rnd.IntN(600), TimeoutS: 1 + rnd.IntN(100)}
						if id, f := y.Start(b.id, q); f == nil {
							b.execs = append(b.execs, id)
						}
					case k < 15 && len(boxes) > 0:
						i := rnd.IntN(len(boxes))
						go y.Close(boxes[i].id, "stopped", "")
						boxes = slices.Delete(boxes, i, i+1)
					case k < 16 && len(boxes) > 0:
						if b := boxes[rnd.IntN(len(boxes))]; len(b.execs) > 0 {
							go y.Cancel(context.Background(), b.id, b.execs[rnd.IntN(len(b.execs))], "", "desk")
						}
					case k == 16:
						y.host.mu.Lock()
						y.host.strain = []string{"", "", "stay"}[rnd.IntN(3)]
						y.host.mu.Unlock()
					default:
						time.Sleep(time.Duration(rnd.IntN(30)) * time.Second)
					}
					for _, b := range boxes {
						for _, id := range b.execs {
							if rnd.IntN(4) > 0 {
								_, _ = y.RenewExec(b.id, id, "", 0)
							}
						}
						_, _ = y.Renew(b.id, 0)
					}
					outside = slices.DeleteFunc(outside, knock)
					if len(outside) > 0 && rnd.IntN(12) == 0 {
						y.Unwait(outside[0].RequestID)
						outside = outside[1:]
					}
					if rnd.IntN(3) > 0 {
						y.settle()
					}
				}
				y.host.mu.Lock()
				y.host.strain = ""
				y.host.mu.Unlock()
			})
		})
	}
}
