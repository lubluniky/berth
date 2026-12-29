package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

const statText = `cpu  1000 50 200 9000 100 5 45 10 400 20
cpu0 600 50 100 4000 60 5 45 10 400 20
cpu2 400 0 100 5000 40 0 0 0 0 0
intr 12345 0 1 2
ctxt 99
btime 1766700000
`

func TestParseStat(t *testing.T) {
	all, cores, online, whole := parseStat([]byte(statText), nil, true)
	// guest and guest_nice are in user and nice already.
	if !whole || online != 2 || all != (ticks{9100, 1310}) {
		t.Fatal(all, online, whole)
	}
	if want := []ticks{{4060, 810}, noTicks, {5040, 500}}; !slices.Equal(cores, want) {
		t.Fatal(cores)
	}
	if _, cores, online, whole := parseStat([]byte(statText), cores, false); len(cores) != 0 || online != 2 || !whole {
		t.Fatal("a guest must not look at single cores", cores, online, whole)
	}
	// Cut anywhere before the line after the cores: nothing may be taken for true.
	for i := range strings.Index(statText, "intr") + len("intr 12345 0 1 2") {
		if _, _, _, whole := parseStat([]byte(statText[:i]), nil, true); whole {
			t.Fatalf("whole at %d", i)
		}
	}
	for _, s := range []string{"", "\n", "intr 1\n", "cpu\nintr 1\n", "cpu x\ncpu0 1\nintr\n", "cpu99999999999999999999 1 2 3 4\nx\n"} {
		parseStat([]byte(s), nil, true)
	}
}

// machine makes /proc/stat of a machine whose cores work for a given share of the time.
type machine struct {
	wall int64
	mono time.Duration
	busy []int64
	idle []int64
}

func newMachine(cores int) *machine {
	return &machine{wall: 1766700000000, busy: make([]int64, cores), idle: make([]int64, cores)}
}

func (m *machine) stat() []byte {
	var b strings.Builder
	var all ticks
	for i := range m.busy {
		all.busy, all.idle = all.busy+m.busy[i], all.idle+m.idle[i]
	}
	fmt.Fprintf(&b, "cpu  %d 0 0 %d 0 0 0 0 0 0\n", all.busy, all.idle)
	for i := range m.busy {
		fmt.Fprintf(&b, "cpu%d %d 0 0 %d 0 0 0 0 0 0\n", i, m.busy[i], m.idle[i])
	}
	b.WriteString("intr 1\n")
	return []byte(b.String())
}

func (m *machine) run(d time.Duration, load ...float64) {
	m.wall += d.Milliseconds()
	m.mono += d
	for i, l := range load {
		n := d.Milliseconds() / 10
		w := int64(l * float64(n))
		m.busy[i], m.idle[i] = m.busy[i]+w, m.idle[i]+n-w
	}
}

func (m *machine) read(t *testing.T, r *Recorder) {
	t.Helper()
	if !r.add(m.wall, m.mono, m.stat()) {
		t.Fatal("not read")
	}
}

func own(t *testing.T, r *Recorder, since string) (api.Track, string) {
	t.Helper()
	l, next := r.since("t", since)
	if len(l) == 0 {
		return api.Track{}, next
	}
	if len(l) != 1 || l[0].Machine != "t" || l[0].FromMS%api.TrackStepMS != 0 {
		t.Fatalf("%+v", l)
	}
	return l[0], next
}

const beat = api.TrackStepMS * time.Millisecond

func TestRecord(t *testing.T) {
	r, m := newRecorder(true), newMachine(3)
	m.read(t, r)
	if l, _ := r.since("t", "all"); l != nil {
		t.Fatal("one reading says nothing yet", l)
	}
	for _, l := range [][]float64{{0, .5, 1}, {1, .04, .96}, {.33, 0, 0}} {
		m.run(beat, l...)
		m.read(t, r)
	}
	got, next := own(t, r, "all")
	if want := (api.Track{Machine: "t", FromMS: 1766700002000, StepMS: 2000, Cores: []string{"akd", "faa", "kka"}, Total: []int16{15, 20, 3}}); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("\n%v\n%v", got, want)
	}
	// Only what is new.
	if got, again := own(t, r, next); got.Total != nil || again != next {
		t.Fatal(got, again)
	}
	m.run(beat, 1, 1, 1)
	m.read(t, r)
	got, _ = own(t, r, next)
	if got.FromMS != 1766700008000 || !slices.Equal(got.Total, []int16{30}) || !slices.Equal(got.Cores, []string{"k", "k", "k"}) {
		t.Fatal(got)
	}
	// Asked from before a restart of the agent, or with nonsense: everything.
	for _, s := range []string{"1.883350001", "x", ".", "", next + "x"} {
		if got, _ := own(t, r, s); len(got.Total) != 4 {
			t.Fatal(s, got)
		}
	}
}

func TestGuestRecordsOnlyTheWhole(t *testing.T) {
	r, m := newRecorder(false), newMachine(4)
	for range 3 {
		m.read(t, r)
		m.run(beat, 1, 1, 0, 0)
	}
	got, _ := own(t, r, "all")
	if got.Cores != nil || r.own.cores != nil || !slices.Equal(got.Total, []int16{20, 20}) {
		t.Fatal(got)
	}
	if b, _ := json.Marshal(got); strings.Contains(string(b), "cores") {
		t.Fatal(string(b))
	}
}

func TestGapsAreNoData(t *testing.T) {
	busy := []float64{1, 1}
	for name, c := range map[string]struct {
		gap   func(m *machine)
		total []int16
	}{
		"one reading late":         {func(m *machine) { m.run(2*beat, busy...) }, []int16{20, -1, -1, 20}},
		"the machine stood still":  {func(m *machine) { m.wall += 8000; m.run(beat, busy...) }, []int16{20, -1, -1, -1, -1, -1, 20}},
		"time passed, no ticks":    {func(m *machine) { m.wall += 2000; m.mono += beat; m.busy[0] += 3 }, []int16{20, -1, 20}},
		"the counters fell":        {func(m *machine) { m.run(beat); m.busy[0], m.idle[0], m.busy[1], m.idle[1] = 1, 1, 1, 1 }, []int16{20, -1, 20}},
		"clock set ahead a little": {func(m *machine) { m.wall += 600; m.run(beat, busy...) }, []int16{20, -1, 20}},
		"clock set back":           {func(m *machine) { m.wall -= 3 * 2000; m.run(beat, busy...) }, []int16{-1, 20}},
	} {
		r, m := newRecorder(true), newMachine(2)
		if name == "clock set back" {
			for range 3 { // something that the new time can fall into
				m.read(t, r)
				m.run(beat, busy...)
			}
		} else {
			m.read(t, r)
			m.run(beat, busy...)
		}
		m.read(t, r)
		_, next := own(t, r, "all")
		c.gap(m)
		m.read(t, r)
		m.run(beat, busy...)
		m.read(t, r)
		got, _ := own(t, r, "all")
		if !slices.Equal(got.Total, c.total) {
			t.Errorf("%s: %v instead of %v", name, got.Total, c.total)
		}
		for i, v := range got.Total {
			if want := map[int16]byte{-1: '.', 20: 'k'}[v]; got.Cores[1][i] != want {
				t.Errorf("%s: core %q", name, got.Cores[1])
			}
		}
		if name == "clock set back" {
			if again, _ := own(t, r, next); len(again.Total) != len(got.Total) {
				t.Errorf("the client is not told to take everything anew: %v", again)
			}
		}
	}
}

func TestRingKeepsAnHour(t *testing.T) {
	r, m := newRecorder(true), newMachine(2)
	m.read(t, r)
	begin := m.wall
	for i := range 2*slots + 7 {
		m.run(beat, float64(i%11)/10, 0)
		m.read(t, r)
	}
	got, _ := own(t, r, "all")
	if len(got.Total) != slots || len(got.Cores) != 2 || len(got.Cores[0]) != slots {
		t.Fatal(len(got.Total), len(got.Cores))
	}
	for i, v := range got.Total {
		n := (got.FromMS+int64(i)*2000-begin)/2000 - 1
		if int64(v) != n%11 || got.Cores[0][i] != 'a'+byte(n%11) || got.Cores[1][i] != 'a' {
			t.Fatal(i, n, v, string(got.Cores[0][i]))
		}
	}
	// Across the end of the ring, after a pause of 40 minutes, and after one of two hours.
	m.wall += 40 * 60 * 1000
	m.read(t, r)
	got, _ = own(t, r, "all")
	if len(got.Total) != slots || got.Total[slots-1] != -1 || got.Total[slots-1200] != -1 || got.Total[slots-1201] < 0 {
		t.Fatal(len(got.Total), got.Total[slots-1202:slots-1198])
	}
	m.wall += 2 * 3600 * 1000
	m.read(t, r)
	if got, _ = own(t, r, "all"); !slices.Equal(got.Total, []int16{-1}) {
		t.Fatal(got.Total)
	}
	// A clock that was wrong by a year for a while.
	m.wall -= 365 * 86400 * 1000
	m.read(t, r)
	m.run(beat, 1, 1)
	m.read(t, r)
	if got, _ = own(t, r, "all"); !slices.Equal(got.Total, []int16{-1, 20}) {
		t.Fatal(got.Total)
	}
}

func TestCoreComesAndGoes(t *testing.T) {
	r, m := newRecorder(true), newMachine(1)
	m.read(t, r)
	m.run(beat, 1)
	m.read(t, r)
	m.busy, m.idle = append(m.busy, 500), append(m.idle, 500)
	for range 2 {
		m.run(beat, 1, 1)
		m.read(t, r)
	}
	m.busy, m.idle = m.busy[:1], m.idle[:1]
	m.run(beat, 1)
	m.read(t, r)
	if got, _ := own(t, r, "all"); !slices.Equal(got.Cores, []string{"kkkk", "..k."}) {
		t.Fatal(got.Cores)
	}
}

func TestMacsAreRecorded(t *testing.T) {
	a, _, c := setup(t, newRT())
	read := func(moment string) (map[string][]int16, string) {
		l, next := a.rec.since("t", moment)
		out := map[string][]int16{}
		for _, x := range l {
			out[x.Machine] = x.Total
			if x.Cores != nil {
				t.Fatal(x)
			}
		}
		return out, next
	}
	a.ReportClient(api.Machine{Name: "desk", CPUUsed: 3.14})
	c.add(30 * time.Second)
	a.ReportClient(api.Machine{Name: "desk", CPUUsed: 5})
	got, _ := read("all")
	want := append([]int16{31}, slices.Repeat([]int16{50}, 15)...)
	if !slices.Equal(got["desk"], want) {
		t.Fatal(got)
	}
	c.add(5 * time.Minute) // the Mac slept
	a.ReportClient(api.Machine{Name: "desk", CPUUsed: 1})
	got, _ = read("all")
	if l := got["desk"]; len(l) != 166 || l[165] != 10 || l[164] != -1 || l[16] != -1 || l[15] != 50 {
		t.Fatal(len(l), l)
	}
	c.add(2 * time.Hour)
	a.ReportClient(api.Machine{Name: "laptop", CPUUsed: 1})
	if got, _ = read("all"); len(got) != 1 || len(got["laptop"]) != 1 {
		t.Fatal(got)
	}
}

// A report is late for the moment that a client asked about, and must still reach it.
func TestMacsReportBetweenTwoQuestions(t *testing.T) {
	r, m := newRecorder(false), newMachine(1)
	seen := map[int64]int16{}
	moment := "all"
	for i := range 201 {
		m.read(t, r)
		if i%15 == 3 {
			r.report("desk", m.wall+900, float64(i))
		}
		if i%4 == 0 && (i < 60 || i > 100) { // a client that is also away for a while
			var l []api.Track
			l, moment = r.since("t", moment)
			for _, x := range l {
				for j, v := range x.Total {
					if x.Machine == "desk" && v >= 0 {
						seen[x.FromMS/2000+int64(j)] = v
					}
				}
			}
		}
		m.run(beat, 0)
	}
	for s := r.macs["desk"].oldest(); s <= r.macs["desk"].last; s++ {
		if v, ok := seen[s]; !ok || v != r.macs["desk"].At(s) {
			t.Fatal(s-r.macs["desk"].first, v, ok, r.macs["desk"].At(s))
		}
	}
}

func TestTracksOnlyForThoseWhoAsk(t *testing.T) {
	a, _, _ := setup(t, newRT())
	m := newMachine(2)
	for range 3 {
		m.read(t, a.rec)
		m.run(beat, 1, 0)
	}
	ask := func(q string) (string, api.ServerStatus) {
		q = "/v1/status" + q
		w := httptest.NewRecorder()
		rq := httptest.NewRequest("GET", q, nil)
		rq.Host = "t"
		rq.Header.Set(api.Header, "1")
		a.Handler(true, nil).ServeHTTP(w, rq)
		var s api.ServerStatus
		if err := json.Unmarshal(w.Body.Bytes(), &s); err != nil {
			t.Fatal(err)
		}
		return w.Body.String(), s
	}
	if b, _ := ask("?cache="); strings.Contains(b, "tracks") { // what an old client sends
		t.Fatal(b)
	}
	_, s := ask("?tracks=all")
	if len(s.Tracks) != 1 || len(s.Tracks[0].Total) != 2 || s.Machine.CPUsTasks != "0-7" {
		t.Fatalf("%+v", s)
	}
	if _, s = ask("?tracks=" + s.TracksNext); s.Tracks != nil || s.TracksNext == "" {
		t.Fatalf("%+v", s)
	}
}

func TestCoreList(t *testing.T) {
	for want, l := range map[string][]int{"": nil, "3": {3}, "1-3": {3, 1, 2}, "0,2-3,17": {17, 0, 3, 2}, "1,9": {1, 9}} {
		if got := coreList(l); got != want {
			t.Errorf("%v: %q", l, got)
		}
	}
}

func TestOldHistoryIsRead(t *testing.T) {
	rt := newRT()
	a, _, _ := setup(t, rt)
	old := `{"id":"t-abcdef","machine":"t","agent":"x","client":"desk","project":"p","command":"make","result":"ok","exit_code":0,"cpu":4,"mem_mb":100,"mem_peak_mb":50,"cpu_seconds":1.5,"started_ms":5,"finished_ms":9,"duration_ms":4}` + "\n"
	if err := os.WriteFile(filepath.Join(a.Dir, "history.jsonl"), []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := New(a.Cfg, rt, a.Host, a.Dir, a.LogDir, []int{1, 2, 3, 4, 5, 6, 7, 8})
	if err != nil {
		t.Fatal(err)
	}
	b, f := a.Reserve("desk", req("r", 3, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	if _, f := a.Start(b.ID, api.ExecRequest{Command: "true", RequestID: "e"}); f != nil {
		t.Fatal(f)
	}
	idle(t, a, b.ID)
	a.Close(b.ID, "ok", "")
	a, err = New(a.Cfg, rt, a.Host, a.Dir, a.LogDir, []int{1, 2, 3, 4, 5, 6, 7, 8})
	if err != nil {
		t.Fatal(err)
	}
	h := a.Status().History
	if len(h) != 2 || h[1].ID != "t-abcdef" || h[1].CPU != 4 || h[1].CPUs != "" || h[0].CPUs != "1-3" || b.CPUs != "1-3" {
		t.Fatalf("%+v", h)
	}
	if j, _ := json.Marshal(h[1]); strings.Contains(string(j), "cpus") {
		t.Fatal(string(j))
	}
}

// ---- processes ----

type fakeProc struct {
	t  *testing.T
	fs procFS
}

func newProcs(t *testing.T) *fakeProc {
	d := t.TempDir()
	p := &fakeProc{t, procFS{d + "/proc", d + "/cg"}}
	p.write("proc/uptime", "1000.00 5.00\n")
	p.write("cg/jobs/a/cgroup.procs", "")
	return p
}

func (p *fakeProc) write(name, s string) {
	p.t.Helper()
	name = filepath.Join(filepath.Dir(p.fs.proc), name)
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		p.t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(s), 0o644); err != nil {
		p.t.Fatal(err)
	}
}

func (p *fakeProc) add(pid, ppid int, cg, comm, cmd string, start, ticks int) {
	p.t.Helper()
	d := fmt.Sprintf("proc/%d/", pid)
	p.write(d+"cgroup", "0::"+cg+"\n")
	p.write(d+"cmdline", cmd)
	pages := 8 << 20 / os.Getpagesize()
	p.write(d+"stat", fmt.Sprintf("%d (%s) S %d 1 1 0 -1 4194304 1 1 1 1 %d %d 0 0 20 0 9 0 %d 99999 %d 1 1 1 1 1 0 0 0 0 0 0 0 0 17 %d 0 0 0 0 0\n", pid, comm, ppid, ticks/2, ticks-ticks/2, start, pages, pid%7))
}

func TestProcs(t *testing.T) {
	p := newProcs(t)
	p.write("cg/jobs/a/cgroup.procs", "30\n10\n20\n40\n50\n60\n")
	p.write("cg/jobs/a/deep/er/cgroup.procs", "70\n")
	p.add(10, 5, "/jobs/a", "sh", "/bin/sh\x00-c\x00make  all\x00", 10000, 100)
	p.add(30, 10, "/jobs/a", "make", "make\x00all\x00", 20000, 100)
	p.add(20, 10, "/jobs/a", "tee", "tee\x00log\x00", 20001, 0)
	p.add(70, 30, "/jobs/a/deep/er", "cc) S 1 (x\n", "", 30000, 0)
	p.add(40, 1, "/system.slice/secret.service", "secret", "secret\x00--key\x00", 1, 0) // the number went to another one
	p.add(50, 1, "/jobs/ab", "neighbour", "neighbour\x00", 1, 0)
	// 60 has ended
	w := newProcWatch()
	w.read(p.fs, p.fs.cgroup+"/jobs/a")
	p.write("proc/uptime", "1002.00 5.00\n")
	p.add(30, 10, "/jobs/a", "make", "make\x00all\x00", 20000, 400)
	p.add(80, 30, "/jobs/a", "new", "new\x00", 100100, 50)
	p.write("cg/jobs/a/cgroup.procs", "30\n10\n20\n40\n50\n60\n80\n")
	got := w.read(p.fs, p.fs.cgroup+"/jobs/a")
	want := []api.Proc{
		{PID: 10, PPID: 0, Core: 3, RSSMB: 8, Seconds: 902, Command: "/bin/sh -c make all"},
		{PID: 30, PPID: 10, Core: 2, CPUPct: 150, RSSMB: 8, Seconds: 802, Command: "make all"},
		{PID: 70, PPID: 30, Core: 0, RSSMB: 8, Seconds: 702, Command: "[cc) S 1 (x]"},
		{PID: 80, PPID: 30, Core: 3, CPUPct: 25, RSSMB: 8, Seconds: 1, Command: "new"},
		{PID: 20, PPID: 10, Core: 6, RSSMB: 8, Seconds: 801, Command: "tee log"},
	}
	if !slices.Equal(got.Procs, want) || got.More != 0 {
		t.Fatalf("more %d\n%+v\n%+v", got.More, got.Procs, want)
	}
	// Never the whole machine, whatever the engine says.
	if inside(p.fs.open(10), "") || inside(p.fs.open(10), "/") {
		t.Fatal("the root counts as a task")
	}
}

func TestProcsOfAForkBomb(t *testing.T) {
	p := newProcs(t)
	var b strings.Builder
	for i := range 100000 {
		fmt.Fprintf(&b, "%d\n", 100+i)
	}
	p.write("cg/jobs/a/cgroup.procs", b.String())
	for i := range procsRead + 50 {
		p.add(100+i, 99+i/2, "/jobs/a", "x", strings.Repeat("y", 100000), 10, 10)
	}
	w := newProcWatch()
	w.read(p.fs, p.fs.cgroup+"/jobs/a")
	p.write("proc/uptime", "1001.00 5.00\n")
	p.add(1099, 100, "/jobs/a", "busy", "busy", 10, 90)
	got := w.read(p.fs, p.fs.cgroup+"/jobs/a")
	if len(got.Procs) != api.MaxProcs || got.More != 100000-api.MaxProcs {
		t.Fatal(len(got.Procs), got.More)
	}
	if len(w.used) != procsRead {
		t.Fatal("looked at", len(w.used))
	}
	at := map[int]int{}
	for i, q := range got.Procs {
		at[q.PID] = i
		if up, ok := at[q.PPID]; q.PPID != 0 && (!ok || up >= i) || len([]rune(q.Command)) > api.MaxCommand {
			t.Fatal(i, q)
		}
	}
	if _, ok := at[1099]; !ok {
		t.Fatal("the one that works is missing")
	}
}

func TestProcsOfABox(t *testing.T) {
	p := newProcs(t)
	rt := newRT()
	rt.block = make(chan struct{})
	a, _, _ := setup(t, rt)
	a.fs = p.fs
	ctx := context.Background()
	if _, f := a.Procs(ctx, "t-nosuch"); f == nil || f.Code != "not-found" {
		t.Fatal(f)
	}
	b, _ := a.Reserve("desk", req("r", 1, 1024))
	ready(t, a, b.ID)
	if got, f := a.Procs(ctx, b.ID); f != nil || got.Procs == nil || len(got.Procs) != 0 {
		t.Fatal(got, f)
	}
	rt.cgroup = p.fs.cgroup + "/jobs/a"
	p.write("cg/jobs/a/cgroup.procs", "10\n")
	p.add(10, 5, "/jobs/a", "sh", "sh", 10000, 100)
	id, f := a.Start(b.ID, api.ExecRequest{Command: "make", RequestID: "e"})
	if f != nil {
		t.Fatal(f)
	}
	got, f := a.Procs(ctx, id)
	if f != nil || got.ID != id || len(got.Procs) != 1 || got.Procs[0].Command != "sh" {
		t.Fatal(got, f)
	}
	// Several who ask at once cost one reading.
	p.write("cg/jobs/a/cgroup.procs", "")
	if got, _ = a.Procs(ctx, b.ID); len(got.Procs) != 1 {
		t.Fatal(got)
	}
	if _, f := a.Procs(ctx, b.ID+".2"); f == nil || f.Code != "not-found" {
		t.Fatal("a command that is not there", f)
	}
	// A reading that hangs holds up nobody for long.
	a.boxes[b.ID].procs.turn <- struct{}{}
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, f := a.Procs(short, b.ID); f == nil || f.Code != "busy" {
		t.Fatal(f)
	}
	<-a.boxes[b.ID].procs.turn
	close(rt.block)
	a.Close(b.ID, "ok", "")
	if _, f := a.Procs(ctx, b.ID); f == nil || f.Code != "not-found" {
		t.Fatal(f)
	}
}

func BenchmarkRecord(b *testing.B) {
	for _, cores := range []int{8, 18, 128} {
		b.Run(fmt.Sprint(cores), func(b *testing.B) {
			r, m := newRecorder(true), newMachine(cores)
			load := slices.Repeat([]float64{.5}, cores)
			b.ReportAllocs()
			for b.Loop() {
				m.run(beat, load...)
				b.StopTimer()
				s := m.stat()
				b.StartTimer()
				r.add(m.wall, m.mono, s)
			}
		})
	}
}

func TestRecordOutlivesTheAgent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "load.gob")
	r, m := newRecorder(true), newMachine(2)
	for range 4 {
		m.read(t, r)
		r.report("desk", m.wall, 2)
		m.run(beat, 1, .5)
	}
	if err := r.save(path); err != nil {
		t.Fatal(err)
	}
	m.run(3*beat, 1, 1) // the agent is away
	start := func(each bool) *Recorder {
		r := newRecorder(each)
		if err := r.load(path, time.UnixMilli(m.wall)); err != nil {
			t.Fatal(err)
		}
		return r
	}
	n := start(true)
	for range 2 {
		m.read(t, n)
		m.run(beat, 0, 0)
	}
	l, _ := n.since("t", "all")
	if len(l) != 2 || !slices.Equal(l[0].Total, []int16{15, 15, 15, -1, -1, -1, -1, 0}) || !slices.Equal(l[0].Cores, []string{"kkk....a", "fff....a"}) {
		t.Fatalf("%+v", l)
	}
	if l[1].Machine != "desk" || len(l[1].Total) != 4 || l[1].Total[3] != 20 {
		t.Fatalf("%+v", l[1])
	}
	// A guest keeps no cores, and a clock that was set back takes the future away.
	if g := start(false); g.own.cores != nil || g.own.last == 0 {
		t.Fatal(g.own)
	}
	b := newRecorder(true)
	if err := b.load(path, time.UnixMilli(m.wall-3600_000)); err != nil || b.own.last != 0 || len(b.macs) != 0 {
		t.Fatal(err, b.own.last, b.macs)
	}
	// Two hours later nothing of it is worth showing.
	if err := b.load(path, time.UnixMilli(m.wall+7200_000)); err != nil || b.own.last != 0 || len(b.macs) != 0 {
		t.Fatal(err, b.own.last, b.macs)
	}
}

func TestDamagedRecordIsNoTrouble(t *testing.T) {
	path := filepath.Join(t.TempDir(), "load.gob")
	r, m := newRecorder(true), newMachine(2)
	for range 4 {
		m.read(t, r)
		m.run(beat, 1, .5)
	}
	if err := r.save(path); err != nil {
		t.Fatal(err)
	}
	whole, _ := os.ReadFile(path)
	for i := 0; i < len(whole); i += 1 + len(whole)/400 {
		for _, bad := range [][]byte{whole[:i], append(append(slices.Clone(whole[:i]), whole[i]^0x55), whole[i+1:]...)} {
			if err := os.WriteFile(path, bad, 0o600); err != nil {
				t.Fatal(err)
			}
			n, c := newRecorder(true), *m
			_ = n.load(path, time.UnixMilli(m.wall))
			for range 3 {
				c.read(t, n)
				c.run(beat, 1, 1)
			}
			if _, err := json.Marshal(first(n.since("t", "all"))); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func first(l []api.Track, _ string) []api.Track { return l }
