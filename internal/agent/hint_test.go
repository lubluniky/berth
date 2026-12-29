package agent

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func checkAdvice(t *testing.T, d map[string]any, how string, runs, cpu, mem int) {
	t.Helper()
	v, _ := d["advice"].(map[string]any)
	if how == "" && d["advice"] == nil {
		return
	}
	if how == "" || v["how"] != how || v["runs"] != float64(runs) || v["cpu"] != float64(cpu) || v["mem_mb"] != float64(mem) {
		t.Errorf("advice %v, want %q from %d runs, %d cores and %d MB", d["advice"], how, runs, cpu, mem)
	}
}

// Look only at the JSON that a client could have got from old and new agents.
func TestAdviceSteps(t *testing.T) {
	a, w, c, rt := working(t)
	q := req("", 6, 8192)
	q.Files = "disk"
	run := func(cmd, agent string) map[string]any {
		t.Helper()
		q.Agent = agent
		w.once(a, c, q, api.ExecRequest{Command: cmd, Env: map[string]string{"V": "private-value"}})
		l := kinds(w.record(0), "done")
		d := l[len(l)-1]
		if d["cpu"] != 6.0 || d["mem_mb"] != 8192.0 || w.history()[0]["advice"] != nil {
			t.Fatal("advice changed the request or the status")
		}
		return d
	}
	rt.use.PeakMB = 1101
	for range 3 {
		checkAdvice(t, run("build 7 abcdef1", "x"), "", 0, 0, 0)
	}
	checkAdvice(t, run("build 7 abcdef2", "y"), "same", 3, 2, 1432)
	checkAdvice(t, run("build 82 0fedabc", "x"), "pattern", 4, 2, 1432)
	checkAdvice(t, run("check", "x"), "agent", 4, 2, 1432)
	checkAdvice(t, run("other", "x2"), "project", 6, 2, 1432)
	_, raw := w.ask("GET", "/v1/record?since=0", nil)
	if strings.Contains(string(raw), "private-value") {
		t.Error("record contains a variable value")
	}
}

func TestAdviceWindowAndMemoryKills(t *testing.T) {
	for _, code := range []int{137, 0} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			a, w, c, rt := working(t)
			q := req("", 6, 4096)
			q.Files = "disk"
			run := func(cmd string) { w.once(a, c, q, api.ExecRequest{Command: cmd}) }
			rt.kill, rt.code, rt.use.PeakMB = true, code, 4096
			run("lost")
			rt.kill, rt.code = false, 0
			run("first")
			rt.use.PeakMB = 1001
			for range 20 {
				run("small")
			}
			rt.code, rt.use.PeakMB = 1, 4000
			run("small")
			rt.code = 0
			run("small")
			q.MemMB, q.Agent = 8192, "other"
			run("lost")
			l := kinds(w.record(0), "done")
			checkAdvice(t, l[len(l)-2], "same", 20, 2, 1302)
			checkAdvice(t, l[len(l)-1], "project", 20, 2, 8192)
			checkAdvice(t, l[3], "", 0, 0, 0) // killed, first, small: only two good
		})
	}
}

func TestAdviceGuestAndSwitch(t *testing.T) {
	a, w, c, _ := working(t)
	a.Cfg.Class = "guest"
	a.Host.(*fakeHost).has(16384, 1024)
	q := req("", 2, 2048)
	q.Files = "disk"
	run := func() { w.once(a, c, q, api.ExecRequest{Command: "build"}) }
	for range 4 {
		run()
	}
	p := filepath.Join(a.Dir, "advice-off")
	if err := os.WriteFile(p, nil, 0600); err != nil {
		t.Fatal(err)
	}
	run()
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	run()
	l := kinds(w.record(0), "done")
	checkAdvice(t, l[3], "same", 3, 2, 1430)
	checkAdvice(t, l[4], "", 0, 0, 0)
	checkAdvice(t, l[5], "same", 5, 2, 1430)
}

func TestAdviceBeforeWaiting(t *testing.T) {
	inYard(t, 4, func(y *yard) {
		r := late("queued", 4)
		r.Project = "p"
		box := y.box(r)
		other := y.box(late("busy", 4))
		_, finish := y.run(other, "busy 20s", time.Minute)
		y.settle()
		prior := api.Done{Same: "another", Project: "p", Agent: "x", Command: "test", MemPeakMB: 800, DurationMS: 1000, CPUSeconds: 2.01, Result: "ok"}
		for range 3 {
			y.book.remember(&prior)
		}
		id, wait := y.run(box, "queued 2s", time.Minute)
		y.settle()
		prior.MemPeakMB = 9000
		y.book.remember(&prior)
		finish()
		if d := wait(); d.CoresWaitMS < 10000 {
			y.Fatal("did not queue")
		}
		w := web{y.T, y.Handler(true, nil)}
		for _, d := range kinds(w.record(0), "done") {
			if d["id"] == id {
				checkAdvice(y.T, d, "agent", 3, 3, 1040)
				return
			}
		}
		y.Fatal("missing record")
	})
}

func TestAdviceRestoresHistory(t *testing.T) {
	a, w, c, _ := working(t)
	q := req("", 2, 2048)
	for i := range 3 {
		w.once(a, c, q, api.ExecRequest{Command: fmt.Sprintf("build %d", i)})
	}
	a.book.flush(true)
	b, w := again(t, a)
	defer b.book.flush(true)
	w.once(b, c, q, api.ExecRequest{Command: "build 100"})
	checkAdvice(t, kinds(w.record(0), "done")[3], "pattern", 3, 2, 1430)
}

func TestAdviceSnapshot(t *testing.T) {
	k := new(book)
	d := api.Done{Project: "p", Agent: "x", Command: "compile 1", MemPeakMB: 900, DurationMS: 1000, CPUSeconds: 1.1, Result: "ok"}
	for range 3 {
		k.remember(&d) // older agent, no Same
	}
	d.Project = "elsewhere"
	for range pastKept - 3 {
		k.remember(&d)
	}
	first := k.pastRuns()
	k.remember(&d) // make room for a new run without changing the snapshot
	keys := keysFor("new", patternKey("p", "compile 22"), "x", "p")
	if got := predict(first, keys, 2048); got == nil || *got != (api.Advice{How: "pattern", Runs: 3, CPU: 2, MemMB: 1170}) {
		t.Errorf("old snapshot changed: %+v", got)
	}
	if len(k.pastRuns()) > pastKept || predict(k.pastRuns(), keys, 2048) != nil {
		t.Error("old runs not dropped")
	}
}

func BenchmarkAdvice(b *testing.B) {
	k := new(book)
	for i := range pastKept {
		d := api.Done{Same: fmt.Sprintf("%016x", i), Project: "p", Agent: "x", Command: "compile 1", MemPeakMB: 900, DurationMS: 1000, CPUSeconds: 1.1, Result: "ok"}
		k.remember(&d)
	}
	b.Run("snapshot", func(b *testing.B) {
		for b.Loop() {
			k.pastRuns()
		}
	})
	b.Run("lookup5000", func(b *testing.B) {
		keys := keysFor("ffffffffffffffff", patternKey("p", "run"), "y", "p")
		for b.Loop() {
			if v := predict(k.pastRuns(), keys, 2048); v == nil || v.How != "project" || v.Runs != 20 {
				b.Fatal(v)
			}
		}
	})
}

func TestAdviceGuardWithoutPeak(t *testing.T) {
	k := new(book)
	d := api.Done{Same: "same", Project: "p", MemMB: 4096, Reason: shortOf(100), Result: "evicted"}
	k.remember(&d)
	d.Result, d.Reason, d.MemPeakMB, d.DurationMS, d.CPUSeconds = "ok", "", 800, 1000, 1.3
	for range 3 {
		k.remember(&d)
	}
	if v := predict(k.pastRuns(), keysFor("same", "", "", "p"), 2048); v == nil || v.MemMB < 4096 {
		t.Errorf("guard killed it before the peak could be measured: %+v", v)
	}
}

// What only the advice looks at leaves the hint as it was: it still knows of the run that
// was killed for want of memory.
func TestHintKeepsItsOwnHistory(t *testing.T) {
	k := &book{}
	run := func(same, result string, peak int) *api.Done {
		d := &api.Done{Project: "p", Agent: "a", Command: "c", Same: same, Result: result, CPU: 4, MemMB: 8192, MemPeakMB: peak, CPUSeconds: 1, DurationMS: 1000}
		if result == "evicted" {
			d.Reason = "only 100 MB of memory left on the machine"
		}
		k.remember(d)
		return d
	}
	run("s", "oom", 8192)
	for i := range pastKept - 4 {
		run(fmt.Sprint("other", i), "ok", 100)
	}
	run("s", "evicted", 0)
	var d *api.Done
	for range 3 {
		d = run("s", "ok", 500)
	}
	if h := k.hint(d, 8192); strings.Contains(h, "--mem") {
		t.Error("too little for a run that was killed:", h)
	}
}

func TestAdviceCountsWholeCores(t *testing.T) {
	was := 1.1
	for used, want := range map[float64]int{was - 1.0: 1, 0.1001: 2, 0.0000001: 1, 0.2: 2} {
		k := &book{}
		for range 3 {
			k.remember(&api.Done{Project: "p", Same: "s", Command: "c", Result: "ok", MemPeakMB: 500, CPUSeconds: used, DurationMS: 100})
		}
		if v := predict(k.pastRuns(), keysFor("s", "", "", "p"), 1024); v == nil || v.CPU != want {
			t.Errorf("%v s in 100 ms: %+v, want %d", used, v, want)
		}
	}
}
