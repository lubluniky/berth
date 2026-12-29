package agent

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// lastDone runs one command that ends with the code and gives its record as clients get it.
func lastDone(t *testing.T, a *Agent, rt *fakeRT, code int) map[string]any {
	t.Helper()
	rt.code = code
	b, f := a.Reserve("mac", req("r"+api.Version+string(rune('a'+len(a.history))), 1, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	if _, f := a.Start(b.ID, api.ExecRequest{Command: "x"}); f != nil {
		t.Fatal(f)
	}
	idle(t, a, b.ID)
	h := a.Status().History
	j, _ := json.Marshal(h[0])
	m := map[string]any{}
	_ = json.Unmarshal(j, &m)
	a.Close(b.ID, "stopped", "")
	return m
}

func TestCrashByExitCode(t *testing.T) {
	rt := newRT()
	a, _, _ := setup(t, rt)
	for code, want := range map[int]any{0: nil, 1: nil, 133: "SIGTRAP", 134: "SIGABRT", 139: "SIGSEGV", 137: nil, 143: nil, 130: nil, 124: nil} {
		d := lastDone(t, a, rt, code)
		if d["crash"] != want {
			t.Errorf("exit %d: crash is %v, want %v", code, d["crash"], want)
		}
		if r := map[bool]string{true: "ok", false: "failed"}[code == 0]; d["result"] != r {
			t.Errorf("exit %d: %v", code, d["result"])
		}
	}
}

// A push goes on while the tests run, and a test crashes: that is told of the tests.
func TestACrashBesideAStepOfOurs(t *testing.T) {
	a, rt, _, id := filled(t)
	p := newFakeProcs(t)
	w, logs := watchOf(p)
	rt.cgroup, a.crashes, rt.code = "/sys/fs/cgroup"+cgA, w, 1
	b := a.boxes[id]
	for i, q := range []api.ExecRequest{{Command: "step", Prep: true}, {Command: "test"}} {
		q.RequestID = string(rune('1' + i))
		if _, f := a.Start(id, q); f != nil {
			t.Fatal(f)
		}
	}
	until(t, a, "nobody watches", func() bool { w.mu.Lock(); defer w.mu.Unlock(); return len(w.runs) > 0 })
	time.Sleep(20 * time.Millisecond) // the step is under way too
	w.mu.Lock()
	n := len(w.runs)
	w.mu.Unlock()
	p.add(7, cgA, "MainThread", "/usr/bin/node")
	(*logs)[0].add(trap("MainThread", 7, "node"))
	close(rt.hold["step"])
	until(t, a, "the step never ended", func() bool { return b.prep == nil })
	close(rt.hold["test"])
	until(t, a, "the command never ended", func() bool { return b.cur == nil })
	if n != 1 || len(a.history) != 1 || a.history[0].Crash != "node: SIGTRAP" {
		t.Errorf("%d watched, %+v", n, a.history)
	}
}
