package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// procRT is a runtime whose boxes have a cgroup: with the command in it as long as that runs.
type procRT struct {
	*lateRT
	dir string
}

func (r *procRT) Cgroup(id string) string { return filepath.Join(r.dir, id) }

func (r *procRT) procs(id, pids string) {
	_ = os.MkdirAll(r.Cgroup(id), 0o700)
	_ = os.WriteFile(filepath.Join(r.Cgroup(id), "cgroup.procs"), []byte(pids), 0o600)
}

func (r *procRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if e.Args[0] != "box-exec" {
		return r.lateRT.Exec(ctx, id, e)
	}
	r.procs(id, "1\n2\n")
	code, err := r.packRT.Exec(ctx, id, e)
	r.procs(id, "1\n")
	if err != nil || code == 137 && r.code != 137 {
		return code, err
	}
	r.ended.Store(true)
	time.Sleep(r.lag)
	return code, nil
}

// killed goes on with another agent, on the disk as this one leaves it when it is killed. The
// whole server may have been started again.
func (h *home) killed(server bool) (old *Agent) {
	h.beat.Lock()
	defer h.beat.Unlock()
	old = h.Agent
	dir, kept := h.yard.TempDir(), h.yard.TempDir()
	for to, from := range map[string]string{dir: old.Dir, kept: h.dir} {
		if err := os.CopyFS(to, os.DirFS(from)); err != nil {
			h.yard.Fatal(err)
		}
	}
	for _, f := range marks(dir) {
		if b, _ := os.ReadFile(f); server {
			_ = os.WriteFile(f, []byte(strings.Replace(string(b), `"boot":"`, `"boot":"another `, 1)), 0o600)
		}
	}
	h.yard.Agent, h.dir = &Agent{Dir: dir}, kept
	h.open(4)
	h.RT = h.packRT
	h.keep()
	return old
}

// Whether a client that comes back may start its command again is for the agent to say, and it
// may say so only of a command that has not ended. This is what it says in every state, for a
// command of every kind, after everything that can end a box or the agent.
func TestWhoMayRunAgain(t *testing.T) {
	const allowed, forbidden = "it may run again", "it must not run again"
	const stops, closed, killed, power = "the agent stops", "its box is closed", "the agent is killed", "the server loses its power"
	const memory = "the server needs its memory"
	hows := []string{stops, closed, memory, killed, power}
	type states map[string]string
	always := func(s string) states { return states{stops: s, closed: s, memory: s, killed: s, power: s} }
	for _, c := range []struct {
		name        string
		lag, reckon time.Duration
		wait        time.Duration
		want        states
	}{
		{"it waits for cores", 0, 0, time.Second, always(allowed)},
		{"it is given cores", 0, 0, time.Second, always(allowed)},
		{"it runs", 0, 0, 5 * time.Second, always(allowed)},
		// Nobody can know that it had ended when the power went.
		{"it has ended and podman has not said so", time.Second, 0, 10500 * time.Millisecond, states{stops: forbidden, closed: forbidden, memory: forbidden, killed: forbidden, power: allowed}},
		{"it is reckoned up", 0, time.Second, 10500 * time.Millisecond, states{stops: forbidden, closed: forbidden, memory: forbidden, killed: forbidden, power: allowed}},
		{"it has ended", 0, 0, 15 * time.Second, always(forbidden)},
		{"its box is long gone", 0, 0, 30 * time.Minute, always(forbidden)},
	} {
		for _, kind := range []string{"run", "exit 133", "exit 139", "exit 255", "exit 126", "exit 137", "run --keep", "fetched by another"} {
			for _, how := range hows {
				t.Run(strings.Join([]string{c.name, kind, how}, ", "), func(t *testing.T) {
					atHome(t, func(h *home) {
						rt := &procRT{&lateRT{packRT: h.packRT, lag: c.lag, reckon: c.reckon}, h.yard.TempDir()}
						_, _ = fmt.Sscanf(kind, "exit %d", &h.rt.code)
						h.beat.Lock()
						h.RT = rt
						h.beat.Unlock()
						switch c.name {
						case "it waits for cores":
							h.task("one 50m")
							h.task("two 50m")
						case "it is given cores":
							h.rt.take = 3 * time.Second
						}
						r := late("x 10s", 2)
						if kind == "run --keep" {
							r.Keep, r.HoldS = true, 7200
						}
						id := h.box(r)
						rt.procs(id, "1\n")
						if code, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"command": "x 10s", "queue": true, "wait_s": 3600, "survive": true, "timeout_s": 7200}); code != 200 {
							h.yard.Fatal(m)
						}
						time.Sleep(c.wait)
						if kind == "fetched by another" {
							if code, m, _ := h.ask("other", "POST", "/v1/fetch/"+id, nil); code != 200 {
								h.yard.Fatal(m)
							}
							if c.name == "it has ended" {
								h.ask("other", "DELETE", "/v1/box/"+id+"?done=1", nil)
							}
							h.ask("other", "DELETE", "/v1/kept/"+id, nil)
						}
						want := c.want[how]
						if how == memory && kind == "exit 137" && c.lag > 0 {
							want = allowed // nobody can tell whose SIGKILL it was
						}
						if how == killed || how == power {
							defer h.killed(how == power).Shutdown("the test is over")
						} else {
							switch how {
							case closed:
								h.Close(id, "evicted", "no memory")
							case memory:
								h.rt.fakeRT.mu.Lock()
								h.rt.held = map[string]int{id: 900}
								h.rt.fakeRT.mu.Unlock()
								h.host.has(100, 1000)
								h.Guard()
								h.host.has(50000, 1000)
								time.Sleep(10 * time.Second)
							}
							h.Shutdown("update")
							h.again()
						}
						_, d := h.log(id)
						got := forbidden
						if d == nil || slices.Contains([]string{"lost", "evicted", "client-lost"}, d.Result) {
							got = allowed
						}
						if got != want {
							h.yard.Errorf("%s: %+v", got, d)
						} else if code := h.rt.code; got == forbidden && d.ExitCode != code && (d.ExitCode != 125 || d.Reason == "" || how != killed || c.lag+c.reckon == 0) {
							h.yard.Errorf("exit %d instead of %d: %s", d.ExitCode, code, d.Reason)
						}
						if l := marks(h.Dir); len(l) > 0 {
							h.yard.Errorf("marks are left: %v", l)
						}
					})
				})
			}
		}
	}
}

func marks(dir string) []string {
	l, _ := filepath.Glob(filepath.Join(dir, "begun", "*"))
	return l
}

// A client may sleep while hundreds of others come and go.
func TestAnEndIsRememberedForDays(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("x 10s")
		time.Sleep(time.Minute)
		h.ask("mac", "DELETE", "/v1/box/"+id+"?done=1", nil)
		h.Agent.mu.Lock()
		for i := range historyKept + 50 {
			h.addHistoryLocked(api.Done{ID: fmt.Sprintf("t-%06d", i), Result: "ok", Same: "x", FinishedMS: h.Now().UnixMilli()})
		}
		h.Agent.mu.Unlock()
		h.Shutdown("update")
		h.again()
		if _, d := h.log(id); d == nil || d.Result != "ok" || !strings.Contains(d.Reason, "not kept") {
			h.yard.Errorf("%+v", d)
		}
		if _, d := h.log("t-zzzzzz"); d != nil {
			h.yard.Errorf("it knows of one that has never been: %+v", d)
		}
	})
}

// The end of a command that could not be written down is not forgotten with the agent.
func TestAnEndThatCannotBeWritten(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("x 10s")
		time.Sleep(5 * time.Second)
		_ = os.Remove(h.historyPath())
		if err := os.Mkdir(h.historyPath(), 0o700); err != nil { // it cannot be opened for writing
			h.yard.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		if r := h.result(id); r != "ok" {
			h.yard.Error(r)
		}
		if l := marks(h.Dir); len(l) != 1 {
			h.yard.Errorf("marks: %v", l)
		}
	})
}

// A record that cannot be read is no word that the command has never been.
func TestAnEndThatCannotBeRead(t *testing.T) {
	atHome(t, func(h *home) {
		if err := os.MkdirAll(filepath.Join(h.book.dir, "2026-01-01-001.jsonl"), 0o700); err != nil {
			h.yard.Fatal(err)
		}
		if code, _, _ := h.ask("mac", "GET", "/v1/log/t-zzzzzz?exact=1", nil); code != 500 {
			h.yard.Errorf("the log says %d", code)
		}
		if code, _, _ := h.ask("mac", "POST", "/v1/fetch/t-zzzzzz", nil); code == 404 {
			h.yard.Errorf("the fetch says %d", code)
		}
	})
}
