package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/lubluniky/berth/internal/api"
)

// A client may start a command again only if it hears that the command has not ended. So what
// has begun is never forgotten: a mark is on the disk before it begins, and its end is there
// before anybody hears of it. A mark without an end is what an agent leaves that was killed
// itself, and the next one finds out what it can.

const (
	nobodyKnows = "it has ended, but nobody knows how: look at what it has done before you start it again"
	outputGone  = "what it printed and its files are not kept any more"
)

// begunMark is what is known of a command that begins.
type begunMark struct {
	Boot   string   `json:"boot"` // of the server
	Cgroup string   `json:"cgroup"`
	Prep   bool     `json:"prep,omitempty"`
	Done   api.Done `json:"done"` // as far as it is known
}

func (a *Agent) markPath(id string) string { return filepath.Join(a.Dir, "begun", id) }

// bootID changes with every start of the server.
func (a *Agent) bootID() string {
	b, _ := os.ReadFile(filepath.Join(a.fs.proc, "sys/kernel/random/boot_id"))
	return string(bytes.TrimSpace(b))
}

func (a *Agent) mark(e *execState) error {
	b := e.box
	m := begunMark{a.bootID(), a.RT.Cgroup(b.ID), e.req.Prep, api.Done{ID: e.id, Machine: a.Cfg.Name, Agent: b.Agent, Client: b.Client, Project: b.Project,
		Command: cut(api.ShownCommand(e.req.Command), 2000), CPU: b.CPU, MemMB: b.spec.limitMB(), Files: b.Files, StartedMS: a.Now().UnixMilli(), Wanted: e.req.Wanted, Same: e.same, Pattern: e.pattern, Advice: e.advice}}
	j, _ := json.Marshal(m)
	err := os.MkdirAll(filepath.Dir(a.markPath(e.id)), 0o700)
	return errors.Join(err, os.WriteFile(a.markPath(e.id), j, 0o600))
}

// unmark takes the mark off again. It stays if the end is not on the disk.
func (a *Agent) unmark(e *execState, err error) {
	if err == nil && !e.req.Prep {
		err = syncFile(a.historyPath())
	}
	if err == nil {
		err = os.Remove(a.markPath(e.id))
	}
	if err != nil {
		log.Printf("%s: its end is not on the disk: %v", e.id, err)
	}
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// recall settles what the agent before has left open, except for what goes on. Its boxes are
// still there.
func (a *Agent) recall(was *handover) {
	ents, _ := os.ReadDir(filepath.Dir(a.markPath("x")))
	boot, boxes := a.bootID(), map[string][]begunMark{}
	for _, f := range ents {
		var m begunMark
		b, err := os.ReadFile(a.markPath(f.Name()))
		if err == nil {
			err = json.Unmarshal(b, &m)
		}
		if err != nil || m.Done.ID != f.Name() { // cut off by a power cut: it had hardly begun
			os.Remove(a.markPath(f.Name()))
			continue
		}
		if was.has(m.Done.ID) {
			continue
		}
		box, _, _ := strings.Cut(m.Done.ID, ".")
		boxes[box] = append(boxes[box], m)
	}
	for _, l := range boxes {
		// With a step of ours beside it, it is not to be told which of the two still runs.
		runs := l[0].Boot == boot && a.running(l[0].Cgroup) >= len(l)
		if runs {
			_ = os.WriteFile(filepath.Join(l[0].Cgroup, "cgroup.kill"), []byte("1"), 0) // or it could still end by itself
		}
		for _, m := range l {
			d, err := m.Done, error(nil)
			if !m.Prep && !slices.ContainsFunc(a.history, func(o api.Done) bool { return o.ID == d.ID }) {
				d.FinishedMS = a.Now().UnixMilli()
				d.DurationMS = max(1, d.FinishedMS-d.StartedMS)
				d.ExitCode = 125
				switch {
				case m.Boot != boot:
					d.Result, d.Reason = "lost", "the server was restarted"
				case runs:
					d.Result, d.Reason = "lost", "the agent on the server was killed"
				default:
					d.Result, d.Reason = "failed", nobodyKnows
				}
				log.Printf("%s: left by the previous run: %s", d.ID, d.Reason)
				if err = a.addHistoryLocked(d); err == nil {
					err = syncFile(a.historyPath())
				}
			}
			if err == nil {
				os.Remove(a.markPath(d.ID))
			}
		}
	}
}

// running counts the commands that go on in a box: what podman itself has started there, but
// neither its init nor another helper. What a command has left behind belongs to that init.
// -1 means that there is no box.
func (a *Agent) running(cg string) int {
	if cg == "" {
		return -1
	}
	for try := 1; ; try++ {
		pids, all := a.fs.pids(cg)
		if all <= 1 {
			return all - 1
		}
		n, missed := 0, false
		for _, pid := range pids {
			p := a.fs.stat(pid, strings.TrimPrefix(cg, a.fs.cgroup))
			missed = missed || p == nil
			if p == nil || !slices.Contains(pids, p.ppid) && !a.fs.helps(pid) {
				n++
			}
		}
		if !missed || try == 5 { // it has ended meanwhile, or it cannot be read and may be the command
			return n
		}
	}
}

// helps says that a process is one of our helpers in the box, and not about to be a command.
func (fs procFS) helps(pid int) bool {
	r := fs.open(pid)
	if r == nil {
		return false
	}
	defer r.Close()
	args := bytes.Split(readSome(r.Open("cmdline"))(commandBytes), []byte{0})
	return len(args) > 1 && string(args[0]) == boxHelper && string(args[1]) != "box-exec"
}

const boxHelper = "/.berth/init"

// unheard says that a command has ended by itself although podman has not told us yet, which
// takes it up to a quarter of a second. One that we have ended is none of these.
func (a *Agent) unheard(e *execState) bool {
	return e.begun && e.stop == "" && !e.req.Prep && e.box.prep == nil && a.guarded(e.box.ID) == "" && a.running(a.RT.Cgroup(e.box.ID)) == 0
}

// cutLocked ends a command for a reason of ours, unless it has ended by itself already.
func (a *Agent) cutLocked(e *execState, result, reason string) {
	e.over = e.over || a.unheard(e)
	e.stopLocked(result, reason)
}

// remembered finds how a command ended whose output is gone. Nothing is said of a box in
// which none has run, although it has a line of its own. The book has far more than the
// history, and is read without the lock. That it cannot be read does not mean that there was none.
func (a *Agent) remembered(id string) (found *api.Done, err error) {
	return a.findDone(id, func(d api.Done) bool {
		return d.ID == id && (d.Same != "" || !d.Began() || strings.HasPrefix(d.Reason, api.MemoryStop))
	})
}

func (a *Agent) findDone(id string, ran func(api.Done) bool) (found *api.Done, err error) {
	a.mu.Lock()
	if i := slices.IndexFunc(a.history, ran); i >= 0 {
		d := a.history[i]
		found = &d
	}
	a.mu.Unlock()
	if found != nil {
		return found, nil
	}
	if _, err := os.ReadDir(a.book.dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, f := range slices.Backward(a.book.files()) {
		e := eachLine(filepath.Join(a.book.dir, f.name), f.size, func(l []byte) error {
			var r api.Record
			if bytes.Contains(l, []byte(`"`+id)) && json.Unmarshal(l, &r) == nil && r.Done != nil && ran(*r.Done) {
				found = r.Done
			}
			return nil
		})
		if found != nil {
			return found, nil
		}
		if e != nil && !errors.Is(e, os.ErrNotExist) { // an old file may go meanwhile
			err = e
		}
	}
	return nil, err
}

// sendEnd answers for a command of which only the end is known.
func sendEnd(w http.ResponseWriter, d *api.Done) error {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(api.ExecHeader, d.ID)
	if d.Began() && !slices.Contains([]string{"lost", "evicted", "client-lost"}, d.Result) {
		if d.Reason != "" {
			d.Reason += "; "
		}
		d.Reason += outputGone
		_, _ = api.WriteFrame(w, api.FrameNote, []byte(d.ID+" has ended before: "+outputGone+"\n"))
	}
	hideRecordFields(d)
	j, _ := json.Marshal(d)
	_, _ = api.WriteFrame(w, api.FrameExit, j)
	return nil
}
