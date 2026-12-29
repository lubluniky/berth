package agent

import (
	"bytes"
	"cmp"
	"context"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// The processes of a task, for berth ps. Nothing is read unless somebody asks, and only
// processes in the task's own cgroup are ever shown. What they say about themselves is
// written by foreign code: every read has a limit.

const (
	procsRead    = 1000             // processes looked at in one go; a task may have 8192
	procsShare   = time.Second      // who asks again this soon gets the same answer
	procsOld     = 30 * time.Second // a reading this old says nothing about the load now
	procsWait    = 3 * time.Second
	cgroupsRead  = 200 // nested ones
	pidsBytes    = 1 << 20
	commandBytes = 4 << 10
)

// procFS is where the kernel shows processes and cgroups.
type procFS struct{ proc, cgroup string }

// procWatch is the memory between two questions about one task.
type procWatch struct {
	turn chan struct{} // one reading at a time
	at   time.Time
	last *api.Procs
	up   float64 // when it was, in seconds since the start of the machine
	used map[int]procUse
}

type procUse struct{ start, ticks int64 }

func newProcWatch() *procWatch { return &procWatch{turn: make(chan struct{}, 1)} }

type procInfo struct {
	ready           bool // running or waiting for a CPU
	pid, ppid, core int
	procUse
	rss  int64 // bytes
	comm string
	load float64 // cores
}

// Procs lists the processes of a box. id may also name the command that runs there.
func (a *Agent) Procs(ctx context.Context, id string) (*api.Procs, *api.Fail) {
	gone := api.Failf("not-found", "%s is not here: it finished, expired or never existed", id)
	name, _, _ := strings.Cut(id, ".")
	find := func() *boxState {
		a.mu.Lock()
		defer a.mu.Unlock()
		b := a.boxes[name]
		if b == nil || b.closing || name != id && b.last != id {
			return nil
		}
		return b
	}
	b := find()
	if b == nil {
		return nil, gone
	}
	w := b.procs
	ctx, cancel := context.WithTimeout(ctx, procsWait)
	defer cancel()
	select {
	case w.turn <- struct{}{}:
		defer func() { <-w.turn }()
	case <-ctx.Done():
		return nil, api.Failf("busy", "%s does not say what runs in it", id)
	}
	if w.last != nil && time.Since(w.at) < procsShare {
		p := *w.last
		p.ID = id
		return &p, nil
	}
	cg := a.RT.Cgroup(name)
	if cg == "" {
		if find() == nil {
			return nil, gone
		}
		return &api.Procs{ID: id, TimeMS: a.Now().UnixMilli(), Procs: []api.Proc{}}, nil // being created
	}
	if w.used == nil || time.Since(w.at) > procsOld {
		// Load is what happens between two readings.
		w.read(a.fs, cg)
		select {
		case <-time.After(500 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	p := w.read(a.fs, cg)
	if find() == nil {
		return nil, gone
	}
	p.ID, p.TimeMS = id, a.Now().UnixMilli()
	w.last = p
	c := *p
	return &c, nil
}

// read looks at the processes once and compares with the time before.
func (w *procWatch) read(fs procFS, cg string) *api.Procs {
	pids, all := fs.pids(cg)
	rel := strings.TrimPrefix(cg, fs.cgroup)
	up := fs.uptime()
	list := make([]*procInfo, 0, len(pids))
	used := make(map[int]procUse, len(pids))
	for _, pid := range pids {
		p := fs.stat(pid, rel)
		if p == nil {
			all-- // it ended meanwhile
			continue
		}
		used[pid] = p.procUse
		if dt := up - w.up; w.used != nil && dt > 0 {
			was, ok := w.used[pid]
			switch {
			case ok && was.start == p.start:
				p.load = float64(p.ticks-was.ticks) / 100 / dt
			case float64(p.start)/100 >= w.up-0.02: // younger than the reading before
				p.load = float64(p.ticks) / 100 / dt
			}
			p.load = max(p.load, 0)
		}
		list = append(list, p)
	}
	w.at, w.up, w.used = time.Now(), up, used

	out := &api.Procs{Procs: []api.Proc{}}
	list, left := pick(list, api.MaxProcs)
	out.More = left + max(0, all-len(used))
	for _, p := range list {
		command, ok := fs.command(p, rel)
		if !ok {
			continue
		}
		out.Procs = append(out.Procs, api.Proc{PID: p.pid, PPID: p.ppid, Core: p.core, CPUPct: int(math.Round(p.load * 100)),
			RSSMB: int((p.rss + 1<<19) >> 20), Seconds: max(0, int64(up-float64(p.start)/100)), Command: command})
	}
	out.Procs = asTree(out.Procs)
	return out
}

// pick keeps the busiest processes, each with its parents, and says how many it left out.
func pick(list []*procInfo, most int) ([]*procInfo, int) {
	if len(list) <= most {
		return list, 0
	}
	by := make(map[int]*procInfo, len(list))
	for _, p := range list {
		by[p.pid] = p
	}
	order := slices.Clone(list)
	slices.SortStableFunc(order, func(a, b *procInfo) int {
		return cmp.Or(cmp.Compare(b.load, a.load), cmp.Compare(b.rss, a.rss))
	})
	in := map[int]bool{}
	for _, p := range order {
		var line []int
		for q := p; q != nil && !in[q.pid] && len(line) <= most && !slices.Contains(line, q.pid); q = by[q.ppid] {
			line = append(line, q.pid)
		}
		if len(in)+len(line) <= most {
			for _, pid := range line {
				in[pid] = true
			}
		}
		if len(in) == most {
			break
		}
	}
	return slices.DeleteFunc(slices.Clone(list), func(p *procInfo) bool { return !in[p.pid] }), len(list) - len(in)
}

// asTree puts children right behind their parent.
func asTree(l []api.Proc) []api.Proc {
	known := map[int]bool{}
	for _, p := range l {
		known[p.PID] = true
	}
	kids := map[int][]api.Proc{}
	for _, p := range l {
		if !known[p.PPID] || p.PPID == p.PID {
			p.PPID = 0
		}
		kids[p.PPID] = append(kids[p.PPID], p)
	}
	out := make([]api.Proc, 0, len(l))
	var add func(pid int)
	add = func(pid int) {
		k := kids[pid]
		delete(kids, pid)
		slices.SortStableFunc(k, func(a, b api.Proc) int {
			return cmp.Or(cmp.Compare(b.Seconds, a.Seconds), cmp.Compare(a.PID, b.PID))
		})
		for _, p := range k {
			out = append(out, p)
			add(p.PID)
		}
	}
	add(0)
	return out
}

// pids reads the numbers of the processes in a cgroup and those inside it, procsRead at
// most, and how many there are.
func (fs procFS) pids(cg string) (pids []int, all int) {
	dirs := []string{cg}
	for i := 0; i < len(dirs); i++ {
		b := readSome(os.Open(filepath.Join(dirs[i], "cgroup.procs")))(pidsBytes)
		for l := range bytes.Lines(b) {
			if n, err := strconv.Atoi(string(bytes.TrimSpace(l))); err == nil && n > 0 {
				if all++; len(pids) < procsRead {
					pids = append(pids, n)
				}
			}
		}
		ents, _ := os.ReadDir(dirs[i])
		for _, e := range ents {
			if e.IsDir() && len(dirs) < cgroupsRead {
				dirs = append(dirs, filepath.Join(dirs[i], e.Name()))
			}
		}
	}
	slices.Sort(pids)
	n := len(pids)
	pids = slices.Compact(pids) // one that moved from one to another meanwhile
	return pids, all - (n - len(pids))
}

func (fs procFS) uptime() float64 {
	b := readSome(os.Open(filepath.Join(fs.proc, "uptime")))(100)
	s, _, _ := strings.Cut(string(b), " ")
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

// open holds on to one process. What is read through it is about this process or fails,
// also when its number goes to another one meanwhile.
func (fs procFS) open(pid int) *os.Root {
	r, err := os.OpenRoot(filepath.Join(fs.proc, strconv.Itoa(pid)))
	if err != nil {
		return nil
	}
	return r
}

// inside says whether the process is in the cgroup or below it: its number may have gone to
// a process of somebody else since the list was read. Asked first, so that nothing else of
// a foreign process is ever read. The answer stays true: r is this one process, and tasks
// cannot leave their cgroup.
func inside(r *os.Root, cg string) bool { return within(cgroupOf(r), cg) }

func cgroupOf(r *os.Root) string {
	for l := range strings.Lines(string(readSome(r.Open("cgroup"))(8 << 10))) {
		if p, ok := strings.CutPrefix(strings.TrimSuffix(l, "\n"), "0::"); ok {
			return p
		}
	}
	return ""
}

func within(p, cg string) bool {
	return cg != "" && cg != "/" && (p == cg || strings.HasPrefix(p, cg+"/"))
}

func (fs procFS) stat(pid int, cg string) *procInfo {
	r := fs.open(pid)
	if r == nil {
		return nil
	}
	defer r.Close()
	if !inside(r, cg) {
		return nil
	}
	p := parseProc(readSome(r.Open("stat"))(4 << 10))
	if p == nil || p.pid != pid {
		return nil
	}
	return p
}

// command reads the arguments of a process that stat has seen before.
func (fs procFS) command(p *procInfo, cg string) (string, bool) {
	r := fs.open(p.pid)
	if r == nil {
		return "", false
	}
	defer r.Close()
	if !inside(r, cg) {
		return "", false
	}
	if now := parseProc(readSome(r.Open("stat"))(4 << 10)); now == nil || now.start != p.start {
		return "", false
	}
	c := api.CleanText(string(readSome(r.Open("cmdline"))(commandBytes)), api.MaxCommand)
	if c == "" { // it has ended, or wiped its arguments
		c = "[" + api.CleanText(p.comm, 64) + "]"
	}
	return c, true
}

// parseProc reads /proc/PID/stat. The name in it is in brackets, and may have brackets,
// spaces and line ends of its own.
func parseProc(b []byte) *procInfo {
	open, end := bytes.IndexByte(b, '('), bytes.LastIndexByte(b, ')')
	if open < 1 || end < open {
		return nil
	}
	f := strings.Fields(string(b[end+1:]))
	if len(f) < 37 {
		return nil
	}
	num := func(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }
	return &procInfo{ready: f[0] == "R", pid: int(num(strings.TrimSpace(string(b[:open])))), comm: string(b[open+1 : end]), ppid: int(num(f[1])), core: int(num(f[36])),
		procUse: procUse{start: num(f[19]), ticks: num(f[11]) + num(f[12])}, rss: num(f[21]) * int64(os.Getpagesize())}
}

// readSome takes what opening a file returned and reads so many bytes of it at most.
func readSome(f *os.File, err error) func(int64) []byte {
	return func(n int64) []byte {
		if err != nil {
			return nil
		}
		defer f.Close()
		b, _ := io.ReadAll(io.LimitReader(f, n))
		return b
	}
}
