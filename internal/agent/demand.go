package agent

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Bound the work on a heartbeat even for a box with thousands of
// sleeping threads. Above the limit use the existing cgroup CPU sample.
const demandThreads = 256

type threadTime struct {
	start, run, wait int64
	ready            bool
}
type demandSample map[int]threadTime

// Linux exposes /proc/PID/task/TID directly as /proc/TID, including
// non-leaders. crun puts all threads in the container below the scope.
func (fs procFS) demand(cg string) demandSample {
	rel, ok := strings.CutPrefix(cg, fs.cgroup+"/")
	if !ok || rel == "" {
		return nil
	}
	f, err := os.Open(filepath.Join(cg, "container", "cgroup.threads"))
	if os.IsNotExist(err) {
		f, err = os.Open(filepath.Join(cg, "cgroup.threads"))
	}
	ids := bytes.Fields(readSome(f, err)(16 * (demandThreads + 1)))
	if len(ids) == 0 || len(ids) > demandThreads {
		return nil
	}
	m := make(demandSample, len(ids))
	for _, id := range ids {
		tid, err := strconv.Atoi(string(id))
		if err != nil || tid <= 0 {
			continue
		}
		if s, ok := fs.threadTime(tid, "/"+rel); ok {
			m[tid] = s
		}
	}
	return m
}

func (fs procFS) threadTime(tid int, cg string) (threadTime, bool) {
	r := fs.open(tid)
	if r == nil {
		return threadTime{}, false
	}
	defer r.Close()
	if !inside(r, cg) {
		return threadTime{}, false
	}
	p := parseProc(readSome(r.Open("stat"))(4 << 10))
	if p == nil || p.pid != tid {
		return threadTime{}, false
	}
	fields := bytes.Fields(readSome(r.Open("schedstat"))(128))
	if len(fields) < 2 {
		return threadTime{}, false
	}
	run, e1 := strconv.ParseInt(string(fields[0]), 10, 64)
	wait, e2 := strconv.ParseInt(string(fields[1]), 10, 64)
	return threadTime{p.start, run, wait, p.ready}, e1 == nil && e2 == nil && run >= 0 && wait >= 0
}

// Waiting for a CPU counts, sleeping does not. A thread cannot want
// more than one CPU. A short-lived worker may appear only once. Count
// it if runnable, but only after a baseline so a burst at startup cannot
// raise the weight. Threads missed entirely still count via CPUUsed.
func (a *Agent) observeWeightLocked(b *boxState, sample demandSample, dt time.Duration) {
	w := &b.cur.width
	var demand float64
	for tid, s := range sample {
		prev, ok := w.last[tid]
		if !ok || prev.start != s.start {
			if len(w.last) > 0 && s.ready {
				demand++
			}
		} else if s.run >= prev.run && s.wait >= prev.wait {
			demand += min(1, (float64(s.run-prev.run)+float64(s.wait-prev.wait))/float64(dt))
		}
	}
	w.last = sample
	used := max(b.CPUUsed, demand)
	// A wide neighbour spreads its weight over several CPUs. Protect it
	// even if the single busy thread has a small helper. Keep the usual
	// two-sample delay when a wide command becomes narrow.
	shared := demand > 0 && used <= 1.25 && a.sharesWideLocked(b)
	if shared {
		used = 1
	}
	w.observe(used, b.CPU)
	w.narrow = w.k == 1 && shared
}

func (a *Agent) sharesWideLocked(b *boxState) bool {
	for _, other := range a.boxes {
		if other == b || other.cur == nil || len(other.cores) < 6 || other.isStopped() {
			continue
		}
		for _, c := range b.cores {
			if slices.Contains(other.cores, c) {
				return true
			}
		}
	}
	return false
}
