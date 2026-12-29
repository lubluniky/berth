package agent

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/lubluniky/berth/internal/api"
)

// reserveHistory uses only what Reserve knows. Never spend the advice's
// looser agent match or mistake the prefix of a long command for the whole.
func reserveHistory(past []pastRun, project, command string, request int) int {
	if project == "" || project == "-" || command == "" || command == api.LongLived ||
		strings.HasSuffix(project, "…") || strings.HasSuffix(command, "…") {
		return request
	}
	keys := keysFor("", patternKey(project, command), "", project)
	type sample struct {
		n, peak int
		killed  bool
	}
	var pattern, repo sample
	for i := len(past) - 1; i >= 0; i-- {
		p := &past[i]
		if p.keys[3] != keys[3] {
			continue
		}
		add := func(s *sample) {
			s.killed = s.killed || p.killedMB > 0
			// A failed run can raise the peak, but only successes
			// qualify the key and advance the window.
			if s.n < adviceRuns {
				s.peak = max(s.peak, p.peakMB)
				if p.good {
					s.n++
				}
			}
		}
		add(&repo)
		if p.keys[1] == keys[1] {
			add(&pattern)
		}
	}
	// A rare pattern's last run may predate the project's window.
	repo.peak = max(repo.peak, pattern.peak)
	for _, s := range []sample{pattern, repo} {
		if s.n >= 5 {
			if s.killed || s.peak >= request {
				return request
			}
			return min(request, max(512, 2*s.peak))
		}
	}
	return request
}

// The zero value means a fixed booking. Even while the switch is off
// remember what the command would book if it came back on.
func (a *Agent) pastOf(client string, r *api.BoxRequest) int {
	if a.Cfg.Class == "guest" || r.Alone() || r.Files == api.FilesMemory {
		return 0
	}
	return reserveHistory(a.pastRunsOf(client), r.Project, r.Command, r.MemMB)
}

// pastFor is pastOf for a request that waits. The caller holds the lock.
func (a *Agent) pastFor(r *api.BoxRequest) int {
	client := ""
	if w := a.waiters[r.RequestID]; w != nil {
		client = w.Client
	}
	return a.pastOf(client, r)
}

func (a *Agent) pastEnabled() bool {
	if a.Cfg.Class == "guest" {
		return false
	}
	_, err := os.Lstat(filepath.Join(a.Dir, "memory-past-off"))
	return os.IsNotExist(err)
}

// The first real command owns the booking as soon as it queues. A
// replacement of a command in a kept box never waits for more memory.
func (b *boxState) forecastMB() int {
	switch {
	case b.cur != nil:
		return b.cur.pastMB
	case len(b.queue) > 0:
		return b.queue[0].pastMB
	case b.prep != nil || len(b.filling) > 0:
		if b.execs == 0 {
			return b.pastMB
		}
	case b.State == "idle" && b.quietCPU && !b.closing && (b.execs > 0 || b.Command == api.LongLived):
		return min(512, b.spec.MemMB)
	case b.execs == 0 && (b.State == "creating" || b.CPUUsed == 0):
		return b.pastMB
	}
	return b.spec.MemMB
}

// Keep the old accounting for fixed tasks and for loans. Usage excludes
// tmpfs, so its share must be added after taking the larger process figure.
func (b *boxState) chargeMB(enabled bool, ordinary, files int) int {
	if !enabled || b.pastMB == 0 || b.MemMaxMB > b.spec.limitMB() {
		return ordinary
	}
	used := b.usage.MemMB
	return min(ordinary, max(b.forecastMB(), used+(used+3)/4)+files)
}

// Limit savings for the whole host, including the candidate. Keep
// full ceilings separately: the unbooked three quarters of tmpfs and
// outstanding loans can grow without another trip through Reserve.
type memoryBudget struct {
	enabled                           bool
	limit, ordinary, booked, ceilings int
}

func (a *Agent) spaceLocked() (budget memoryBudget, files, disk int) {
	budget.enabled, budget.limit = a.pastEnabled(), a.Cfg.MemMB
	files, disk = a.Cfg.FilesMemMB(), a.Cfg.TaskDiskGB()
	for _, b := range a.boxes {
		disk -= b.spec.poolGB()
		if b.isStopped() {
			continue
		}
		m, f := b.bookedMB()
		files -= f
		budget.ordinary += m
		budget.booked += b.chargeMB(budget.enabled, m, f)
		budget.ceilings += b.limitMB()
	}
	return
}

func (m memoryBudget) free() int {
	return m.limit - max(m.booked, m.ordinary-m.limit*40/100)
}

func (m memoryBudget) headroom() int {
	return m.limit*5/2 - m.ceilings
}

// Keep both admission paths through the physical floor and the late
// pool. Only a task that needs the savings must fit the ceiling cap.
type memoryRoom struct {
	memoryBudget
	mem, full, files, disk int
}

func (m memoryBudget) room(mem, files, disk int) memoryRoom {
	mem = max(0, min(mem, m.free()))
	return memoryRoom{m, mem, max(0, min(mem, m.limit-m.ordinary)), files, disk}
}

// A waiter can hold a place only if its own booking would fit. The
// caller may have less than the full budget left for late arrivals.
func (a *Agent) waiterFitsLocked(r *api.BoxRequest, room memoryRoom) bool {
	if a.steps.Stop.Active {
		return false
	}
	size, mem, files := room.size(*r, a.pastFor(r))
	return a.Cfg.alone(r) && a.fitsMemoryLocked(&size, mem, files, room.disk) || fits(&size, false, mem, files, room.disk)
}

// Size a copy only. check, BoxSpec, waiters and eviction priority keep
// the original request. If tmpfs alone breaks the ceiling, try the disk.
func (m memoryRoom) size(r api.BoxRequest, prediction int) (api.BoxRequest, int, int) {
	if !m.enabled {
		return r, m.mem, m.files
	}
	remaining := m.headroom()
	if r.MemMB > remaining {
		return r, m.full, m.files
	}
	if r.MemMB+filesMB(r.DiskGB) > remaining {
		// Preserve tmpfs when it fits with the full process order.
		// Otherwise only a discounted disk placement is possible.
		if r.MemMB+bookedMB(r.DiskGB) <= m.full {
			return r, m.full, m.files
		}
		m.files = 0
	}
	// really and the late-core pool must cover the whole increase,
	// including any part that ran out of the shared savings budget.
	// Files add the same to both sums; fits handles them once.
	free := m.free()
	if prediction > 0 {
		m.ordinary += r.MemMB
		m.booked += prediction
		r.MemMB = free - m.free()
	}
	return r, m.mem, m.files
}
