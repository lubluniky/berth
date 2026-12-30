package agent

import (
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// maxWaited is how much of the time that a client says it has waited is believed. It puts
// the queue in order after a restart and must not put anybody in front for ever.
const maxWaited = time.Hour

// waitBegan is when the wait of a client began, by our clock.
func waitBegan(now time.Time, r *api.BoxRequest) time.Time {
	return now.Add(-time.Duration(min(max(r.WaitedMS, 0), maxWaited.Milliseconds())) * time.Millisecond)
}

// Takes says whether a server with so much free would take the request now, and whether its
// files would then be in memory. Clients decide by it whom to ask.
func Takes(f *api.Free, r *api.BoxRequest) (yes, inMemory bool) {
	cpu, mem, files := f.CPU, f.MemMB, f.FilesMB
	if r.LateCores && !r.CoresNow && r.CPU > cpu {
		cpu, mem, files = f.LateCPU, min(mem, f.LateMemMB), min(files, f.LateMemMB)
	}
	inMemory = (!f.DiskFirst || r.Files == api.FilesMemory) && fits(r, true, mem, files, f.DiskGB)
	yes = r.CPU <= cpu && (inMemory || fits(r, false, mem, 0, f.DiskGB)) && (f.KeptFor == "" || f.KeptFor == r.RequestID)
	return
}

// diskFirstLocked says whether files stay out of memory unless a task asks for it.
func (a *Agent) diskFirstLocked() bool { return a.Cfg.DiskFirst || a.steps.Disk.Active }

func (a *Agent) fitsMemoryLocked(r *api.BoxRequest, mem, files, disk int) bool {
	return (!a.diskFirstLocked() || r.Files == api.FilesMemory) && fits(r, true, mem, files, disk)
}

// unpromisedLocked is the free memory of the machine less what its tasks may still take.
func (a *Agent) unpromisedLocked(free int, held map[string]int) int {
	for _, b := range a.boxes {
		if !b.isStopped() {
			free -= max(0, b.spec.limitMB()-held[b.ID])
		}
	}
	return free
}

const unusedProbe = "the client withdrew a late booking before using it"

// giveBack ends a box whose client leaves without having heard of it, because our reply was
// lost. One that something was started in is known to its client.
func (a *Agent) giveBack(peer, request string, probe bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for id, b := range a.boxes {
		if b.reqID == request && b.peer == peer && len(b.execReq) == 0 && !b.closing {
			reason := "its client never heard of it and went elsewhere"
			if probe {
				reason = unusedProbe
			}
			a.closeSoon(id, "stopped", reason)
		}
	}
}
