package agent

import (
	"cmp"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Each threshold has its own recovery clock. A server may stay below
// 25% while recovering from 15% for a full minute.
type memoryBand struct {
	Low, Active bool
	Since       time.Time
}

func (b *memoryBand) sample(low bool, now time.Time) {
	if low {
		b.Active = b.Active || b.Low
		b.Since = time.Time{}
	} else if b.Active {
		if b.Since.IsZero() {
			b.Since = now
		}
		if now.Sub(b.Since) >= calmFor {
			*b = memoryBand{}
		}
	}
	b.Low = low
}

type memorySteps struct {
	Recall, Disk, Stop, Evict memoryBand
	ReturnID                  string
}

func (s memorySteps) level() int {
	switch {
	case s.Evict.Active:
		return 5
	case s.Stop.Active:
		return 15
	case s.Disk.Active:
		return 20
	case s.Recall.Active:
		return 25
	}
	return 0
}

func (a *Agent) sampleStepsLocked(now time.Time, free, floor, total int, enabled bool) {
	s := &a.steps
	old := s.level()
	if !enabled {
		*s = memorySteps{}
	} else if floor > 0 {
		s.Recall.sample(free*4 < total, now)
		s.Disk.sample(free*5 < total, now)
		// Keep the existing safety margins, including the minimum on small hosts.
		s.Stop.sample(free < 3*floor, now)
		// At the last step another heartbeat can cost the remaining
		// memory. Tick checks again just before choosing a victim.
		s.Evict.sample(free < floor, now)
		s.Evict.Active = s.Evict.Active || s.Evict.Low
	}
	if level := s.level(); level != old {
		log.Printf("memory step %d -> %d (%d MB free)", old, level, free)
		for _, b := range a.boxes {
			wakeMemory(b)
		}
	}
}

func wakeMemory(b *boxState) {
	select {
	case b.memoryWake <- struct{}{}:
	default:
	}
}

// Recall one unused loan per heartbeat, largest first. The watcher is
// the only writer of memory.max and measures again before lowering it.
func (a *Agent) recallLocked(live []*boxState) {
	if !a.steps.Recall.Active {
		return
	}
	a.steps.ReturnID = ""
	var largest int
	var held map[string]int
	for _, b := range live {
		loan := b.limitMB() - b.spec.limitMB()
		if loan <= largest || b.memoryWake == nil {
			continue
		}
		if held == nil {
			held = a.RT.Weigh()
		}
		if used, ok := held[b.ID]; ok && canReturn(b, used) {
			largest, a.steps.ReturnID = loan, b.ID
		}
	}
	if b := a.boxes[a.steps.ReturnID]; b != nil {
		wakeMemory(b)
	}
}

func canReturn(b *boxState, held int) bool {
	return held*10 <= b.spec.limitMB()*9
}

func (a *Agent) memorySample() (free, floor, total int, enabled bool) {
	if a.Cfg.Class == "guest" {
		return
	}
	_, err := os.Lstat(filepath.Join(a.Dir, "memory-steps-off"))
	enabled = os.IsNotExist(err)
	if h, ok := a.Host.(interface{ memoryTotals() (int, int, int) }); ok {
		free, floor, total = h.memoryTotals()
	} else {
		free, floor = a.Host.Memory()
		total = 20 * floor
	}
	return
}

// Protect a box still within its full allowance (including tmpfs)
// before comparing urgency. Within a class, compare the excess over
// the original booking, never the size of the grant.
func memoryVictim(live []*boxState, held map[string]int, shortfall int) *boxState {
	// When nobody borrowed, avoid spending a heartbeat and the ensuing
	// cooldown on a box too small to help. If no single box suffices,
	// recover as much as possible in the first stop.
	largest := 0
	for _, b := range live {
		largest = max(largest, held[b.ID])
	}
	need := min(shortfall, largest)
	class := func(b *boxState) int {
		n := 0
		if held[b.ID] <= b.spec.limitMB() {
			n += 2
			if held[b.ID] < need {
				n += 2
			}
		}
		if b.urgent || b.cur != nil && b.cur.urgent() {
			n++
		}
		return n
	}
	return slices.MinFunc(live, func(x, y *boxState) int {
		return cmp.Or(cmp.Compare(class(x), class(y)), cmp.Compare(y.overMB(held[y.ID]), x.overMB(held[x.ID])), cmp.Compare(held[y.ID], held[x.ID]), y.created.Compare(x.created))
	})
}

func memoryCharge(b *boxState, held int, free *int) string {
	files := ""
	if b.spec.InMemory {
		files = " including files"
	}
	charge := fmt.Sprintf("peak charge %d MB%s", held, files)
	if free != nil {
		charge = fmt.Sprintf("held %d MB%s, %d MB free on the server", held, files, *free)
	}
	return fmt.Sprintf("Requested %d MB, %s", b.spec.MemMB, charge)
}

func memoryReason(b *boxState, held int, free *int) string {
	// Round up to GiB, leaving room for the next allocation. Files in
	// memory may be part of the charge but are not part of --mem.
	more := max(b.spec.MemMB, held)
	return fmt.Sprintf("%s. %s. Next time try --mem %d", api.MemoryStop, memoryCharge(b, held, free), (more*5+4095)/4096)
}

// A kept box can be removed between commands. Its next command needs
// the reason even when there was no command to receive an exit frame.
func memoryReceipt(id string) func(api.Done) bool {
	return func(d api.Done) bool {
		return (d.ID == id || strings.HasPrefix(d.ID, id+".")) && strings.HasPrefix(d.Reason, api.MemoryStop)
	}
}

func (a *Agent) missingBox(id, fallback string) *api.Fail {
	if d, _ := a.findDone(id, memoryReceipt(id)); d != nil {
		return api.Failf("not-found", "%s: %s", id, d.Reason)
	}
	return api.Failf("not-found", fallback, id)
}

func (a *Agent) missingBoxLocked(b *boxState, id string) *api.Fail {
	if b != nil && strings.HasPrefix(b.reason, api.MemoryStop) {
		return api.Failf("not-found", "%s: %s", id, b.reason)
	}
	if i := slices.IndexFunc(a.history, memoryReceipt(id)); i >= 0 {
		return api.Failf("not-found", "%s: %s", id, a.history[i].Reason)
	}
	return api.Failf("not-found", "%s is gone", id)
}
