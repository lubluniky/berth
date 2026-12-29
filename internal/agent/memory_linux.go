package agent

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// The watcher is the only writer for its box. Leave high off while
// systemd works, including the backoff after an error. Replacing the
// agent waits for the command, not the retry timer.
func (a *Agent) prepareScopeLocked(cg string, nextWarning *time.Time) time.Duration {
	ceiling := a.Cfg.MemMB / 2
	a.gate.join()
	a.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	err := exec.CommandContext(ctx, "systemctl", "set-property", "--runtime", filepath.Base(cg), fmt.Sprintf("MemoryMax=%dM", ceiling)).Run()
	cancel()
	ok := readInt(cg+"/memory.max") == int64(ceiling)<<20
	a.mu.Lock()
	a.gate.leave()
	if !ok {
		if now := a.Now(); !now.Before(*nextWarning) {
			log.Printf("%s: extra memory on scope not confirmed (systemctl: %v)", cg, err)
			*nextWarning = now.Add(time.Minute)
		}
		return 500 * time.Millisecond
	}
	*nextWarning = time.Time{}
	return 0
}

// watchMemoryLocked arms notifications before setting memory.high. The fd
// closes on exec. The next agent makes a new watch and samples immediately,
// so a high event during the handover need not be repeated.
func (a *Agent) watchMemoryLocked(b *boxState) {
	if b.closing || a.Cfg.Class == "guest" {
		return
	}
	cg := a.RT.Cgroup(b.ID)
	if cg == "" {
		return
	}
	dir := leafOf(cg)
	if b.MemMaxMB > 0 && readInt(dir+"/memory.max") != int64(b.MemMaxMB)<<20 {
		if err := a.reclaimLocked(writeMemory, dir, "memory.max", b.MemMaxMB); err != nil {
			log.Printf("%s: restoring memory.max: %v", b.ID, err)
			clearHigh(dir)
			return
		}
	}
	if b.spec.limitMB() >= a.Cfg.MemMB/2 {
		return
	}
	events, stop, err := a.listenLocked(dir + "/memory.events")
	if err != nil {
		log.Printf("%s: memory events: %v", b.ID, err)
		clearHigh(dir)
		return
	}
	b.memoryWake = make(chan struct{}, 1)
	var batchUntil time.Time
	sample := func() time.Duration {
		wait, batch := a.adjustMemoryLocked(b, cg, writeMemory)
		batchUntil = time.Time{}
		if batch > 0 {
			batchUntil = time.Now().Add(batch)
		}
		if wait > 0 && b.cur == nil && b.prep == nil {
			return time.Second
		}
		return wait
	}
	wait := sample()
	delta := int64(b.spec.limitMB()) << 17 // one eighth of the request
	go func() {
		defer stop()
		timer := time.NewTimer(wait)
		defer timer.Stop()
		check := time.Now().Add(time.Second)
		var last int64
		var nextWarning time.Time
		for {
			select {
			case <-b.cancel:
				return
			case <-b.memoryWake:
				last = 0
			case _, ok := <-events:
				if !ok {
					clearHigh(dir)
					return
				}
				// Coalesce repeated faults against the same hard limit.
				// Neither another event nor the timer can extend this deadline.
				if delay := time.Until(batchUntil); delay > 0 {
					timer.Reset(delay)
					select {
					case <-b.cancel:
						return
					case <-b.memoryWake:
						last = 0
					case <-timer.C:
					}
				}
			case <-timer.C:
				// Only read the charge between one-second samples. A warm
				// file cache does not require polling stat or host memory.
				if wait > 0 && time.Now().Before(check) {
					current := readInt(dir + "/memory.current")
					if current < last+delta {
						last = min(last, current)
						timer.Reset(wait)
						continue
					}
					last = current
				}
			}
			a.mu.Lock()
			select {
			case <-b.cancel:
				a.mu.Unlock()
				return
			default:
			}
			if wait == 0 {
				wait = a.prepareScopeLocked(cg, &nextWarning)
				if wait > 0 {
					a.mu.Unlock()
					select {
					case <-b.cancel:
						return
					case <-time.After(wait):
					}
					a.mu.Lock()
				}
			}
			if b.closing {
				a.mu.Unlock()
				return
			}
			wait = sample()
			a.mu.Unlock()
			check = time.Now().Add(time.Second)
			timer.Reset(wait)
		}
	}()
}

// clearHigh removes throttling when there is no room, or no listener.
func clearHigh(dir string) {
	if err := writeMemory(dir, "memory.high", 0); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("%s: memory.high: %v", dir, err)
	}
}

// roomForGrowthLocked limits the grant both by bookings and by memory
// actually available. Host.Memory accounts for the jobs slice as well.
func (a *Agent) roomForGrowthLocked(b *boxState, cg string) int {
	limit := b.limitMB()
	slice := int(readInt(filepath.Dir(cg)+"/memory.max") >> 20)
	ceiling := a.Cfg.MemMB / 2
	free, floor := a.Host.Memory()
	if free <= 0 || ceiling <= limit {
		return 0
	}
	budget, _, _ := a.spaceLocked()
	// The first grant replaces this box's forecast and partial tmpfs
	// booking with the whole limit. Keep the savings of its neighbours.
	booked, files := b.bookedMB()
	budget.ordinary += limit - booked
	budget.booked += limit - b.chargeMB(budget.enabled, booked, files)
	short := max(0, budget.limit-slice)
	left := budget.free() - short
	if budget.enabled {
		left = min(left, max(budget.limit-budget.ordinary-short, budget.headroom()))
	}
	room := min(ceiling-limit, a.really(left, free, floor))
	// At the first step keep a single lifeline at the original hard
	// limit. Never spend the last 20% or extend an existing loan.
	if a.steps.Recall.Active {
		if a.steps.Disk.Active || limit > b.spec.limitMB() {
			return 0
		}
		room = min(room, free-4*floor)
	}
	return max(0, room)
}

// At 1 GiB the last 31 MiB give about 10 ms at 3 GiB/s. A job holding
// 95% stays below high even with page tables and the box helper.
func memoryHigh(limit int) int { return limit * 97 / 100 }

type memoryWriter func(string, string, int) error

// Before Linux 6.16 even O_NONBLOCK can reclaim dirty pages in the
// caller. Keep the larger booking and hold off handover, not admission.
// There is just one writer per box.
func (a *Agent) reclaimLocked(write memoryWriter, dir, file string, mb int) error {
	a.gate.join()
	a.mu.Unlock()
	err := write(dir, file, mb)
	a.mu.Lock()
	a.gate.leave()
	return err
}

func (a *Agent) highLocked(write memoryWriter, dir string, limit, room int) {
	if room == 0 {
		clearHigh(dir)
		return
	}
	mb := memoryHigh(limit)
	if readInt(dir+"/memory.high") != int64(mb)<<20 {
		if err := a.reclaimLocked(write, dir, "memory.high", mb); err != nil {
			log.Printf("%s: memory.high: %v", dir, err)
		}
	}
}

// The kernel reports oom before it chooses a victim and increments
// oom_kill. Keep the original limit across both notifications. Some
// allocations fail without a kill, so allow a retry after one sample.
func (b *boxState) observeOOM(events map[string]int64, limit int, now time.Time) bool {
	p := &b.pressure
	if events["oom"] > p.OOMs {
		p.OOMs = events["oom"]
		p.OOMUntil = now.Add(time.Second)
		p.KillLimit = limit
	}
	if n := int(events["oom_kill"]); n > p.Kills {
		if !p.OOMUntil.After(now) {
			p.KillLimit = limit
		}
		p.Kills = n
		p.OOMUntil = time.Time{}
		return true
	}
	return p.OOMUntil.After(now)
}

// Return the time to the next sample, zero for immediate scope preparation,
// and the maximum time to group further events from this box.
func (a *Agent) adjustMemoryLocked(b *boxState, cg string, write memoryWriter) (time.Duration, time.Duration) {
	dir := leafOf(cg)
	if _, err := os.Lstat(filepath.Join(a.Dir, "memory-fixed")); !os.IsNotExist(err) {
		b.memoryLow = time.Time{}
		clearHigh(dir)
		return time.Second, 0
	}
	limit := b.limitMB()
	stat := keyed(dir + "/memory.stat")
	if _, ok := stat["file"]; !ok {
		clearHigh(dir)
		return time.Second, 0
	}
	// As in Weigh, discount disk-backed cache only. Even reclaimable
	// slab can be pinned by live tmpfs dentries under pressure.
	current := readInt(dir + "/memory.current")
	held := int(max(0, current-stat["file"]+stat["shmem"]) >> 20)
	events := keyed(dir + "/memory.events")
	p := &b.pressure
	// A fault on the old high can finish after raising both limits.
	// Do not disarm the next step on that late event.
	crossed := events["high"] > p.High
	p.High = events["high"]
	if current < int64(limit*9/10)<<20 {
		p.Quiet = false
	} else if crossed {
		p.Quiet = true
	}
	if b.observeOOM(events, limit, a.Now()) {
		clearHigh(dir)
		return time.Second, 0
	}
	for _, e := range b.running() {
		if e.base.OOMKills < p.Kills {
			clearHigh(dir)
			return time.Second, 0
		}
	}
	// After a cache crossing, memory.max can still report thousands of
	// faults per second. Allow one millisecond per 4 MiB of headroom
	// outside disk cache. As anonymous memory replaces cache, shorten the
	// window until the next fault gets immediate attention.
	poll := time.Duration(max(40, min(1000, limit/8))) * time.Millisecond
	var batch time.Duration
	if p.Quiet {
		batch = time.Duration(min(100, max(0, memoryHigh(limit)-held)/4)) * time.Millisecond
		// With high off, no loan to return and too little held even
		// to prepare the scope, nothing depends on the host's free
		// memory. Keep checking for the start of real growth.
		if held*4 < limit && limit == b.spec.limitMB() {
			clearHigh(dir)
			return poll, batch
		}
	}
	now := a.Now()
	room := a.roomForGrowthLocked(b, cg)
	if room > 0 && cg != dir {
		if scope := int(readInt(cg+"/memory.max") >> 20); scope > 0 && scope < min(a.Cfg.MemMB/2, limit+room) {
			if held*4 >= limit {
				clearHigh(dir)
				return 0, 0
			}
			if p.Quiet {
				clearHigh(dir)
			} else {
				a.highLocked(write, dir, limit, room)
			}
			return poll, batch
		}
	}
	next := limit
	if a.steps.Recall.Active && limit > b.spec.limitMB() {
		b.memoryLow = time.Time{}
		if a.steps.ReturnID == b.ID {
			a.steps.ReturnID = ""
			// Dirty and in-flight pages cannot be reclaimed like clean
			// cache. Dropping max below them can trigger a local OOM.
			pending := int((stat["file_dirty"] + stat["file_writeback"]) >> 20)
			if canReturn(b, held+pending) {
				next = b.spec.limitMB()
			}
		}
	} else if limit > b.spec.limitMB() && held*10 < limit*6 {
		if b.memoryLow.IsZero() {
			b.memoryLow = now
		}
		if now.Sub(b.memoryLow) >= 30*time.Second {
			next = max(b.spec.limitMB(), limit*4/5)
		}
	} else {
		b.memoryLow = time.Time{}
		// At an actual high fault a few MiB of file cache can put
		// the charge over high just before held reaches it. Allow
		// two percentage points of slack only on that notification.
		if held >= memoryHigh(limit) || crossed && held*100 >= limit*95 {
			next += min(room, limit/4)
		}
	}
	if next != limit {
		batch = 0
		var err error
		if next < limit {
			err = a.reclaimLocked(write, dir, "memory.max", next)
		} else {
			// Raising max does not reclaim. Book it before releasing mu.
			if b.observeOOM(keyed(dir+"/memory.events"), limit, a.Now()) {
				clearHigh(dir)
				return time.Second, 0
			}
			err = write(dir, "memory.max", next)
		}
		if err != nil {
			log.Printf("%s: memory.max: %v", b.ID, err)
			clearHigh(dir)
			return time.Second, 0
		}
		if next > limit {
			b.MemGrows++
			b.MemLargestMB = max(b.MemLargestMB, next)
			b.MemFilesMB = b.spec.limitMB() - b.spec.MemMB
			b.MemMaxMB = next
			room = a.roomForGrowthLocked(b, cg)
			// Also cover a concurrent kill between the last read and write.
			after := keyed(dir + "/memory.events")
			p.Quiet = b.observeOOM(after, limit, a.Now())
			p.High = after["high"]
			p.Unconfirmed = 0
			if _, ok := after["oom_kill"]; !ok {
				p.Unconfirmed = limit
			}
		}
		b.memoryLow = time.Time{}
	}
	// A high notification without a grant must not trap a box in
	// reclaim, even if the kernel's accounting and ours disagree.
	if p.Quiet {
		room = 0
	}
	a.highLocked(write, dir, next, room)
	if next < limit {
		// Hold the old booking until both writes have finished.
		b.MemMaxMB = next
	}
	return time.Second, batch
}

func writeMemory(dir, file string, mb int) error {
	path := dir + "/" + file
	v := "max"
	if mb != 0 {
		v = strconv.Itoa(mb << 20)
	}
	if mb == 0 && strings.TrimSpace(string(readKernel(path))) == v {
		return nil
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.WriteString(v); err != nil {
		return err
	}
	if got := strings.TrimSpace(string(readKernel(path))); got != v {
		return fmt.Errorf("read back %q instead of %q", got, v)
	}
	return nil
}
