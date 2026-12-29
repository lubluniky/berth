package agent

import (
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// Start the watcher in a synctest bubble. Register a real watch but feed
// its channel ourselves: a blocking inotify read would stop the fake clock.
func quietCacheBox(t *testing.T, held int) (*Agent, *boxState, string, chan struct{}) {
	t.Helper()
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(16000, 512)
	b, cg := memoryBox(t, a, "quiet", 1024)
	putMem(t, cg+"/memory.max", a.Cfg.MemMB/2)
	rt.cgroup = cg
	pressureMB(t, cg, held, 0, 1024-held)
	if err := os.WriteFile(cg+"/container/memory.events", []byte("high 1\nmax 1\noom 0\noom_kill 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		t.Fatal(err)
	}
	a.notifications = &memoryEvents{file: os.NewFile(uintptr(fd), "memory.events"), fd: fd, boxes: make(map[int]chan struct{})}
	a.mu.Lock()
	b.cur = &execState{}
	a.watchMemoryLocked(b)
	watches := slices.Collect(maps.Values(a.notifications.boxes))
	quiet := b.pressure.Quiet
	a.mu.Unlock()
	t.Cleanup(func() {
		select {
		case <-b.cancel:
		default:
			close(b.cancel)
		}
		// Let even a watcher that missed cancellation finish its window
		// after a failed assertion, before synctest checks for leaks.
		synctest.Sleep(100 * time.Millisecond)
	})
	if !quiet || len(watches) != 1 {
		t.Fatal("expected one quiet watcher")
	}
	events := watches[0]
	// The initial sample opened the window. Make the next sample grant
	// memory, then wait for the watcher to take the event and block.
	synctest.Sleep(time.Millisecond)
	pressureMB(t, cg, 1015, 0, 5)
	events <- struct{}{}
	synctest.Wait()
	if len(events) != 0 {
		t.Fatal("watcher did not take the event")
	}
	limits(t, cg, 1024, 0)
	return a, b, cg, events
}

func TestMemoryCancelInWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, _, _ := quietCacheBox(t, 300)
		close(b.cancel)
		synctest.Wait()
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.notifications != nil {
			t.Fatal("watcher did not stop before the window expired")
		}
	})
}

func TestMemoryCommandInWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, b, cg, _ := quietCacheBox(t, 300)
		b.memoryWake <- struct{}{}
		synctest.Wait()
		limits(t, cg, 1280, 1241)
	})
}

// Repeated events must not extend the window. The closer the anonymous
// charge is to high (993 MiB), the sooner the watcher must sample again.
func TestMemoryWindowEnds(t *testing.T) {
	for held, window := range map[int]time.Duration{300: 100 * time.Millisecond, 900: 23 * time.Millisecond, 960: 8 * time.Millisecond} {
		t.Run(fmt.Sprint(held), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				end := time.Now().Add(window)
				_, _, cg, events := quietCacheBox(t, held)
				for time.Until(end) > time.Millisecond {
					synctest.Sleep(time.Millisecond)
					select {
					case events <- struct{}{}:
					default: // like readEvents, keep one wakeup pending
					}
				}
				synctest.Sleep(time.Until(end) - time.Nanosecond)
				limits(t, cg, 1024, 0)
				synctest.Sleep(time.Nanosecond)
				limits(t, cg, 1280, 1241)
			})
		})
	}
}

// What was lent comes back although the box is full of cache and holds little.
func TestMemoryLoanReturnsUnderCache(t *testing.T) {
	a, h, c := setup(t, newRT())
	h.has(16000, 512)
	b, cg := memoryBox(t, a, "loan", 1024)
	pressureMB(t, cg, 1010, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
	n := 1
	for range 40 {
		pressureMB(t, cg, 100, 0, int(readInt(cg+"/container/memory.max")>>20)-100)
		n++
		if err := os.WriteFile(cg+"/container/memory.events", fmt.Appendf(nil, "high %d\noom 0\noom_kill 0\n", n), 0o600); err != nil {
			t.Error(err)
		}
		adjustMemory(a, b, cg)
		c.add(time.Second)
	}
	limits(t, cg, 1024, 0)
	if m, _ := b.bookedMB(); m != 1024 {
		t.Errorf("booked %d", m)
	}
}

func TestMemoryCacheScopeThreshold(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(16000, 512)
	b, cg := memoryBox(t, a, "threshold", 1024)
	putMem(t, cg+"/memory.max", 1024)
	for _, held := range []int{255, 256} {
		pressureMB(t, cg, held, 0, 1024-held)
		if err := os.WriteFile(cg+"/container/memory.events", []byte("high 1\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if prepare := adjustMemory(a, b, cg); prepare != (held == 256) {
			t.Fatalf("held %d MB: prepare scope = %v", held, prepare)
		}
	}
}

func TestMemoryScopeWarningAfterRecovery(t *testing.T) {
	a, _, _ := setup(t, newRT())
	_, cg := memoryBox(t, a, "retry", 1024)
	bin := t.TempDir()
	if err := os.WriteFile(bin+"/systemctl", []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	var lines strings.Builder
	before := log.Writer()
	log.SetOutput(&lines)
	defer log.SetOutput(before)
	var next time.Time
	// Only the limit read back from the scope proves that systemctl worked.
	for i, limit := range []int{1024, 1024, a.Cfg.MemMB / 2, 1024} {
		putMem(t, cg+"/memory.max", limit)
		a.mu.Lock()
		delay := a.prepareScopeLocked(cg, &next)
		a.mu.Unlock()
		if (delay == 0) != (i == 2) {
			t.Fatalf("attempt %d: unexpected delay %s", i, delay)
		}
		if n := strings.Count(lines.String(), cg); n != []int{1, 1, 1, 2}[i] {
			t.Fatalf("attempt %d: %d warnings: %s", i, n, lines.String())
		}
	}
}
