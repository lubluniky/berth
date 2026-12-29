package agent

import (
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestMemoryLastGrant(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(16000, 512)
	ceiling := a.Cfg.MemMB / 2
	b, cg := memoryBox(t, a, "near", ceiling-10)
	pressureMB(t, cg, ceiling-20, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, ceiling, 0)
}

func TestMemoryAfterKill(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(16000, 512)
	b, cg := memoryBox(t, a, "oom", 1024)
	b.cur = &execState{}
	pressureMB(t, cg, 1000, 0, 0)
	if err := os.WriteFile(cg+"/container/memory.events", []byte("oom_kill 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	// The next sample sees no new kill, but this command has already lost a process.
	adjustMemory(a, b, cg)
	limits(t, cg, 1024, 0)
	b.cur = &execState{}
	b.cur.base.OOMKills = 1
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
}

func TestMemoryCancelSleepingWatcher(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(16000, 512)
	b, cg := memoryBox(t, a, "sleeping", 1024)
	rt.cgroup = cg
	a.mu.Lock()
	a.watchMemoryLocked(b)
	started := a.notifications != nil
	a.mu.Unlock()
	if !started {
		t.Fatal("no watch")
	}
	close(b.cancel)
	// With no event or command, the normal sample is a full second away.
	for end := time.Now().Add(400 * time.Millisecond); time.Now().Before(end); {
		a.mu.Lock()
		stopped := a.notifications == nil
		a.mu.Unlock()
		if stopped {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("cancellation did not wake the watcher")
}

// Feed the kernel's overflow record through a pipe so the test neither
// fills the host queue nor depends on the system's max_queued_events.
func TestMemoryOverflow(t *testing.T) {
	a, _, _ := setup(t, newRT())
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	m := &memoryEvents{file: r, boxes: map[int]chan struct{}{1: make(chan struct{}, 1), 2: make(chan struct{}, 1)}}
	a.notifications = m
	go a.readEvents(m)
	var event [syscall.SizeofInotifyEvent]byte
	binary.NativeEndian.PutUint32(event[:], ^uint32(0))
	binary.NativeEndian.PutUint32(event[4:], syscall.IN_Q_OVERFLOW)
	if _, err := w.Write(event[:]); err != nil {
		t.Fatal(err)
	}
	for id, ch := range m.boxes {
		select {
		case _, ok := <-ch:
			if !ok {
				t.Fatal("reader stopped")
			}
		case <-time.After(time.Second):
			t.Fatalf("watch %d missed overflow", id)
		}
	}
}

func TestMemoryVanished(t *testing.T) {
	a, _, _ := setup(t, newRT())
	path := t.TempDir() + "/memory.events"
	putMem(t, path, 0)
	a.mu.Lock()
	ch, stop, err := a.listenLocked(path)
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("watch outlived file")
		}
	case <-time.After(time.Second):
		t.Fatal("no notice of removal")
	}
}

func TestMemoryReaderGone(t *testing.T) {
	a, _, _ := setup(t, newRT())
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan struct{}, 1)
	m := &memoryEvents{file: r, boxes: map[int]chan struct{}{1: ch}}
	a.notifications = m
	w.Close()
	a.readEvents(m)
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("reader still live")
		}
	default:
		t.Fatal("watch outlived reader")
	}
}

type memoryCountHost struct {
	*fakeHost
	samples atomic.Int32
}

func (h *memoryCountHost) Memory() (int, int) { h.samples.Add(1); return h.fakeHost.Memory() }

func TestMemoryCacheAlone(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(16000, 512)
	count := &memoryCountHost{fakeHost: h}
	a.Host = count
	b, cg := memoryBox(t, a, "cache", 256)
	pressureMB(t, cg, 8, 0, 248)
	if err := os.WriteFile(cg+"/container/memory.events", []byte("high 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	adjustMemory(a, b, cg)
	limits(t, cg, 256, 0)
	if n := count.samples.Load(); n != 0 {
		t.Errorf("%d host samples for cache alone", n)
	}
}

func TestMemoryCacheNotifications(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(16000, 512)
	count := &memoryCountHost{fakeHost: h}
	a.Host = count
	b, cg := memoryBox(t, a, "cache", 256)
	defer close(b.cancel)
	rt.cgroup = cg
	pressureMB(t, cg, 80, 0, 176)
	path := cg + "/container/memory.events"
	put := func(i int) {
		if err := os.WriteFile(path, []byte(fmt.Sprintf("high 1\nmax %d\n", i)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	put(1)
	a.mu.Lock()
	a.watchMemoryLocked(b)
	a.mu.Unlock()
	limits(t, cg, 256, 0)
	start := time.Now()
	for i := 2; i <= 80; i++ {
		put(i)
		time.Sleep(time.Millisecond)
	}
	// The kernel keeps reporting max on cache misses after high comes off.
	if n := count.samples.Load(); n > int32(3+time.Since(start)/(30*time.Millisecond)) {
		t.Errorf("%d full samples in %s", n, time.Since(start))
	}
	pressureMB(t, cg, 250, 0, 6)
	put(81)
	for end := time.Now().Add(400 * time.Millisecond); time.Now().Before(end); {
		if readInt(cg+"/container/memory.max") == 320<<20 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("missed growth after cache")
}

func TestMemoryScopeLog(t *testing.T) {
	rt := newRT()
	a, h, _ := setup(t, rt)
	h.has(16000, 512)
	b, cg := memoryBox(t, a, "retry", 1024)
	rt.cgroup = cg
	putMem(t, cg+"/memory.max", 1024)
	pressureMB(t, cg, 1000, 0, 0)
	bin := t.TempDir()
	// Fail twice, then let the third attempt succeed.
	script := fmt.Sprintf("#!/bin/sh\nmkdir '%s/one' 2>/dev/null && exit 1\nmkdir '%s/two' 2>/dev/null && exit 1\necho %d > '%s/memory.max'\n", bin, bin, a.Cfg.MemMB/2<<20, cg)
	if err := os.WriteFile(bin+"/systemctl", []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	var lines strings.Builder
	before := log.Writer()
	log.SetOutput(&lines)
	defer log.SetOutput(before)
	defer close(b.cancel)
	a.mu.Lock()
	a.watchMemoryLocked(b)
	a.mu.Unlock()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
		a.mu.Lock()
		done := b.MemGrows > 0
		a.mu.Unlock()
		if done {
			log.SetOutput(before)
			if n := strings.Count(lines.String(), cg); n != 1 {
				t.Fatalf("got %d warnings, want one: %s", n, lines.String())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no grant after retries")
}
