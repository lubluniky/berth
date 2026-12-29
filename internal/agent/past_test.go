package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A blocked command can grow between any two heartbeats.
type pastRT struct {
	*fakeRT
	used atomic.Int64
}

func (rt *pastRT) Usage(string) Usage {
	return Usage{CPUSeconds: 1, MemMB: int(rt.used.Load())}
}
func growthTest(t *testing.T) (*Agent, *clock, *pastRT) {
	rt := &pastRT{fakeRT: newRT()}
	rt.block = make(chan struct{})
	a, _, c := setup(t, rt.fakeRT)
	a.RT = rt
	return a, c, rt
}

func previous(a *Agent, command string, peak, n int) {
	for range n {
		a.book.remember(&api.Done{Project: "repo", Command: command, Result: "ok", MemPeakMB: peak, CPUSeconds: 1, DurationMS: 1000})
	}
}
func pastRequest(id string, mem int) api.BoxRequest {
	r := req(id, 1, mem)
	r.Files, r.Project, r.Command = api.FilesDisk, "repo", "build 24"
	return r
}
func takePast(t *testing.T, a *Agent, r api.BoxRequest) string {
	t.Helper()
	b, f := a.Reserve("desk", r)
	if f != nil {
		t.Fatalf("%s: %v", r.RequestID, f)
	}
	ready(t, a, b.ID)
	return b.ID
}
func checkBooked(t *testing.T, a *Agent, want int) {
	t.Helper()
	if got := a.Status().Machine.MemReserved; got != want {
		t.Fatalf("booked %d MB, want %d", got, want)
	}
}

func TestPastReservation(t *testing.T) {
	t.Run("cold to warm", func(t *testing.T) {
		a, _, _ := setup(t, newRT())
		for n := 0; n < 6; n++ {
			r := pastRequest(fmt.Sprint(n), 4096)
			id := takePast(t, a, r)
			want := 4096
			if n == 5 {
				want = 512
			}
			checkBooked(t, a, want)
			a.Close(id, "ok", "")
			previous(a, "build 1", 100, 1)
		}
	})
	t.Run("last twenty and killed", func(t *testing.T) {
		a, _, _ := setup(t, newRT())
		previous(a, "build 1", 3500, 1)
		previous(a, "build 2", 560, 1)
		previous(a, "build 3", 280, 19)
		previous(a, "other", 3000, 6)
		id := takePast(t, a, pastRequest("warm", 4096))
		checkBooked(t, a, 1120)
		a.Close(id, "ok", "")
		a.book.remember(&api.Done{Project: "repo", Command: "build 9", Result: "oom", MemMB: 4096})
		previous(a, "build 2", 200, 21)
		takePast(t, a, pastRequest("after-kill", 4096))
		checkBooked(t, a, 4096)
		r := pastRequest("project", 4096)
		r.Command = "brand new"
		takePast(t, a, r)
		checkBooked(t, a, 8192)
	})
	t.Run("first heavy command grows past the project estimate", func(t *testing.T) {
		a, c, rt := growthTest(t)
		previous(a, "tiny", 300, 5)
		id := takePast(t, a, pastRequest("heavy", 6144))
		checkBooked(t, a, 600)
		if _, f := a.Start(id, api.ExecRequest{Command: "build 24"}); f != nil {
			t.Fatal(f)
		}
		defer a.Close(id, "stopped", "test")
		a.mu.Lock()
		b := a.boxes[id]
		rt.used.Store(3301)
		if b.spec.limitMB() != 6144 || b.limitMB() != 6144 || b.overMB(3301) != 0 {
			t.Error("prediction changed ceiling or priority")
		}
		a.mu.Unlock()
		c.add(time.Second)
		a.Tick()
		checkBooked(t, a, 4127)
	})
	t.Run("status record files and switch", func(t *testing.T) {
		a, w, c, _ := working(t)
		previous(a, "build 1", 300, 5)
		r := pastRequest("auto", 4096)
		r.Files, r.DiskGB = api.FilesAuto, 2
		id := takePast(t, a, r)
		checkBooked(t, a, 600+576)
		a.mu.Lock()
		a.boxes[id].usage = Usage{DiskMB: 1600, LayerMB: 100}
		a.mu.Unlock()
		checkBooked(t, a, 2100)
		_, data := w.ask("GET", "/v1/status", nil)
		var s struct{ Boxes []map[string]any }
		if err := json.Unmarshal(data, &s); err != nil || len(s.Boxes) != 1 {
			t.Fatal(err)
		}
		if b := s.Boxes[0]; b["mem_mb"] != 4096. || b["mem_booked_mb"] != 2100. {
			t.Fatalf("status: %v", b)
		}
		a.minute()
		loads := kinds(w.record(c.now().UnixMilli()-1), "load")
		if len(loads) != 1 {
			t.Fatal(loads)
		}
		if b := loads[0]["boxes"].([]any)[0].(map[string]any); b["mem_mb"] != 6400. || b["mem_booked_mb"] != 2100. || b["mem_request_mb"] != 4096. {
			t.Fatalf("load: %v", b)
		}
		path := filepath.Join(a.Dir, "memory-past-off")
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
		checkBooked(t, a, 5596)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		checkBooked(t, a, 2100)
	})
	t.Run("exceptions", func(t *testing.T) {
		for _, kind := range []string{"memory", "guest", "own", "hold", "empty", "missing", "truncated", "long"} {
			a, _, _ := setup(t, newRT())
			previous(a, "build 1", 190, 5)
			r := pastRequest("x", 3072)
			want := 3072
			switch kind {
			case "memory":
				r.Files = api.FilesMemory
				want += 288 * r.DiskGB
			case "guest":
				a.Cfg.Class = "guest"
				a.Host.(*fakeHost).has(20000, 1000)
				if a.pastFor(&r) != 0 {
					t.Fatal("guest received a forecast")
				}
			case "own":
				r.OwnCores = true
			case "hold":
				r.HoldCores = true
			case "empty":
				r.Project = ""
			case "missing":
				r.Project = "-"
			case "truncated":
				r.Command = "build …"
			case "long":
				r.Command = strings.Repeat("x", 2100)
			}
			takePast(t, a, r)
			if got := a.Status().Machine.MemReserved; got != want {
				t.Errorf("%s booked %d, want %d", kind, got, want)
			}
		}
		normal, _, _ := setup(t, newRT())
		previous(normal, "build 1", 190, 5)
		takePast(t, normal, pastRequest("normal", 3072))
		checkBooked(t, normal, 512)
	})
	t.Run("two reservations compete for one discount", func(t *testing.T) {
		a, _, _ := setup(t, newRT())
		previous(a, "build 1", 210, 5)
		takePast(t, a, pastRequest("first", 12000))
		checkBooked(t, a, 12000-16384*40/100)
		var wg sync.WaitGroup
		for i := range 2 {
			wg.Go(func() { a.Reserve("desk", pastRequest(fmt.Sprint(i), 6000)) })
		}
		wg.Wait()
		s := a.Status()
		if len(s.Boxes) != 2 || len(s.Queue) != 1 || s.Machine.MemReserved != 18000-16384*40/100 {
			t.Fatalf("boxes %d queue %d booked %d", len(s.Boxes), len(s.Queue), s.Machine.MemReserved)
		}
		for _, b := range s.Boxes {
			ready(t, a, b.ID)
		}
	})
	t.Run("physical floor also covers the shared booking", func(t *testing.T) {
		a, h, _ := setup(t, newRT())
		previous(a, "build 1", 200, 5)
		h.has(2048, 512) // 512 above the floor; raw forecast fits, shared booking is 5447.
		if _, f := a.Reserve("desk", pastRequest("big", 12000)); f == nil || f.Code != "full" {
			t.Fatalf("shared booking spent below floor: %v", f)
		}
		h.has(5447+3*512, 512)
		takePast(t, a, pastRequest("big", 12000))
		checkBooked(t, a, 5447)
	})
	t.Run("ceiling and real free", func(t *testing.T) {
		a, h, _ := setup(t, newRT())
		previous(a, "build 1", 225, 5)
		for i := range 5 {
			r := pastRequest(fmt.Sprint(i), 2500)
			r.Files, r.DiskGB = api.FilesAuto, 6
			id := takePast(t, a, r)
			if files := a.boxes[id].Files; (i < 4) != (files == api.FilesMemory) {
				t.Fatalf("box %d: %s", i, files)
			}
		}
		if left := a.Status().Machine.Free.MemMB; left != 812 {
			t.Fatalf("advertised %d MB with only 812 MB of headroom", left)
		}
		if _, f := a.Reserve("desk", pastRequest("six", 1024)); f == nil || f.Code != "full" {
			t.Fatalf("over 2.5x: %v", f)
		}
		h.has(2020, 512)
		if _, f := a.Reserve("desk", pastRequest("low", 600)); f == nil || f.Code != "full" {
			t.Fatalf("real memory: %v", f)
		}
	})
	t.Run("keep wakes on a full server", func(t *testing.T) {
		rt := newRT()
		rt.block = make(chan struct{})
		a, _, c := setup(t, rt)
		r := pastRequest("keep", 8000)
		r.Keep, r.Command = true, api.LongLived
		id := takePast(t, a, r)
		a.Tick()
		c.add(2 * time.Second)
		a.Tick()
		checkBooked(t, a, 8000-16384*40/100)
		takePast(t, a, pastRequest("other", 14000))
		if _, f := a.Start(id, api.ExecRequest{Command: "unknown"}); f != nil {
			t.Fatal(f)
		}
		defer a.Close(id, "stopped", "test")
		s := a.Status()
		if s.Machine.Free.MemMB != 0 || len(s.Queue) != 0 {
			t.Fatalf("not running or still free: %+v", s.Machine.Free)
		}
		if _, f := a.Reserve("desk", pastRequest("extra", 256)); f == nil || f.Code != "full" || !strings.Contains(f.Msg, " 0 MB") {
			t.Fatal("overbooked after wake")
		}
	})
	t.Run("idle with background or upload", func(t *testing.T) {
		a, _, c, rt := working(t)
		r := pastRequest("up", 4096)
		r.Keep, r.Command = true, api.LongLived
		id := takePast(t, a, r)
		tick := func() { c.add(2 * time.Second); a.Tick() }
		tick()
		tick()
		checkBooked(t, a, 875)
		rt.use.CPUSeconds++
		tick()
		checkBooked(t, a, 4096)
		tick()
		checkBooked(t, a, 875)
		b := a.boxes[id]
		b.filling <- struct{}{}
		checkBooked(t, a, 4096)
		<-b.filling
		checkBooked(t, a, 875)
	})
	t.Run("ten rise together", func(t *testing.T) {
		a, c, rt := growthTest(t)
		a.Cfg.CPU = 16
		a.cores = []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
		previous(a, "build 1", 225, 5)
		for i := range 10 {
			r := pastRequest(fmt.Sprint(i), 2200)
			id := takePast(t, a, r)
			if _, f := a.Start(id, api.ExecRequest{Command: r.Command}); f != nil {
				t.Fatal(f)
			}
			defer a.Close(id, "stopped", "test")
		}
		checkBooked(t, a, 22000-16384*40/100)
		rt.used.Store(2100)
		c.add(2 * time.Second)
		a.Tick()
		checkBooked(t, a, 16384)
		if _, f := a.Reserve("desk", pastRequest("extra", 256)); f == nil || f.Code != "full" {
			t.Fatal("still admits")
		}
		for _, b := range a.Status().Boxes {
			if b.State != "running" || b.MemMB != 2200 || b.MemMaxMB != 0 {
				t.Fatal("ceiling changed")
			}
		}
	})
	t.Run("a queued command wakes keep before it gets cores", func(t *testing.T) {
		a, _, c := setup(t, newRT())
		r := pastRequest("keep", 4096)
		r.LateCores, r.Keep, r.Command = true, true, api.LongLived
		id := takePast(t, a, r)
		a.Tick()
		c.add(2 * time.Second)
		a.Tick()
		checkBooked(t, a, 512)
		holder := pastRequest("holder", 1000)
		holder.CPU = 8
		takePast(t, a, holder)
		if _, f := a.Start(id, api.ExecRequest{Command: "new", Queue: true, WaitS: 30}); f != nil {
			t.Fatal(f)
		}
		defer a.Close(id, "stopped", "test")
		checkBooked(t, a, 5096)
		if len(a.Status().Queue) != 1 {
			t.Fatal("the test must have a queued command")
		}
	})
	t.Run("handover and rollback", func(t *testing.T) {
		a, _, _ := setup(t, newRT())
		previous(a, "build 1", 300, 5)
		takePast(t, a, pastRequest("r", 4096))
		checkBooked(t, a, 600)
		a.mu.Lock()
		a.RT = carried{newRT()}
		state, err := a.stateLocked(nil)
		a.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		j, err := json.Marshal(state)
		if err != nil || bytes.Contains(j, []byte("mem_booked_mb")) || bytes.Contains(j, []byte("past_mb")) {
			t.Fatalf("changed format: %v %s", err, j)
		}
		h, err := readHandover(j)
		if err != nil {
			t.Fatal(err)
		}
		n, _, _ := setup(t, newRT())
		n.RT = carried{newRT()}
		previous(n, "build 1", 410, 5)
		if err = n.adopt(h); err != nil {
			t.Fatal(err)
		}
		checkBooked(t, n, 820)
		if err = os.WriteFile(filepath.Join(n.Dir, "memory-past-off"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		checkBooked(t, n, 4096)
	})
}

// A soft --on client polls for cores before joining the inside queue.
// Its claim on the last place must agree with its own next Reserve.
func TestPastLastPlace(t *testing.T) {
	for _, how := range []string{"discount", "ceiling", "disk step", "own files"} {
		t.Run(how, func(t *testing.T) {
			a, _, c := setup(t, newRT())
			previous(a, "build 1", 200, 5)
			old := pastRequest("old", 10000)
			old.CoresNow, old.Prefer, old.LateCores, old.CPU = true, true, true, 8
			young := late("young", 8)
			if how == "discount" {
				// The 8192 MB late pool can take a 3447 MB booking, even
				// though it could not take the original 10000 MB request.
				takePast(t, a, req("busy", 8, 1024))
			} else {
				// Leave room for 3312 MB of ceilings and 1 GB of disk.
				a.Cfg.DiskGB = 26
				for i := range 4 {
					r := pastRequest(fmt.Sprint(i), 2500)
					r.CPU, r.Files, r.DiskGB = 2, api.FilesAuto, 6
					takePast(t, a, r)
				}
				// Only the older request fits in tmpfs. The younger one
				// can only go on disk. Neither can use the other's limits.
				old.MemMB, old.DiskGB, old.Files = 512, 2, api.FilesAuto
				young.MemMB = 2500
				if how == "ceiling" {
					old.MemMB, old.DiskGB = 3400, 1
				}
				if how == "disk step" {
					young.MemMB = 512 // both fit in tmpfs, but only the younger fits on disk
					a.steps.Disk.Active = true
				}
			}
			if _, f := a.Reserve("desk", old); f == nil || f.Code != "full" {
				t.Fatalf("older task must wait for cores: %v", f)
			}
			c.add(time.Second)
			wantHold := how == "discount" || how == "own files"
			b, f := a.Reserve("desk", young)
			if b != nil {
				ready(t, a, b.ID)
			}
			if wantHold {
				if f == nil || f.Code != "full" {
					t.Fatalf("lost the older task's place: %v", f)
				}
				old.CoresNow, old.Prefer = false, false
				takePast(t, a, old)
			} else if f != nil {
				t.Fatalf("held a place for a task that could not enter: %v", f)
			}
		})
	}
}

func TestPastKnownPeaks(t *testing.T) {
	for _, n := range []int{1, 4} {
		a, _, _ := setup(t, newRT())
		previous(a, "build 1", 3000, n)
		previous(a, "other", 100, adviceRuns)
		takePast(t, a, pastRequest("rare", 6144))
		checkBooked(t, a, 6000)
	}
}

func TestPastFailedPeak(t *testing.T) {
	a, _, _ := setup(t, newRT())
	previous(a, "build 1", 200, 4)
	a.book.remember(&api.Done{Project: "repo", Command: "build 2", Result: "failed", MemPeakMB: 2000, CPUSeconds: 1, DurationMS: 1000})
	r := pastRequest("x", 6144)
	if got := a.pastFor(&r); got != 6144 {
		t.Fatalf("failure counted as a fifth success: %d", got)
	}
	previous(a, "build 1", 200, 1)
	if got := a.pastFor(&r); got != 4000 {
		t.Fatalf("lost the peak of a failed run: %d", got)
	}
	previous(a, "build 1", 200, adviceRuns-1)
	if got := a.pastFor(&r); got != 512 {
		t.Fatalf("failed run outside the window: %d", got)
	}
}

func TestPastFirstCommand(t *testing.T) {
	for _, known := range []bool{false, true} {
		a, c, rt := growthTest(t)
		r := pastRequest("run", 6000)
		r.Files = api.FilesAuto
		want := 6000
		if known {
			previous(a, r.Command, 800, 5)
			want = 1600
		}
		id := takePast(t, a, r)
		for range 3 {
			c.add(2 * time.Second)
			a.Tick()
		}
		checkBooked(t, a, want+1440)
		if _, f := a.Start(id, api.ExecRequest{Command: r.Command}); f != nil {
			t.Fatal(f)
		}
		defer a.Close(id, "stopped", "test")
		rt.used.Store(5800)
		c.add(time.Second)
		a.Tick()
		checkBooked(t, a, 7440) // 25% margin must not raise the ordinary booking
		takePast(t, a, pastRequest("next", 8900))
	}
}

// Large, almost empty workspaces can exceed the ceiling even with all
// process orders booked in full. Preserve both admission and file mode.
func TestPastFullOrdersFit(t *testing.T) {
	for _, mode := range []string{"disk", "memory", "own", "hold"} {
		t.Run(mode, func(t *testing.T) {
			a, h, _ := setup(t, newRT())
			for i := range 9 {
				r := pastRequest(fmt.Sprint(i), 300)
				r.Files, r.DiskGB = api.FilesAuto, 8
				if i >= 3 {
					r.DiskGB, r.LateCores = 3, true
				}
				takePast(t, a, r)
			}
			checkBooked(t, a, 12204)
			r := pastRequest("last", 3000)
			r.OwnCores, r.HoldCores = mode == "own", mode == "hold"
			if mode == "memory" {
				r.Files, r.DiskGB = api.FilesMemory, 1
			}
			if free := a.Status().Machine.Free; free.MemMB != 4180 || free.FilesMB < 288 {
				t.Errorf("hid ordinary room: %+v", free)
			}
			previous(a, r.Command, 200, 5)
			h.has(1536+1000, 512)
			if _, f := a.Reserve("desk", r); f == nil || f.Code != "full" {
				t.Fatal("only a discounted booking would fit above the ceiling")
			}
			h.has(14000, 512)
			id := takePast(t, a, r)
			if a.boxes[id].Files != r.Files {
				t.Fatal("changed the requested file mode")
			}
		})
	}
}

func TestPastNextCommand(t *testing.T) {
	rt := newRT()
	a, _, _ := setup(t, rt)
	previous(a, "ls", 100, 5)
	previous(a, "build 1", 1500, 5)
	r := pastRequest("keep", 4096)
	r.Keep, r.Command = true, "ls"
	id := takePast(t, a, r)
	defer a.Close(id, "stopped", "test")
	if _, f := a.Start(id, api.ExecRequest{Command: "ls"}); f != nil {
		t.Fatal(f)
	}
	idle(t, a, id)
	checkBooked(t, a, 4096) // no quiet sample yet
	rt.block = make(chan struct{})
	if _, f := a.Start(id, api.ExecRequest{Command: "build 24"}); f != nil {
		t.Fatal(f)
	}
	checkBooked(t, a, 3000)
}

func TestPastFixedAtHandover(t *testing.T) {
	a, _, _ := setup(t, newRT())
	r := pastRequest("tmpfs", 4096)
	r.Files, r.DiskGB = api.FilesMemory, 2
	takePast(t, a, r)
	r = pastRequest("own", 4096)
	r.OwnCores = true
	takePast(t, a, r)
	a.mu.Lock()
	a.RT = carried{newRT()}
	h, err := a.stateLocked(nil)
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	n, _, _ := setup(t, newRT())
	n.RT = carried{newRT()}
	previous(n, r.Command, 200, 5)
	if err = n.adopt(h); err != nil {
		t.Fatal(err)
	}
	checkBooked(t, n, 2*4096+576)
}

func TestPastQueue(t *testing.T) {
	a, _, _ := setup(t, newRT())
	previous(a, "build 1", 200, 5)
	r := pastRequest("late", 4096)
	r.LateCores = true
	takePast(t, a, r)
	if got := a.Status().Machine.Free.LateMemMB; got != 8192-512 {
		t.Fatalf("late pool has %d MB", got)
	}
	w := pastRequest("wait", 4096)
	a.physical = [][]int{{0}}
	a.waiters["wait"] = &waiter{ask: &w, first: a.Now(), last: a.Now(), Waiter: api.Waiter{CPU: w.CPU}}
	if len(a.claimsLocked(a.Now())) != 1 {
		t.Fatal("missing claim before the stop step")
	}
	a.steps.Stop.Active = true
	if len(a.claimsLocked(a.Now())) != 0 {
		t.Fatal("held cores while admission was stopped")
	}
}
