package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func TestWeightNewThreads(t *testing.T) {
	dir := t.TempDir()
	fs := procFS{dir, dir}
	write := func(path, value string) { writeThreadFile(t, dir, path, value) }
	write("job/cgroup.threads", "1\n2\n")
	states := map[string]string{"1": "R", "2": "R", "3": "R", "4": "S", "5": "D", "6": "T", "7": "Z"}
	for id := range states {
		write(id+"/cgroup", "0::/job\n")
		write(id+"/schedstat", "1 1 1")
	}
	b := &boxState{hands: hands{urgent: true}}
	b.CPU = 4
	b.cur = &execState{box: b}
	b.cur.width.previous = 1
	a := new(Agent)
	tick := func(start string, want int) {
		t.Helper()
		for id, state := range states {
			write(id+"/stat", id+" (build) R) "+state+" "+strings.Repeat(start+" ", 40))
		}
		a.observeWeightLocked(b, fs.demand(filepath.Join(dir, "job")), time.Second)
		if got := b.cur.cpuWeight(time.Second, false); got != want {
			t.Errorf("start %s: got %d want %d", start, got, want)
		}
	}
	tick("1", 150) // No earlier sample. Do not extrapolate a startup burst.
	write("job/cgroup.threads", "1\n3\n4\n5\n6\n7\n")
	tick("2", 300) // Only the recycled ID and the new runnable thread count.
	tick("2", 300)
	tick("2", 150) // Matched threads use the counters even if runnable at the snapshot.
}

func TestWeightHelperThreshold(t *testing.T) {
	for _, tc := range []struct {
		name     string
		peerCPUs int
		state    string
		helper   time.Duration
		want     int
	}{
		{"at cutoff", 6, "running", 250 * time.Millisecond, 100},
		{"above cutoff", 6, "running", 300 * time.Millisecond, 300},
		{"five CPUs", 5, "running", 200 * time.Millisecond, 300},
		{"no neighbour", 0, "", 200 * time.Millisecond, 300},
		{"stopped", 6, "stopped", 200 * time.Millisecond, 300},
		{"idle", 6, "idle", 200 * time.Millisecond, 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cores := []int{0, 1, 2, 3, 4, 5}
			b := &boxState{hands: hands{urgent: true, cores: cores}}
			b.CPU = len(cores)
			b.cur = &execState{box: b}
			a := &Agent{boxes: map[string]*boxState{"urgent": b}}
			if tc.peerCPUs > 0 {
				peer := &boxState{hands: hands{cores: cores[:tc.peerCPUs]}}
				peer.CPU = tc.peerCPUs
				if tc.state != "idle" {
					peer.cur = &execState{box: peer}
				}
				if tc.state == "stopped" {
					peer.stopped = make(chan struct{})
					close(peer.stopped)
				}
				a.boxes["peer"] = peer
			}
			b.cur.width.previous = 1
			b.cur.width.last = demandSample{1: {}, 2: {}}
			a.observeWeightLocked(b, demandSample{1: {run: int64(time.Second)}, 2: {wait: int64(tc.helper)}}, time.Second)
			if got := b.cur.cpuWeight(time.Second, false); got != tc.want {
				t.Errorf("weight %d, want %d", got, tc.want)
			}
		})
	}
}

func TestWeightCounterReset(t *testing.T) {
	// A positive total delta can hide a reset of one counter. Ignore
	// that thread for this interval even if it is runnable now.
	for _, s := range []threadTime{
		{run: 0, wait: 1_000_000_000, ready: true},
		{run: 1_000_000_000, wait: 0, ready: true},
	} {
		b := &boxState{hands: hands{urgent: true}}
		b.CPU = 2
		b.cur = &execState{box: b}
		b.cur.width.previous = 1
		b.cur.width.last = demandSample{1: {}, 2: {run: 100_000_000, wait: 100_000_000}}
		a := new(Agent)
		a.observeWeightLocked(b, demandSample{1: {run: int64(time.Second)}, 2: s}, time.Second)
		if got := b.cur.cpuWeight(time.Second, false); got != 150 {
			t.Errorf("after counter reset %+v: weight %d, want 150", s, got)
		}
	}
}

type resumedWeight struct {
	carried
	finish chan struct{}
}

func (r resumedWeight) Resume(context.Context, *Child, ExecSpec) (int, error) {
	<-r.finish
	return 0, nil
}

func TestWeightResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := resumedWeight{carried{newRT()}, make(chan struct{})}
		a, _, c := setup(t, rt.fakeRT)
		a.RT = rt
		log, err := newExecLog(filepath.Join(a.LogDir, "run"), 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer log.remove()
		a.logs["run"] = log
		b, err := a.box(&heldBox{
			Box: api.Box{ID: "job", CPU: 4}, Weight: 600, Late: true, Urgent: true, Cores: []int{0, 1, 2, 3},
			Cur: 1, Commands: []heldExec{{ID: "run", Entered: c.now(), Started: c.now(), Req: api.ExecRequest{TimeoutS: 60}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		a.boxes[b.ID] = b
		if err := a.mark(b.cur); err != nil {
			t.Fatal(err)
		}
		a.resume()
		synctest.Wait()
		if b.weight != 150 {
			t.Errorf("resumed with weight %d", b.weight)
		}
		close(rt.finish)
		synctest.Wait()
	})
}

func TestWeightSampleBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &demandRT{fakeRT: newRT()}
		a, _, c := setup(t, r.fakeRT)
		a.RT = r
		b := &boxState{hands: hands{late: true, urgent: true, cores: []int{0, 1}, weight: 150}}
		b.ID, b.CPU = "job", 2
		b.expires = c.now().Add(time.Hour)
		command := func() *execState {
			return &execState{box: b, inLine: inLine{entered: c.now(), expires: b.expires, width: weightWindow{previous: 1}}}
		}
		b.cur = command()
		a.boxes[b.ID] = b
		b.sampled = c.now()
		b.moving = true
		r.usage = func() Usage { return Usage{CPUSeconds: 4} }
		c.add(2 * time.Second)
		a.Tick()
		if r.scans != 0 || b.cur.width.k != 0 {
			t.Errorf("move: %d scans, k=%d", r.scans, b.cur.width.k)
		}
		b.moving = false
		dir := t.TempDir()
		a.fs = procFS{dir, dir}
		r.cgroup = filepath.Join(dir, "job")
		writeThreadFile(t, dir, "job/cgroup.threads", "1\n")
		writeThreadFile(t, dir, "1/cgroup", "0::/job\n")
		writeThreadFile(t, dir, "1/stat", "1 (x) R "+strings.Repeat("1 ", 40))
		writeThreadFile(t, dir, "1/schedstat", "1 1 1")
		r.usage = func() Usage {
			a.mu.Lock()
			b.cur = command()
			a.mu.Unlock()
			return Usage{CPUSeconds: 5}
		}
		c.add(2 * time.Second)
		a.Tick()
		if r.scans != 1 || len(b.cur.width.last) != 0 {
			t.Errorf("command changed: %d scans, samples %v", r.scans, b.cur.width.last)
		}
		r.usage = func() Usage { return Usage{} }
		if err := os.WriteFile(filepath.Join(a.Dir, "cpu-weight-off"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		a.Tick()
		synctest.Wait()
		if b.weight != 100 {
			t.Errorf("switch without a sample: weight %d", b.weight)
		}
	})
}
