package agent

import (
	"context"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

// Remove the container during the final Usage call, after watch has
// received the exit status. The initial reading must not start removal.
type killedRT struct {
	*fakeRT
	a               *Agent
	result, reason  string
	earlier         string
	exited, removed chan struct{}
}

func (r *killedRT) Exec(_ context.Context, id string, e ExecSpec) (int, error) {
	e.Begun()
	if r.earlier == "timeout" {
		r.a.mu.Lock()
		r.a.cutLocked(r.a.boxes[id].cur, "timeout", "time limit of 30 s")
		r.a.mu.Unlock()
	}
	close(r.exited)
	return r.code, nil
}

func (r *killedRT) Usage(id string) Usage {
	select {
	case <-r.exited:
		if r.result != "" {
			r.a.closeSoon(id, r.result, r.reason)
			<-r.removed
		}
		if r.earlier == "measured" {
			return Usage{CPUSeconds: 2, OOMKnown: true}
		}
		if r.earlier == "events" {
			return Usage{OOMKnown: true}
		}
		return Usage{}
	default:
		return r.fakeRT.Usage(id)
	}
}

func (r *killedRT) Destroy(id string, stopped func()) error {
	err := r.fakeRT.Destroy(id, stopped)
	close(r.removed)
	return err
}

func TestKilledDuringRemoval(t *testing.T) {
	const memory = api.MemoryStop + ". Requested 2048 MB"
	for _, tc := range []struct {
		name, closing, why string
		code               int
		earlier, want      string
	}{
		{"memory step", "evicted", memory, 137, "", "evicted"},
		{"guard", "evicted", shortOf(10), 137, "", "evicted"},
		{"guest memory", "evicted", "its services wait for memory 12% of the time", 137, "", "evicted"},
		{"owner", "stopped", "stopped by its owner", 137, "", "failed"},
		{"server", "evicted", "its services wait for CPU 60% of the time", 137, "", "failed"},
		{"timeout", "timeout", "time limit of 30 s", 137, "", "failed"},
		{"kill -9", "", "", 137, "", "failed"},
		{"earlier timeout", "evicted", memory, 137, "timeout", "timeout"},
		{"own OOM already observed", "evicted", memory, 137, "oom", "oom"},
		{"final sample available", "evicted", memory, 137, "measured", "failed"},
		{"final events available", "evicted", memory, 137, "events", "failed"},
		{"wrong result", "stopped", memory, 137, "", "failed"},
		{"shell caught the signal", "evicted", memory, 3, "", "failed"},
		{"already finished", "evicted", memory, 0, "", "ok"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newRT()
			rt.code = tc.code
			a, _, _ := setup(t, rt)
			a.RT = &killedRT{fakeRT: rt, a: a, result: tc.closing, reason: tc.why, earlier: tc.earlier,
				exited: make(chan struct{}), removed: make(chan struct{})}
			r := req("run", 1, 2048)
			r.Files = api.FilesDisk
			b, f := a.Reserve("desk", r)
			if f != nil {
				t.Fatal(f)
			}
			ready(t, a, b.ID)
			a.Tick() // a previous reading can survive the container
			if tc.earlier == "oom" {
				a.mu.Lock()
				a.boxes[b.ID].usage = Usage{CPUSeconds: 2, PeakMB: 2048, OOMKills: 1, OOMs: 1, OOMKnown: true}
				a.mu.Unlock()
			}
			id, f := a.Start(b.ID, api.ExecRequest{Command: "run"})
			if f != nil {
				t.Fatal(f)
			}
			if tc.closing == "" {
				idle(t, a, b.ID)
				a.Close(b.ID, "ok", "")
			} else {
				gone(t, a, b.ID)
			}
			code, why := tc.code, ""
			switch tc.want {
			case "evicted":
				code, why = 125, tc.why
			case "timeout":
				code, why = 124, "time limit of 30 s"
			case "oom":
				why = "needed more than its 2048 MB of memory"
			}
			d, err := a.remembered(id)
			if err != nil || d == nil || d.Result != tc.want || d.ExitCode != code || d.Reason != why {
				t.Fatalf("want %s %d %q, got %+v, %v", tc.want, code, why, d, err)
			}
		})
	}
}
