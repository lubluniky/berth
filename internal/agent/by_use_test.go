package agent

import (
	"bytes"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// All threads are occupied and the margin fits two more. A repeated
// four-thread job needs two more on average. It still gets all four.
func TestCoresByUse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		history int
		rate    float64
		starts  bool
	}{
		{"same", 3, 1.8, true}, {"cold", 2, 1.8, false}, {"busy", 3, 2.1, false},
		{"own", 3, 1.8, false}, {"hold", 3, 1.8, false}, {"urgent-neighbour", 3, 1.8, false},
		{"project", 3, 1.8, false}, {"project-fits", 3, 1.8, true}, {"no-budget", 3, .2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inUse(t, 10, func(string) float64 { return 10 }, func(y *yard) {
				r := late("running", 10)
				r.Urgent = tc.name == "urgent-neighbour"
				y.run(y.box(r), "running 100s", time.Hour)
				if !r.Urgent {
					side := 3
					if tc.name == "no-budget" {
						side++
					}
					y.run(y.box(late("side", side)), "side 90s", time.Hour)
				}
				time.Sleep(45 * time.Second)
				q := late("next", 4)
				q.Project = "p"
				if tc.name == "project-fits" {
					q.CPU = 2
				}
				q.OwnCores = tc.name == "own"
				q.HoldCores = tc.name == "hold"
				q.Keep = q.HoldCores
				id := y.box(q)
				cmd := "next 8s"
				prior := api.Done{Project: "p", Command: cmd, Same: sameKey("p", q.Image, &api.ExecRequest{Command: cmd}), Result: "ok", CPUSeconds: tc.rate, DurationMS: 1000, MemPeakMB: 32}
				if tc.name == "project" || tc.name == "project-fits" {
					prior.Command = "other"
					prior.Same = "other"
				}
				for range tc.history {
					y.book.remember(&prior)
				}
				path := filepath.Join(y.Dir, "cores-by-use-off")
				if err := os.WriteFile(path, nil, 0600); err != nil {
					y.Fatal(err)
				}
				_, done := y.run(id, cmd, time.Hour)
				time.Sleep(3 * time.Second)
				if y.at("next") >= 0 {
					y.Fatal("started with switch off")
				}
				if err := os.Remove(path); err != nil {
					y.Fatal(err)
				}
				time.Sleep(4 * time.Second)
				if got := y.at("next") >= 0; got != tc.starts {
					y.Errorf("start %v, want %v", got, tc.starts)
				}
				if err := os.WriteFile(path, nil, 0600); err != nil {
					y.Fatal(err)
				}
				d := done()
				if d.Result != "ok" || d.CPU != q.CPU {
					y.Fatalf("result %s, cores %d", d.Result, d.CPU)
				}
				w := web{y.T, y.Handler(true, nil)}
				for _, row := range kinds(w.record(0), "done") {
					if row["id"] == d.ID {
						var want any = "off"
						if tc.starts {
							want = "use"
						} else if q.Alone() {
							want = nil
						}
						if row["core_rule"] != want {
							y.Errorf("record rule %v, want %v", row["core_rule"], want)
						}
						if w.history()[0]["core_rule"] != nil {
							y.Error("rule escaped record")
						}
						return
					}
				}
				y.Fatal("missing record")
			})
		})
	}
}

// An unknown job pays the full request and can use the margin immediately.
// Another job must wait even if a thread still has a free seat.
func TestCoresByUseCold(t *testing.T) {
	inUse(t, 4, func(string) float64 { return 4 }, func(y *yard) {
		y.run(y.box(late("one", 4)), "one 600s", time.Hour)
		y.run(y.box(late("two", 2)), "two 600s", time.Hour)
		y.run(y.box(late("third", 1)), "third 300s", time.Hour)
		time.Sleep(3 * time.Second)
		if y.at("two") < 0 || y.at("third") >= 0 {
			y.Error("incorrect immediate admission of cold commands")
		}
	})
}

// Only a known short command may pass the barrier. A bad estimate
// continues to occupy its allowance until the command actually ends.
func TestCoresByUseBarrier(t *testing.T) {
	for _, tc := range []struct {
		name  string
		runs  int
		worst int64
		want  bool
	}{
		{"minute", 3, 60000, true}, {"adopted", 3, 60000, true}, {"long", 3, 60001, false}, {"unknown", 2, 1000, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inUse(t, 8, func(string) float64 { return 8 }, func(y *yard) {
				y.run(y.box(late("busy", 8)), "busy 500s", time.Hour)
				time.Sleep(40 * time.Second)
				y.run(y.box(late("head", 5)), "head 200s", time.Hour)
				time.Sleep(backfillFor + time.Second)
				run := func(name string, n int) func() api.Done {
					q := late(name, n)
					q.Project = "p"
					id := y.box(q)
					cmd := name + " 90s"
					for i := range tc.runs {
						d := int64(1000)
						if i == 0 {
							d = tc.worst
						}
						y.book.remember(&api.Done{Project: "p", Command: cmd, Same: sameKey("p", q.Image, &api.ExecRequest{Command: cmd}), CPUSeconds: 1, DurationMS: d, MemPeakMB: 32, Result: "ok"})
					}
					_, done := y.run(id, cmd, time.Hour)
					return done
				}
				end := run("quick", 2)
				time.Sleep(65 * time.Second)
				if tc.name == "adopted" {
					// Handover retains the grant but drops its record label.
					y.mu.Lock()
					for _, b := range y.boxes {
						if b.reqID == "quick" && b.cur != nil {
							b.cur.coreRule = ""
						}
					}
					y.mu.Unlock()
				}
				run("next", 1)
				time.Sleep(3 * time.Second)
				if (y.at("quick") >= 0) != tc.want || y.at("head") >= 0 || y.at("next") >= 0 {
					y.Errorf("starts %d %d %d", y.at("head"), y.at("quick"), y.at("next"))
				}
				if !tc.want {
					return
				}
				d := end()
				time.Sleep(3 * time.Second)
				if y.at("next") < 0 {
					y.Error("allowance was not returned")
				}
				w := web{y.T, y.Handler(true, nil)}
				for _, row := range kinds(w.record(0), "done") {
					var want any = "short"
					if tc.name == "adopted" {
						want = nil
					}
					if row["id"] == d.ID && row["core_rule"] == want {
						return
					}
				}
				y.Error("missing short grant")
			})
		})
	}
}

// Every grant carries the full mask, even though each forecast
// charges only half of it. The fourth fits the short allowance but
// cannot be a fourth holder: only urgent work can do that.
func TestCoresByUseSeats(t *testing.T) {
	inUse(t, 4, func(string) float64 { return 1 }, func(y *yard) {
		y.extraCores = 1000 // keep Reserve separate from the per-thread limit
		var ids []string
		for _, name := range []string{"a", "b", "c", "d"} {
			q := late(name, 4)
			if name == "d" {
				q.CPU = 1
			}
			q.Project = "p"
			cmd := name + " 600s"
			for range 3 {
				y.book.remember(&api.Done{Project: "p", Command: cmd, Same: sameKey("p", q.Image, &api.ExecRequest{Command: cmd}), Result: "ok", CPUSeconds: 1, DurationMS: 1000, MemPeakMB: 32})
			}
			id := y.box(q)
			ids = append(ids, id)
			y.run(id, cmd, time.Hour)
			time.Sleep(time.Second)
		}
		y.mu.Lock()
		defer y.mu.Unlock()
		for i, id := range ids {
			b := y.boxes[id]
			if i < 3 && (b.cur == nil || len(b.cores) != 4) || i == 3 && (b.cur != nil || len(b.cores) != 0) {
				y.Errorf("job %d has %d cores", i+1, len(b.cores))
			}
		}
		if got := y.pickLocked(1, false, nil, time.Now()); got != nil {
			y.Errorf("ordinary picker exceeded its limit: %v", got)
		}
	})
}

// A client fetching a stored exit after the log is gone must get the
// same fields as a client that waited for the live command.
func TestCoresByUseRecordOnly(t *testing.T) {
	a, w, c, _ := working(t)
	a.mu.Lock()
	a.feelLocked(map[int]float64{0: 0}, a.Now())
	a.mu.Unlock()
	w.once(a, c, late("one", 2), api.ExecRequest{Command: "test"})
	d := kinds(w.record(0), "done")
	if len(d) != 1 || d[0]["core_rule"] != "full" {
		t.Fatal("missing full-request grant")
	}
	if d[0]["timeout_s"] != float64(1800) {
		t.Error("missing command timeout in record")
	}
	a.mu.Lock()
	done := a.history[len(a.history)-1]
	a.mu.Unlock()
	response := httptest.NewRecorder()
	if err := sendEnd(response, &done); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(response.Body.Bytes(), []byte("core_rule")) || bytes.Contains(response.Body.Bytes(), []byte("timeout_s")) {
		t.Error("grant rule escaped in stored exit")
	}
}

// A memory warning stops speculative admission at the first step, even
// for boxes that were booked before the warning.
func TestCoresByUsePressure(t *testing.T) {
	inUse(t, 10, func(string) float64 { return 10 }, func(y *yard) {
		y.run(y.box(late("busy", 10)), "busy 300s", time.Hour)
		time.Sleep(45 * time.Second)
		q := late("repeat", 4)
		q.Project = "p"
		id := y.box(q)
		for range 3 {
			y.book.remember(&api.Done{Project: "p", Command: "repeat 8s", Result: "ok", CPUSeconds: 1.75, DurationMS: 1000, MemPeakMB: 32})
		}
		path := filepath.Join(y.Dir, "cores-by-use-off")
		if err := os.WriteFile(path, nil, 0600); err != nil {
			y.Fatal(err)
		}
		y.run(id, "repeat 8s", time.Hour)
		y.mu.Lock()
		defer y.mu.Unlock()
		if err := os.Remove(path); err != nil {
			y.Fatal(err)
		}
		y.steps.Recall.Active = true
		y.dispatchLocked()
		if y.boxes[id].cur != nil {
			y.Error("spent margin under memory pressure")
		}
		y.steps.Recall.Active = false
		y.dispatchLocked()
		if y.boxes[id].cur == nil {
			y.Error("did not resume after recovery")
		}
	})
}

// A later urgent command still needs a seat when every thread already
// has three holders, even if extra grants have since been switched off.
func TestCoresByUseUrgentAfterGrants(t *testing.T) {
	for _, mode := range []string{"on", "off-after", "off-before"} {
		t.Run(mode, func(t *testing.T) {
			inUse(t, 4, func(string) float64 { return 1 }, func(y *yard) {
				y.extraCores = 1000
				if mode == "off-before" {
					y.measuredOnly()
				}
				for _, name := range []string{"a", "b", "c"} {
					q := late(name, 4)
					q.Project = "p"
					cmd := name + " 600s"
					for range 3 {
						y.book.remember(&api.Done{Project: "p", Command: cmd, Same: sameKey("p", q.Image, &api.ExecRequest{Command: cmd}), Result: "ok", CPUSeconds: 1, DurationMS: 1000, MemPeakMB: 32})
					}
					y.run(y.box(q), cmd, time.Hour)
					time.Sleep(time.Second)
				}
				if mode != "off-before" && y.at("c") < 0 {
					y.Error("third holder missing")
					return
				}
				if mode == "off-after" {
					y.measuredOnly()
				}
				q := late("urgent", 4)
				q.Urgent = true
				y.run(y.box(q), "urgent 60s", time.Hour)
				time.Sleep(time.Second)
				if y.at("urgent") < 0 {
					y.Error("urgent work still waiting after one second")
				}
			})
		})
	}
}

// Idle cores are available as soon as the kept box gives them back.
func TestCoresByUseReclaimFirst(t *testing.T) {
	inUse(t, 16, func(string) float64 { return 8 }, func(y *yard) {
		y.run(y.box(late("busy", 8)), "busy 900s", time.Hour)
		q := late("idle", 8)
		q.Keep = true
		idle := y.box(q)
		_, done := y.run(idle, "idle 60s", time.Hour)
		done()
		time.Sleep(20 * time.Second)
		y.run(y.box(late("new", 8)), "new 300s", time.Hour)
		time.Sleep(3 * time.Second)
		if y.at("new") < 0 {
			y.Error("idle cores not reclaimed in time")
		}
		y.mu.Lock()
		defer y.mu.Unlock()
		n, _, _ := y.holdersLocked()
		for _, c := range y.cores {
			if n[c] != 1 {
				y.Errorf("core %d has %d holders, idle box still has %v", c, n[c], y.boxes[idle].cores)
				break
			}
		}
	})
}

// A small historical average can hide a burst. The next command would
// fit the forecast exactly, but the measured load leaves no such room.
func TestCoresByUseBurst(t *testing.T) {
	inUse(t, 8, func(string) float64 { return 8 }, func(y *yard) {
		q := late("burst", 8)
		q.Project = "p"
		for range 3 {
			y.book.remember(&api.Done{Project: "p", Command: "burst 300s", Same: sameKey("p", q.Image, &api.ExecRequest{Command: "burst 300s"}), Result: "ok", CPUSeconds: 4, DurationMS: 1000, MemPeakMB: 32})
		}
		y.run(y.box(q), "burst 300s", time.Hour)
		time.Sleep(time.Minute)
		y.run(y.box(late("next", 8)), "next 120s", time.Hour)
		time.Sleep(3 * time.Second)
		if y.at("next") >= 0 {
			y.Error("ignored measured load")
		}
	})
}

// An idle box keeps its charge until it actually returns its cores.
// One such thread is not enough to start the four-thread request.
func TestCoresByUseIdleCharge(t *testing.T) {
	inUse(t, 8, func(string) float64 { return 8 }, func(y *yard) {
		y.run(y.box(late("busy", 8)), "busy 600s", time.Hour)
		q := late("idle", 1)
		q.Keep = true
		_, done := y.run(y.box(q), "idle 60s", time.Hour)
		done()
		time.Sleep(3 * time.Second)
		y.run(y.box(late("next", 4)), "next 60s", time.Hour)
		time.Sleep(3 * time.Second)
		if y.at("next") >= 0 {
			y.Error("spent a core still held by the idle box")
		}
	})
}

func TestCoresByUseExclusiveNeighbour(t *testing.T) {
	inUse(t, 8, func(string) float64 { return 8 }, func(y *yard) {
		q := late("own", 1)
		q.OwnCores = true
		y.run(y.box(q), "own 600s", time.Hour)
		y.run(y.box(late("busy", 7)), "busy 600s", time.Hour)
		time.Sleep(time.Minute)
		y.run(y.box(late("next", 1)), "next 60s", time.Hour)
		time.Sleep(3 * time.Second)
		if y.at("next") >= 0 {
			y.Error("made a forecast grant beside an exclusive run")
		}
	})
}
