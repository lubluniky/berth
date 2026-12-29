package agent

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// The younger one fits beside the running four, the older one does not. It
// holds the younger up from inside a box only: outside it may itself wait for
// somebody who needs the memory of the younger one, and then nobody would move.
func TestSMTTurn(t *testing.T) {
	for _, outside := range []bool{false, true} {
		t.Run(fmt.Sprint("outside=", outside), func(t *testing.T) {
			inUse(t, 30, func(string) float64 { return 1 }, func(y *yard) {
				y.pairs(pairsOf(15))
				_, end := y.run(y.box(ownReq("first", 4, false)), "first 6m", time.Hour)
				time.Sleep(time.Second)
				big := ownReq("big", 8, false)
				big.LateCores = !outside
				if outside {
					big.WaitedMS = (3 * time.Minute).Milliseconds()
					if _, f := y.Reserve("desk", big); f == nil {
						y.Fatal("8+4 took the reserve")
					}
				} else {
					y.run(y.box(big), "big 1m", time.Hour)
					time.Sleep(3 * time.Minute)
				}
				y.mu.Lock()
				if bars := y.barsLocked(y.Now()); bars.id != "" || !bars.inside.IsZero() {
					y.Errorf("measurement blocked ordinary reservations: %+v", bars)
				}
				if got := y.promisedLocked(y.Now()); got != 8 {
					y.Errorf("promised %d threads instead of 8", got)
				}
				y.mu.Unlock()
				for _, now := range []bool{false, true} {
					small := ownReq(fmt.Sprint("small", now), 1, false)
					small.CoresNow, small.LateCores = now, now
					if _, f := y.Reserve("desk", small); (f == nil) != outside {
						y.Errorf("CoresNow=%t: %v", now, f)
					}
				}
				y.run(y.box(ownReq("inside", 4, false)), "inside 10m", time.Hour)
				for _, urgent := range []bool{false, true} {
					name := fmt.Sprint("ordinary", urgent)
					r := late(name, 1)
					r.Urgent = urgent
					y.run(y.box(r), name+" 1s", time.Hour)
					time.Sleep(100 * time.Millisecond)
					if y.rt.start(name).IsZero() {
						y.Errorf("%s was blocked", name)
					}
				}
				for i, kind := range []string{"now", "old", "urgent now", "urgent old"} {
					r := late(fmt.Sprint("kind", i), 1)
					r.CoresNow = strings.HasSuffix(kind, "now")
					r.LateCores = r.CoresNow
					r.Urgent = strings.HasPrefix(kind, "urgent")
					if _, f := y.Reserve("desk", r); f != nil {
						y.Errorf("an ordinary task (%s) is refused: %v", kind, f)
					}
				}
				if y.rt.start("inside").IsZero() == outside {
					y.Errorf("the younger command began: %t", !outside)
				}
				if !outside {
					end()
					time.Sleep(time.Second)
					if y.rt.start("big").IsZero() {
						y.Error("older measurement did not start")
					}
				}
			})
		})
	}
}

func TestSMTWaitNotes(t *testing.T) {
	for _, held := range []bool{false, true} {
		t.Run(fmt.Sprint("held=", held), func(t *testing.T) {
			inUse(t, 30, func(string) float64 { return 1 }, func(y *yard) {
				y.pairs(pairsOf(15))
				r := ownReq("first", 7, false)
				r.HoldCores, r.Keep, r.HoldS = held, held, 3600
				y.run(y.box(r), "first 10m", time.Hour)
				time.Sleep(time.Second)
				for i := range 3 {
					name := fmt.Sprint("waiting", i)
					id, _ := y.run(y.box(ownReq(name, 5, false)), name+" 1m", time.Hour)
					time.Sleep(time.Second)
					e := y.exec(id)
					if e == nil || !y.rt.start(name).IsZero() {
						y.Fatal("5+7 must wait")
					}
					note, err := os.ReadFile(e.log.path)
					want := fmt.Sprintf("%d before it", i)
					if err != nil || !strings.Contains(string(note), "waiting for") || !strings.Contains(string(note), "quarter") || (!held && !strings.Contains(string(note), want)) || (held && !strings.Contains(string(note), "--hold-cores")) {
						y.Errorf("%s got %q, err=%v", name, note, err)
					}
				}
				y.mu.Lock()
				o := &execState{box: &boxState{}}
				o.queued = time.Now()
				o.id = "ordinary"
				if n := y.beforeLocked(o); n != 0 {
					y.Errorf("%d measurements counted ahead of ordinary work", n)
				}
				y.mu.Unlock()
				if held {
					time.Sleep(3 * time.Minute)
					y.run(y.box(ownReq("fits", 4, false)), "fits 5s", time.Hour)
					time.Sleep(time.Second)
					if y.rt.start("fits").IsZero() {
						y.Error("a permanently blocked measurement held up a smaller one")
					}
				}
			})
		})
	}
}

// A kept box with an idle pair must give it back when its next command
// would take the reserve. It must also forget its old clearing targets.
func TestSMTBlockedIdle(t *testing.T) {
	inUse(t, 8, func(string) float64 { return 1 }, func(y *yard) {
		y.pairs(pairsOf(4))
		r := ownReq("idle", 1, false)
		r.Keep, r.HoldS = true, 3600
		id := y.box(r)
		_, end := y.run(id, "first 2s", time.Hour)
		end()
		y.run(y.box(ownReq("other", 3, false)), "other 5m", time.Hour)
		time.Sleep(time.Second)
		y.mu.Lock()
		b := y.boxes[id]
		if b.booked() != 2 {
			y.Errorf("idle pair gone too soon: %v", b.cores)
		}
		b.aims = []int{1, 5}
		y.mu.Unlock()
		y.run(id, "again 1m", time.Hour)
		time.Sleep(time.Second)
		y.mu.Lock()
		defer y.mu.Unlock()
		if len(b.aims) > 0 || b.booked() != 0 || b.cur != nil {
			y.Errorf("blocked with aims %v, booked %d, running %v", b.aims, b.booked(), b.cur != nil)
		}
	})
}
