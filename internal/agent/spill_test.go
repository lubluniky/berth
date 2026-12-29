package agent

import (
	"testing"
	"time"
)

// A preference that is still polling has first claim on the last place
// inside. Never hold an actual core, or a place for a silent client.
func TestSoftOnLastPlace(t *testing.T) {
	for _, how := range []string{"active", "silent", "old client", "too big", "withdrawn", "urgent", "cores free", "both fit"} {
		t.Run(how, func(t *testing.T) {
			inYard(t, 4, func(y *yard) {
				busy := 4
				if how == "cores free" {
					busy = 3
				}
				x := y.box(late("x", busy))
				_, done := y.run(x, "x 1m", time.Hour)
				defer done()
				y.settle()
				a := late("a", 4)
				a.CoresNow, a.Prefer = true, how != "old client"
				if how == "too big" {
					a.MemMB = 34000
				}
				if how == "both fit" {
					a.CPU = 2
				}
				if _, f := y.Reserve("desk", a); f == nil || f.Code != "full" {
					y.Error(f)
					return
				}
				time.Sleep(time.Second)
				if how == "withdrawn" {
					y.Unwait("a")
				}
				if how == "silent" {
					time.Sleep(stillThere)
				}
				b := late("b", 4)
				b.Urgent = how == "urgent"
				if how == "cores free" {
					b.CPU = 1
				}
				if how == "both fit" {
					b.CPU = 2
				}
				_, f := y.Reserve("desk", b)
				if how != "active" {
					if f != nil {
						y.Errorf("unnecessary hold: %v", f)
					}
					return
				}
				if f == nil || f.Code != "full" {
					y.Error("the younger client took the last place")
					return
				}
				a.CoresNow, a.Prefer = false, false
				if _, f := y.Reserve("desk", a); f != nil {
					y.Error(f)
					return
				}
				if _, f := y.Reserve("desk", b); f == nil {
					y.Error("overfilled the queue")
					return
				}
			})
		})
	}
}

// A probe uses room but runs nothing. Keep its box record, without
// manufacturing a failed command.
func TestSoftOnProbeRecord(t *testing.T) {
	a, w, c, _ := working(t)
	from := c.now().UnixMilli()
	id := w.room(c, 0, req("late", 4, 1024), nil)
	w.ask("DELETE", "/v1/wait/late?probe=1", nil)
	gone(t, a, id)
	l := w.record(from)
	boxes := kinds(l, "box")
	if len(w.history()) != 0 || len(kinds(l, "done")) != 0 || len(boxes) != 1 || boxes[0]["id"] != id || boxes[0]["commands"] != 0.0 {
		t.Errorf("unexpected history or records: %v %v", w.history(), l)
	}
}

// Polling can reveal the difference in age between requests whose
// original timestamps were indistinguishable to the agent.
func TestSoftOnWaitAge(t *testing.T) {
	a, _, _ := setup(t, newRT())
	x, f := a.Reserve("desk", req("busy", 8, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, x.ID)
	q := late("a", 8)
	q.Prefer, q.CoresNow = true, true
	for _, ms := range []int64{0, 3000} {
		q.WaitedMS = ms
		if _, f := a.Reserve("desk", q); f == nil || f.Code != "full" {
			t.Fatal(f)
		}
	}
	if _, f := a.Reserve("desk", late("b", 8)); f == nil || f.Code != "full" {
		t.Error("later request passed an older one")
	}
}
