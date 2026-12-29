package agent

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// What the agent calls free is what it gives: not a megabyte more, and not less.
func TestFreeIsWhatReserveGives(t *testing.T) {
	disk := func(id string, cpu, mem int) api.BoxRequest {
		r := req(id, cpu, mem)
		r.Files = api.FilesDisk
		return r
	}
	for _, class := range []string{"primary", "guest"} {
		rt := newRT()
		a, h, _ := setup(t, rt)
		a.Cfg.Class = class
		h.has(9000, 1000)
		one, f := a.Reserve("desk", disk("a", 3, 4096))
		if f != nil {
			t.Fatal(f)
		}
		ready(t, a, one.ID)
		// It holds 2000 of its 4096: those are gone from the free memory of the machine. A
		// server of our own books on paper, and keeps three times the floor really free.
		rt.mu.Lock()
		rt.held = map[string]int{one.ID: 2000}
		rt.mu.Unlock()
		h.has(7000, 1000)
		want := map[string]int{"primary": 7000 - 3*1000, "guest": 7000 - 1000 - 2096}[class]
		free := a.Status().Machine.Free
		if free == nil || free.CPU != 5 || free.MemMB != want || free.DiskGB != a.Cfg.TaskDiskGB()-5 || free.KeptFor != "" {
			t.Fatalf("%s: %+v, want 5 cores and %d MB", class, free, want)
		}
		if _, f := a.Reserve("desk", disk("b", free.CPU, free.MemMB+1)); f == nil {
			t.Errorf("%s: it gives more memory than it calls free", class)
		}
		if _, f := a.Reserve("desk", disk("c", free.CPU+1, 512)); f == nil {
			t.Errorf("%s: it gives more cores than it calls free", class)
		}
		if _, f := a.Reserve("desk", disk("d", free.CPU, free.MemMB)); f != nil {
			t.Errorf("%s: it does not give what it calls free: %v", class, f)
		}
		a.SetDrain(true)
		if free := a.Status().Machine.Free; free == nil || *free != (api.Free{}) {
			t.Errorf("%s: out of work, and still %+v", class, free)
		}
	}
}

func TestFreeRoomThatIsKept(t *testing.T) {
	a, _, c := setup(t, newRT())
	if _, f := a.Reserve("desk", req("s0", 2, 1024)); f != nil {
		t.Fatal(f)
	}
	kept := func() string {
		if f := a.Status().Machine.Free; f != nil {
			return f.KeptFor
		}
		return "it does not say what is free"
	}
	a.Reserve("desk", req("big", 8, 1024))
	if k := kept(); k != "" {
		t.Fatal("small tasks may overtake at first:", k)
	}
	for range 13 {
		c.add(10 * time.Second)
		a.Reserve("desk", req("big", 8, 1024))
	}
	if k := kept(); k != "big" {
		t.Fatalf("%q", k)
	}
	c.add(waiterTTL + time.Second)
	if k := kept(); k != "" {
		t.Fatal("kept for one that has left:", k)
	}
}

// A restart empties the queue. The clients say how long they have waited, and the oldest of
// them is served first, whoever comes back first.
func TestTheQueueSurvivesARestart(t *testing.T) {
	a, _, _ := setup(t, newRT())
	one, f := a.Reserve("desk", req("other", 8, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, one.ID)
	waits := func(id string, d time.Duration) *api.Fail {
		r := req(id, 8, 1024)
		r.WaitedMS = d.Milliseconds()
		_, f := a.Reserve("desk", r)
		return f
	}
	waits("new", 0)
	waits("old", 4*time.Minute)
	waits("older", 5*time.Minute)
	q := a.Status().Queue
	if len(q) != 3 || q[0].RequestID != "older" || q[1].RequestID != "old" || q[1].SinceMS != a.Now().Add(-4*time.Minute).UnixMilli() {
		t.Fatalf("%+v", q)
	}
	a.Close(one.ID, "stopped", "")
	if waits("new", 0) == nil || waits("old", 4*time.Minute) == nil {
		t.Fatal("somebody overtook the one that has waited longest")
	}
	if f := waits("older", 5*time.Minute); f != nil {
		t.Fatal(f)
	}
}

// One that comes back when there is room already needs no first refusal to be the oldest.
func TestTheOldestNeedsNoRefusalFirst(t *testing.T) {
	a, _, _ := setup(t, newRT())
	one, _ := a.Reserve("desk", req("other", 8, 1024))
	ready(t, a, one.ID)
	r := req("old", 8, 1024)
	r.WaitedMS = (3 * time.Minute).Milliseconds()
	a.Reserve("desk", r)
	a.Close(one.ID, "stopped", "")
	r = req("older", 8, 1024)
	r.WaitedMS = (4 * time.Minute).Milliseconds()
	if _, f := a.Reserve("desk", r); f != nil {
		t.Fatal(f)
	}
}

func TestTimeWaitedIsBelievedUpToALimit(t *testing.T) {
	a, _, _ := setup(t, newRT())
	one, _ := a.Reserve("desk", req("other", 8, 1024))
	ready(t, a, one.ID)
	for id, ms := range map[string]int64{"huge": 1 << 62, "negative": -1 << 62} {
		r := req(id, 8, 1024)
		r.WaitedMS = ms
		a.Reserve("desk", r)
	}
	for _, w := range a.Status().Queue {
		d := a.Now().UnixMilli() - w.SinceMS
		if w.RequestID == "huge" && d != time.Hour.Milliseconds() || w.RequestID == "negative" && d != 0 {
			t.Errorf("%s: %d ms", w.RequestID, d)
		}
	}
}

// A client that never heard of its box says goodbye. Only its own goes, and only while
// nobody has used it.
func TestGoodbyeEndsABoxThatNobodyHeardOf(t *testing.T) {
	a, _, _ := setup(t, newRT())
	bye := func(peer, id string) {
		r := httptest.NewRequest("DELETE", "/v1/wait/"+id, nil)
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		r.Header.Set(api.ClientHeader, peer)
		w := httptest.NewRecorder()
		a.Handler(true, nil).ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body)
		}
	}
	closing := func(id string) bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		b := a.boxes[id]
		return b == nil || b.closing
	}
	lost, _ := a.Reserve("desk", req("lost", 1, 1024))
	used, _ := a.Reserve("desk", req("used", 1, 1024))
	prep, _ := a.Reserve("desk", req("prep", 1, 1024))
	for _, b := range []*api.Box{lost, used, prep} {
		ready(t, a, b.ID)
	}
	for _, b := range []*api.Box{used, prep} {
		if _, f := a.Start(b.ID, api.ExecRequest{RequestID: "x", Command: "true", Prep: b == prep}); f != nil {
			t.Fatal(f)
		}
		idle(t, a, b.ID)
	}
	bye("laptop", "lost")
	bye("desk", "used")
	bye("desk", "prep")
	time.Sleep(50 * time.Millisecond)
	if closing(lost.ID) || closing(used.ID) || closing(prep.ID) {
		t.Fatal("a goodbye ended a box of somebody else, or one in use")
	}
	bye("desk", "lost")
	gone(t, a, lost.ID)
}
