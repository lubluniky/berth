package agent

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// While the agent is hearing who else is waiting, an outside old-style client cannot enter
// Reserve, so claimsLocked must neither put cores aside for it nor park idle boxes for it.
func TestQueueWaiterDoesNotClaimCoresWhileHearing(t *testing.T) {
	t.Parallel()

	t.Run("inside command starts", func(t *testing.T) {
		t.Parallel()
		rt := newRT()
		a, _, c := setup(t, rt)
		r1 := req("inside", 8, 1024)
		r1.LateCores = true
		b1, f := a.Reserve("desk", r1)
		if f != nil {
			t.Fatal(f)
		}
		ready(t, a, b1.ID)

		a.Hear(10 * time.Second)
		old := req("old", 8, 1024)
		old.WaitedMS = (5 * time.Minute).Milliseconds()
		if _, f := a.Reserve("desk", old); f == nil || f.Code != "full" {
			t.Fatalf("expected old client refused while hearing, got %v", f)
		}

		if _, f := a.Start(b1.ID, api.ExecRequest{RequestID: "e1", Command: "true", Queue: true, WaitS: 60}); f != nil {
			t.Fatal(f)
		}
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			a.mu.Lock()
			b := a.boxes[b1.ID]
			done := b.cur == nil && len(b.queue) == 0 && b.execs == 1
			a.mu.Unlock()
			if done {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		a.mu.Lock()
		b := a.boxes[b1.ID]
		cur, qlen, execs := b.cur, len(b.queue), b.execs
		a.mu.Unlock()
		if cur != nil || qlen != 0 || execs != 1 {
			t.Fatalf("inside command blocked by outside waiter while hearing: cur=%v queued=%d execs=%d", cur != nil, qlen, execs)
		}

		// Once hearing ends, the outside waiter is allowed in.
		a.Close(b1.ID, "stopped", "")
		gone(t, a, b1.ID)
		c.add(11 * time.Second)
		b2, f := a.Reserve("desk", old)
		if f != nil {
			t.Fatalf("outside waiter still refused after hearing ended: %v", f)
		}
		ready(t, a, b2.ID)
	})

	t.Run("idle box keeps spare cores", func(t *testing.T) {
		t.Parallel()
		rt := newRT()
		a, _, c := setup(t, rt)
		r1 := req("idle-box", 8, 1024)
		r1.LateCores = true
		b1, f := a.Reserve("desk", r1)
		if f != nil {
			t.Fatal(f)
		}
		ready(t, a, b1.ID)
		if _, f := a.Start(b1.ID, api.ExecRequest{RequestID: "e1", Command: "true", Queue: true, WaitS: 60}); f != nil {
			t.Fatal(f)
		}
		idle(t, a, b1.ID)

		a.Hear(10 * time.Second)
		old := req("old", 8, 1024)
		old.WaitedMS = (5 * time.Minute).Milliseconds()
		if _, f := a.Reserve("desk", old); f == nil || f.Code != "full" {
			t.Fatalf("expected old client refused while hearing, got %v", f)
		}

		a.mu.Lock()
		b := a.boxes[b1.ID]
		cores, moving := len(b.cores), b.moving
		a.mu.Unlock()
		if cores != 8 || moving {
			t.Fatalf("idle box lost spare cores while hearing: cores=%d moving=%v", cores, moving)
		}

		// Once hearing ends and the waiter re-knocks, the idle box gives up its spare cores.
		c.add(11 * time.Second)
		_, _ = a.Reserve("desk", old)
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			a.mu.Lock()
			left := len(a.boxes[b1.ID].cores)
			a.mu.Unlock()
			if left == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		b2, f := a.Reserve("desk", old)
		if f != nil {
			t.Fatalf("old client did not get cores after hearing ended: %v", f)
		}
		ready(t, a, b2.ID)
	})
}

type holesGateRT struct {
	*fakeRT
	omu   sync.Mutex
	gates map[string]chan struct{}
	ran   []string
	hit   chan string
}

func (o *holesGateRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	cmd := e.Args[len(e.Args)-1]
	o.omu.Lock()
	o.ran = append(o.ran, cmd)
	gate := o.gates[cmd]
	o.omu.Unlock()
	if e.Begun != nil {
		e.Begun()
	}
	o.hit <- cmd
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return -1, ctx.Err()
		}
	}
	return 0, nil
}

// After a restart, LateCores boxes that waited longer before reconnecting must keep their
// earlier place in the inside cores queue even when their wait is shorter than backfillFor.
func TestRestartKeepsWaitOrderForLateCores(t *testing.T) {
	t.Parallel()
	busyGate := make(chan struct{})
	elderGate := make(chan struct{})
	youngGate := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-busyGate:
		default:
			close(busyGate)
		}
		select {
		case <-elderGate:
		default:
			close(elderGate)
		}
		select {
		case <-youngGate:
		default:
			close(youngGate)
		}
	})
	rt := &holesGateRT{
		fakeRT: newRT(),
		gates:  map[string]chan struct{}{"busy": busyGate, "elder": elderGate, "young": youngGate},
		hit:    make(chan string, 8),
	}
	cores := make([]int, 16)
	for i := range cores {
		cores[i] = i
	}
	h := &fakeHost{}
	c := &clock{t: time.Unix(1e9, 0)}
	a, err := New(&Config{Name: "t", Class: "primary", CPU: 8, MemMB: 16384, DiskGB: 200, Port: 7733}, rt, h, t.TempDir(), t.TempDir(), cores)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.book.flush(true) })
	a.Now = c.now

	nextHit := func(what string) string {
		t.Helper()
		select {
		case cmd := <-rt.hit:
			return cmd
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s to start", what)
			return ""
		}
	}

	// Hold 4 of 8 cores so two 5-core LateCores boxes enter extra room and compete for cores.
	busy, f := a.Reserve("desk", req("busy", 4, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, busy.ID)
	if _, f := a.Start(busy.ID, api.ExecRequest{RequestID: "eb", Command: "busy"}); f != nil {
		t.Fatal(f)
	}
	if got := nextHit("busy"); got != "busy" {
		t.Fatalf("first command = %q, want busy", got)
	}

	// young arrives first with a 5s prior wait; elder arrives later with a 30s prior wait.
	youngReq := req("young", 5, 1024)
	youngReq.LateCores = true
	youngReq.WaitedMS = (5 * time.Second).Milliseconds()
	young, f := a.Reserve("desk", youngReq)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, young.ID)

	c.add(100 * time.Millisecond)

	elderReq := req("elder", 5, 1024)
	elderReq.LateCores = true
	elderReq.WaitedMS = (30 * time.Second).Milliseconds()
	elder, f := a.Reserve("desk", elderReq)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, elder.ID)

	if _, f := a.Start(young.ID, api.ExecRequest{RequestID: "ey", Command: "young", Queue: true, WaitS: 60}); f != nil {
		t.Fatal(f)
	}
	if _, f := a.Start(elder.ID, api.ExecRequest{RequestID: "ee", Command: "elder", Queue: true, WaitS: 60}); f != nil {
		t.Fatal(f)
	}

	// Release busy; 5 + 5 > 8 cores so only the older waiter may start first.
	close(busyGate)
	idle(t, a, busy.ID)
	a.Close(busy.ID, "stopped", "")
	gone(t, a, busy.ID)

	first := nextHit("first queued command")
	close(elderGate)
	close(youngGate)
	second := nextHit("second queued command")
	idle(t, a, elder.ID)
	idle(t, a, young.ID)
	if want := []string{"elder", "young"}; !slices.Equal([]string{first, second}, want) {
		t.Fatalf("started in order %q, %q; want %v", first, second, want)
	}
}
