package agent

import (
	"sync"
	"time"
)

// gate counts the steps that are under way: what the agent does without its lock and what
// would be lost, or left half done, if another agent took its place just then. A command that
// runs is no step. Its start is one, and what comes after its end.
//
// A replacement first keeps new requests out and lets the steps end that have begun, with
// all that follows from them. Then nothing moves, and the state can be handed over.
type gate struct {
	mu    sync.Mutex
	turn  sync.Cond
	steps int
	soft  int  // transfers among them: their clients ask again when they are cut off
	shut  bool // for requests
	still bool // for everything
}

func (g *gate) wait() {
	if g.turn.L == nil {
		g.turn.L = &g.mu
	}
	g.turn.Wait()
}

// enter is for a request. It waits at a shut gate.
func (g *gate) enter() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.shut || g.still {
		g.wait()
	}
	g.steps++
}

// enterSoft is for a transfer that may be cut off.
func (g *gate) enterSoft() {
	g.enter()
	g.mu.Lock()
	g.soft++
	g.mu.Unlock()
}

func (g *gate) leaveSoft() {
	g.mu.Lock()
	g.soft--
	g.mu.Unlock()
	g.leave()
}

// join is for everything else. Whoever holds the agent's lock may call it: the gate is still
// only while the replacement has that lock.
func (g *gate) join() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.still {
		g.wait()
	}
	g.steps++
}

func (g *gate) leave() {
	g.mu.Lock()
	g.steps--
	g.turn.Broadcast()
	g.mu.Unlock()
}

// close keeps new requests out and waits for the steps to end. For transfers it waits only as
// long as patience. It says false if that takes longer than limit.
func (g *gate) close(patience, limit time.Duration) bool {
	begun := time.Now()
	wake := func() { g.mu.Lock(); g.turn.Broadcast(); g.mu.Unlock() }
	defer time.AfterFunc(patience, wake).Stop()
	defer time.AfterFunc(limit, wake).Stop()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.shut = true
	for !g.quiet(time.Since(begun) >= patience) {
		if time.Since(begun) >= limit {
			return false
		}
		g.wait()
	}
	return true
}

func (g *gate) quiet(cut bool) bool { return g.steps == 0 || cut && g.steps == g.soft }

// seal is called with the agent's lock held, after close. If it says true nothing begins any
// more until open.
func (g *gate) seal(cut bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.still = g.quiet(cut)
	return g.still
}

func (g *gate) open() {
	g.mu.Lock()
	g.shut, g.still = false, false
	g.turn.Broadcast()
	g.mu.Unlock()
}

// closing is for who waits inside for something else: he had better come again.
func (g *gate) closing() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.shut
}

func (g *gate) underWay() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.steps
}

// step does something beside the caller, as one step.
func (a *Agent) step(f func()) {
	a.gate.join()
	go func() {
		defer a.gate.leave()
		f()
	}()
}

// pass is what a command has to do with the gate: it is a step until it has begun, and again
// from its end on.
type pass struct {
	g         *gate
	mu        sync.Mutex
	in, ended bool
}

// newPass begins as a step.
func newPass(g *gate) *pass {
	g.join()
	return &pass{g: g, in: true}
}

// runs is called when the command goes on by itself.
func (t *pass) runs() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.in && !t.ended {
		t.in = false
		t.g.leave()
	}
}

// ends is called when it has ended, before anything is made of that.
func (t *pass) ends() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended = true; !t.in {
		t.g.join()
		t.in = true
	}
}

// over is the end of all that has to do with it.
func (t *pass) over() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended = true; t.in {
		t.in = false
		t.g.leave()
	}
}
