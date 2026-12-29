package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

const (
	swapPattern = "POST /v1/swap"
	// How long requests may be kept waiting, and how long a transfer may hold that up. They are
	// asked again after swapPause, for swapTries times: some steps take minutes.
	swapLimit    = 8 * time.Second
	swapPatience = 3 * time.Second
	swapPause    = 7 * time.Second
	swapTries    = 40
	// checkLimit is how long the next program may look at the state while everything rests.
	checkLimit = 2 * time.Second
)

// swapMargin is what a command must have left of its time: from the rest on until the next
// agent has begun its work nobody could cut it off.
var swapMargin = 15 * time.Second

// errSlow is no answer in time, from a server that is busy just now.
var errSlow = errors.New("that version did not say in time whether it can go on from here")

// swapOffPath turns the replacement in place off: an update then needs an empty server, as before.
func swapOffPath(dir string) string { return filepath.Join(dir, "swap-off") }

func (a *Agent) canSwap() []string {
	if _, ok := a.RT.(carrier); !ok {
		return nil
	}
	if _, err := os.Lstat(swapOffPath(a.Dir)); err == nil {
		return nil
	}
	return []string{api.Swap}
}

// TrySwap asks the program whether it could take our place, and changes nothing.
func (a *Agent) TrySwap(bin string) *api.Fail {
	if len(a.canSwap()) == 0 {
		return api.Failf("unsupported", "the replacement in place is turned off here")
	}
	// Without commands and boxes: those may be just changing. The form is the same.
	b, err := json.Marshal(handover{Format: handoverFormat, Version: api.Version, At: a.Now()})
	if err == nil {
		err = tryHandover(bin, b)
	}
	if err != nil {
		return api.Failf("unsupported", "%v", err)
	}
	return nil
}

// Swap puts the program in our place. It returns only if that did not happen, and then
// everything goes on as before.
func (a *Agent) Swap(bin string) *api.Fail {
	if f := a.TrySwap(bin); f != nil {
		return f
	}
	if !a.swapping.TryLock() {
		return api.Failf("busy", "the agent is just being replaced")
	}
	defer a.swapping.Unlock()
	for try := 1; ; try++ {
		if len(a.canSwap()) == 0 {
			return api.Failf("unsupported", "the replacement in place was turned off here meanwhile")
		}
		done, err := a.swapOnce(bin)
		if done {
			log.Printf("the agent stays: %v", err)
			return api.Failf("internal", "the agent was not replaced and goes on: %v", err)
		}
		if try == swapTries {
			return api.Failf("busy", "the agent was not replaced and goes on: %v", err)
		}
		time.Sleep(swapPause)
	}
}

// swapOnce says false if it is worth another try.
func (a *Agent) swapOnce(bin string) (bool, error) {
	defer a.gate.open()
	begun := time.Now()
	busy := func() error {
		return fmt.Errorf("the server never came to rest, %d steps are under way", a.gate.underWay())
	}
	if !a.gate.close(swapPatience, swapLimit) {
		return false, busy()
	}
	a.book.flush(false)
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.gate.seal(time.Since(begun) >= swapPatience) {
		return false, busy()
	}
	if a.ending != "" {
		return true, errors.New(a.ending)
	}
	for _, b := range a.boxes {
		for _, e := range b.running() {
			if left := e.left(a.Now()); left > 0 && left < swapMargin {
				return false, fmt.Errorf("%s is about to reach its time limit", e.id)
			}
		}
	}
	a.book.flush(false) // what the last steps have said
	if err := a.saveLocked(); err != nil {
		return true, err
	}
	if err := a.rec.save(a.recordPath()); err != nil {
		log.Printf("the record of the load was not saved: %v", err)
	}
	var children []*Child
	for _, b := range a.boxes {
		for _, e := range b.running() {
			if e.child != nil {
				children = append(children, e.child)
			}
		}
	}
	for _, c := range children {
		c.halt(0)
	}
	log.Printf("giving way to %s: at rest after %s, with %d commands", bin, time.Since(begun).Round(time.Millisecond), len(children))
	err := a.replace(bin)
	for _, c := range children {
		c.follow()
	}
	if errors.Is(err, errSlow) {
		return false, err
	}
	return true, fmt.Errorf("%w (after %s at rest)", err, time.Since(begun).Round(time.Millisecond))
}

// restartOwed says whether the agent has to start anew: something changed, an earlier restart is
// still due, or it does not run now. How it was when setup began says nothing about that.
func restartOwed(dir string, changed bool, active func() (bool, error)) (bool, error) {
	if _, err := os.Lstat(unprovenPath(dir)); changed || err == nil {
		return true, nil
	}
	on, err := active()
	return !on, err
}

// shutDoor marks the agent as unproven, so that it lets no new task in, and only then counts the
// tasks: a count from before the mark says nothing about the next second. If there are tasks,
// it opens the door again, unless keep says that a restart is owed.
func shutDoor(dir string, count func() (int, error), keep bool) error {
	_, open := os.Lstat(unprovenPath(dir))
	if err := os.WriteFile(unprovenPath(dir), nil, 0o600); err != nil {
		return err
	}
	n, err := count()
	if err == nil && n == 0 {
		return nil
	}
	if err != nil {
		err = fmt.Errorf("the agent does not say whether it has tasks: %w", err)
	} else {
		err = fmt.Errorf("%d tasks are running, and a restart would end them", n)
	}
	if open != nil && !keep {
		err = errors.Join(err, os.Remove(unprovenPath(dir)))
	}
	return err
}
