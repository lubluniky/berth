package api

import (
	"fmt"
	"sync"
	"time"
)

// Pace ends a transfer that has stopped, or that crawls: what is packed lies next to a
// task that may still run and hold the packing up, a little or for ever.
type Pace struct {
	silence, grace time.Duration
	rate           float64 // bytes a second that must arrive on average once grace is over
	end            func(error)
	start          time.Time

	mu    sync.Mutex
	n     int64
	timer *time.Timer
}

// NewPace starts the watch. end is called once at most, with the reason.
func NewPace(silence, grace time.Duration, rate float64, end func(error)) *Pace {
	p := &Pace{silence: silence, grace: grace, rate: rate, end: end, start: time.Now()}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.timer = time.AfterFunc(min(silence, grace), p.fire)
	return p
}

func (p *Pace) left() time.Duration {
	return p.grace + time.Duration(float64(p.n)/p.rate*float64(time.Second)) - time.Since(p.start)
}

func (p *Pace) fire() {
	p.mu.Lock()
	late, n := p.left() <= 0, p.n
	p.mu.Unlock()
	if late {
		p.end(fmt.Errorf("only %d KB in %s, gave up", n>>10, time.Since(p.start).Round(time.Second)))
		return
	}
	p.end(fmt.Errorf("no data for %s, gave up", p.silence))
}

// Moved tells that n more bytes got through.
func (p *Pace) Moved(n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.n += int64(n)
	if p.timer.Stop() {
		p.timer.Reset(max(0, min(p.silence, p.left())))
	}
}

// Stop ends the watch.
func (p *Pace) Stop() { p.timer.Stop() }
