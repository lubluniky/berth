package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A load is what clients once wanted from a server: when they came, how long their files
// took, what their commands did. It is played here against the real agent, in a time of its
// own, once with cores for the life of a box and once with cores for each command. The loads
// of real nights are not kept in the repository: BERTH_NIGHT names a file.
type load struct {
	Reqs   []*wish `json:"reqs"`
	Ghosts []*wish `json:"ghosts"` // they went elsewhere at Until, if there was no room
}

type wish struct {
	Name  string  `json:"r"`
	At    float64 `json:"at"` // all times are in seconds
	Until float64 `json:"until"`
	CPU   int     `json:"cpu"`
	Mem   int     `json:"mem"`
	Disk  int     `json:"disk"`
	Want  string  `json:"want"`
	Fill  float64 `json:"fill"` // from the room to the first command
	Cmds  []struct {
		Dur   float64 `json:"dur"`
		Pause float64 `json:"pause"` // since the one before
	} `json:"cmds"`
	Tail  float64  `json:"tail"`
	Life  float64  `json:"life"` // of one without commands
	Long  bool     `json:"long"`
	Night *float64 `json:"night"` // how long it has really waited, if that is known

	first, next float64 // what it waited here: for its first command, and for all others
	served      bool
}

func secs(f float64) time.Duration { return time.Duration(f * float64(time.Second)) }

type played struct {
	*load
	given, used float64 // core hours: held by boxes, and by commands
	idle        float64 // core hours that were free while somebody waited who had enough of them
	last        float64 // when the last one was done
}

// play returns the load with the waits in it.
func play(t *testing.T, path string, late bool, seed uint64, change func(*Agent)) *played {
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	p := &played{load: &load{}}
	if err := json.Unmarshal(b, p.load); err != nil {
		t.Fatal(err)
	}
	inYard(t, 17, func(y *yard) {
		y.Cfg.MemMB, y.Cfg.DiskGB = 88510, 244
		if change != nil {
			change(y.Agent)
		}
		rnd := rand.New(rand.NewPCG(seed, 7))
		var wg sync.WaitGroup
		for _, w := range append(slices.Clone(p.Reqs), p.Ghosts...) {
			jitter := rand.New(rand.NewPCG(seed, rnd.Uint64()))
			wg.Go(func() { y.client(w, late, jitter) })
		}
		over := make(chan struct{})
		go func() { wg.Wait(); close(over) }()
		for tick := time.NewTicker(time.Second); ; {
			select {
			case <-tick.C:
				p.look(y)
			case <-over:
				p.last = time.Since(y.from).Seconds()
				return
			}
		}
	})
	return p
}

func (p *played) look(y *yard) {
	y.mu.Lock()
	defer y.mu.Unlock()
	free, mem, files, disk := y.freeLocked()
	blocked := false
	for _, w := range y.waiters {
		blocked = blocked || w.CPU <= free && (fits(w.ask, true, mem, files, disk) || fits(w.ask, false, mem, files, disk))
	}
	for _, b := range y.boxes {
		if b.isStopped() {
			continue
		}
		p.given += float64(len(b.cores)) / 3600
		if b.cur != nil {
			p.used += float64(b.CPU) / 3600
		}
		blocked = blocked || len(b.queue) > 0 && b.cur == nil && !b.moving && b.CPU <= free
	}
	if blocked {
		p.idle += float64(free) / 3600
	}
}

func (y *yard) client(w *wish, late bool, rnd *rand.Rand) {
	time.Sleep(secs(w.At + .3*rnd.Float64()))
	from := time.Now()
	r := api.BoxRequest{RequestID: w.Name, CPU: w.CPU, MemMB: w.Mem, DiskGB: w.Disk, Files: w.Want, Image: "base", Agent: "x", Foreign: new(bool), LateCores: late}
	if w.Long {
		r.Keep, r.HoldS, r.Command = true, 12*3600, api.LongLived
	}
	var b *api.Box
	for {
		r.WaitedMS = time.Since(from).Milliseconds()
		var f *api.Fail
		if b, f = y.Reserve("desk", r); f == nil {
			break
		}
		if f.Code != "full" {
			y.Error(w.Name, f)
			return
		}
		time.Sleep(1600*time.Millisecond + time.Duration(rnd.IntN(1020))*time.Millisecond)
		if w.Until > 0 && time.Since(y.from) >= secs(w.Until) {
			y.Unwait(w.Name)
			return
		}
	}
	w.served = true
	if _, f := y.Wait(context.Background(), b.ID, 5*time.Second); f != nil {
		y.Error(w.Name, f)
		return
	}
	y.rt.mu.Lock()
	y.rt.want[b.ID] = w.CPU
	y.rt.mu.Unlock()
	alive := make(chan struct{})
	defer close(alive)
	go func() {
		for {
			select {
			case <-alive:
				return
			case <-time.After(30 * time.Second):
				_, _ = y.Renew(b.ID, 0)
			}
		}
	}()
	w.first = time.Since(from).Seconds() // for those without a command
	time.Sleep(secs(w.Fill))
	for i, c := range w.Cmds {
		time.Sleep(secs(c.Pause))
		name, asked := fmt.Sprint(w.Name, "#", i), time.Now()
		_, done := y.run(b.ID, name+" "+secs(c.Dur).String(), 10*time.Hour)
		if d := done(); d.Result != "ok" {
			y.Errorf("%s: %+v", name, d)
			return
		}
		if began := y.rt.start(name); i == 0 {
			w.first = began.Sub(from).Seconds() - w.Fill
		} else {
			w.next += began.Sub(asked).Seconds()
		}
	}
	if len(w.Cmds) == 0 {
		time.Sleep(max(0, secs(w.Life-w.Fill)))
	}
	time.Sleep(secs(w.Tail))
	y.Close(b.ID, "ok", "")
}

type waited []float64

func (w waited) at(p float64) float64 {
	if len(w) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(w))
	return s[min(len(s)-1, int(p*float64(len(s))))]
}

func (w waited) String() string {
	sum, over := 0., 0
	for _, x := range w {
		sum += x
		if x > 3 {
			over++
		}
	}
	return fmt.Sprintf("n %3d  sum %6.1f min  median %4.0f s  p95 %5.0f s  worst %5.0f s  over 3 s %3d", len(w), sum/60, w.at(.5), w.at(.95), w.at(1), over)
}

func (w waited) sum() (s float64) {
	for _, x := range w {
		s += x
	}
	return
}

// waits are told as the client of that night told them: nothing below three seconds.
func (p *played) waits(which func(*wish) (float64, bool)) (l waited) {
	for _, w := range p.Reqs {
		if x, ok := which(w); ok {
			if x < 3 {
				x = 0
			}
			l = append(l, x)
		}
	}
	return
}

func known(w *wish) (float64, bool) { return w.first, w.Night != nil }
func night(w *wish) (float64, bool) {
	if w.Night == nil {
		return 0, false
	}
	return *w.Night, true
}
func all(w *wish) (float64, bool)   { return w.first + w.next, len(w.Cmds) > 0 }
func big(w *wish) (float64, bool)   { return w.first + w.next, len(w.Cmds) > 0 && w.CPU >= 6 }
func small(w *wish) (float64, bool) { return w.first + w.next, len(w.Cmds) > 0 && w.CPU < 6 }

// Two tasks whose waits can be told without a computer.
func TestPlayedLoadWaitsAsItShould(t *testing.T) {
	path := t.TempDir() + "/load.json"
	// The first holds 10 of 17 cores: 1 s of files, 30 s of work, 3 s to be cleared away. The
	// second comes after 1 s and sends for 2 s. The third fits beside each of them.
	if err := os.WriteFile(path, []byte(`{"reqs":[
		{"r":"a","at":0,"cpu":10,"mem":1024,"disk":1,"fill":1,"cmds":[{"dur":30}],"tail":3},
		{"r":"b","at":1,"cpu":10,"mem":1024,"disk":1,"fill":2,"cmds":[{"dur":10},{"dur":1,"pause":4}],"long":true},
		{"r":"c","at":1,"cpu":7,"mem":1024,"disk":1,"fill":2,"cmds":[{"dur":5}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		late bool
		b    float64
	}{{false, 34 - 1}, {true, 31 - 1 - 2}} {
		p := play(t, path, c.late, 1, nil)
		if a, b, small := p.Reqs[0].first, p.Reqs[1].first, p.Reqs[2].first; a > .1 || small > .1 || b < c.b-.5 || b > c.b+3 || p.Reqs[1].next > .1 {
			t.Errorf("late %v: waited %.1f, %.1f instead of %.1f, and %.1f", c.late, a, b, c.b, small)
		}
	}
}

// TestNight plays the night of BERTH_NIGHT by the rules of BERTH_RULES, old or new.
// BERTH_EXTRA is "cores,memory", both in percent, for those who come when all is promised.
func TestNight(t *testing.T) {
	path := os.Getenv("BERTH_NIGHT")
	if path == "" {
		t.Skip("BERTH_NIGHT names no load")
	}
	late := os.Getenv("BERTH_RULES") != "old"
	change := func(a *Agent) {
		if s := os.Getenv("BERTH_EXTRA"); s != "" {
			if _, err := fmt.Sscanf(s, "%d,%d", &a.extraCores, &a.extraMem); err != nil {
				t.Fatal(err)
			}
		}
	}
	n, _ := strconv.Atoi(cmp.Or(os.Getenv("BERTH_TIMES"), "1"))
	ps := make([]*played, n)
	t.Run("play", func(t *testing.T) {
		for i := range ps {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				ps[i] = play(t, path, late, uint64(i), change)
			})
		}
	})
	if t.Failed() {
		return
	}
	// The one in the middle stands for all.
	slices.SortFunc(ps, func(a, b *played) int { return cmp.Compare(a.waits(all).sum(), b.waits(all).sum()) })
	p := ps[n/2]
	t.Logf("%d times, all: %.1f to %.1f min", n, ps[0].waits(all).sum()/60, ps[n-1].waits(all).sum()/60)
	t.Log("that night   ", p.waits(night))
	t.Log("the same here", p.waits(known))
	t.Log("all          ", p.waits(all))
	t.Log("  6 cores up ", p.waits(big))
	t.Log("  fewer      ", p.waits(small))
	served, extra := 0, 0.
	for _, g := range p.Ghosts {
		if g.served {
			served++
			extra += g.first
		}
	}
	t.Logf("those who left: %d of %d got room, waited %.1f min; %.1f core hours held, %.1f by commands; %.2f free beside somebody who had enough of them; over after %.0f s",
		served, len(p.Ghosts), extra/60, p.given, p.used, p.idle, p.last)
}
