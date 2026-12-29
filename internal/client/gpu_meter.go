package client

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// The numbers of the cards for the map: load, memory, heat, power. They are only to be looked
// at. They live in a file of their own, never in the book, so nothing that decides whether a
// machine works or must go can see them, and a question that fails says nothing about it.

const (
	gpuMeterRest = 5 * time.Minute // after two failures, and when few requests are left
	gpuMeterOld  = 2 * time.Minute // older numbers are not told
)

var gpuMeterEvery = 15 * time.Second

// gpuMeterAsk runs through Runpod's exec. Not through ssh: the guard takes a login for work. The
// shell becomes nvidia-smi, which the guard passes over whatever it costs; a parent such as
// timeout(1) would be counted. Runpod ends it after its time, and one that hangs is not asked again soon.
const gpuMeterAsk = `command -v nvidia-smi >/dev/null || exit 0
exec nvidia-smi --query-gpu=utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw,power.limit --format=csv,noheader,nounits`

type gpuMeter struct {
	AtMS  int64         `json:"at_ms"`
	Cards []api.GPUCard `json:"cards"`
	Load  gpuLoad       `json:"load"`

	fails int
	next  time.Time
}

func gpuMeterPath() string { return filepath.Join(gpuDir(), "meters.json") }

// parseCards reads one line for a card. What a card does not tell, "[N/A]", stays nil.
func parseCards(out string) (l []api.GPUCard) {
	for line := range strings.Lines(out) {
		f := strings.Split(line, ",")
		if len(f) != 6 || len(l) == 64 {
			continue
		}
		n := func(i int, most float64) *float64 {
			v, err := strconv.ParseFloat(strings.TrimSpace(f[i]), 64)
			if err != nil || math.IsNaN(v) || v < 0 || v > most {
				return nil
			}
			return &v
		}
		c := api.GPUCard{UtilPct: n(0, 100), MemUsedMB: n(1, 1e8), MemTotalMB: n(2, 1e8), TempC: n(3, 1000), PowerW: n(4, 1e5), PowerLimitW: n(5, 1e5)}
		if c != (api.GPUCard{}) {
			l = append(l, c)
		}
	}
	return l
}

// measurable leaves alone a machine whose guard is silent: then Runpod's own numbers decide
// about it, and those would see our question.
func (p *gpuPod) measurable() bool {
	return p.Ended == 0 && p.Pod != "" && p.Deadline == 0 && p.Missing == 0 && p.Status == "RUNNING" && !p.silent()
}

// measure asks every machine that is due and writes the numbers down.
func (r *runpod) measure(ctx context.Context, meters map[string]*gpuMeter) error {
	b, err := readBook()
	if err != nil {
		return err
	}
	keep := map[string]*gpuMeter{}
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for _, p := range b.live() {
		m := meters[p.ID]
		if m == nil {
			m = &gpuMeter{}
		}
		keep[p.ID] = m
		if !p.measurable() || time.Now().Before(m.next) {
			continue
		}
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			out, err := r.exec(ctx, p.Pod, gpuMeterAsk)
			cards := parseCards(out)
			if err == nil && len(cards) > 0 {
				*m = gpuMeter{AtMS: time.Now().UnixMilli(), Cards: cards, Load: m.Load}
				if pct, ok := busiest(cards); ok {
					m.Load.add(m.AtMS, pct)
				} else { // not measured is not idle: the count starts anew
					m.Load = gpuLoad{}
				}
				return
			}
			if m.fails++; m.fails >= 2 { // no nvidia-smi there, or it hangs
				m.next = time.Now().Add(gpuMeterRest)
			}
		})
	}
	wg.Wait()
	clear(meters)
	for id, m := range keep {
		meters[id] = m
	}
	raw, err := json.Marshal(meters)
	if err != nil {
		return err
	}
	_, err = agent.WriteFileAtomic(gpuMeterPath(), raw, 0o600)
	return err
}

// keepMeasuring belongs to the second layer, of which there is one, so nobody asks twice.
func keepMeasuring(ctx context.Context) {
	meters, last := readMeters(), ""
	for {
		pause := gpuMeterEvery
		r, err := openRunpod()
		if err == nil {
			if err = r.measure(ctx, meters); r.low.Load() { // the rest is for deleting machines
				pause = gpuMeterRest
			}
		}
		if err != nil && ctx.Err() == nil && fmt.Sprint(err) != last {
			last = fmt.Sprint(err)
			journal("the numbers of the cards: %s", last)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}

// withCards adds the numbers of the cards to the machines, as far as they are young.
func withCards(l []api.GPU) []api.GPU {
	if len(l) == 0 {
		return l
	}
	meters := readMeters()
	now := time.Now().UnixMilli()
	for i := range l {
		if m := meters[l[i].ID]; m != nil && now-m.AtMS < gpuMeterOld.Milliseconds() {
			l[i].Cards, l[i].CardsMS, l[i].LowUtilMin = m.Cards, m.AtMS, m.Load.low()
		}
	}
	return l
}
