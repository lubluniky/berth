package client

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A card that is paid for and does nothing. One number of nvidia-smi says little: a card that
// is used for a check every few minutes shows 0 % and 90 % in turns. So the mean of
// five minutes counts, of the busiest card in the machine.

const (
	gpuLowPct    = 10.0
	gpuLowWarn   = 20 // minutes
	gpuLowWindow = 5 * time.Minute
)

// What makes five minutes known: enough numbers, and no long hole between them. Holes are no
// idleness, so the count starts anew after one.
var (
	gpuLowCount = 10
	gpuLowHole  = time.Minute
)

type gpuSample struct {
	AtMS int64   `json:"at_ms"`
	Pct  float64 `json:"pct"`
}

// gpuLoad is what is remembered of the load of a machine. It is kept with the numbers of the
// cards, so it survives a restart of the second layer.
type gpuLoad struct {
	Recent []gpuSample `json:"recent,omitempty"` // of the last window
	Known  bool        `json:"known,omitempty"`  // the last window has enough numbers
	LowMS  int64       `json:"low_ms,omitempty"` // the first number of the first window of the present idleness
}

// busiest is the load of the card that works most, if every card tells its own.
func busiest(cards []api.GPUCard) (pct float64, ok bool) {
	for _, c := range cards {
		if c.UtilPct == nil {
			return 0, false
		}
		pct = max(pct, *c.UtilPct)
	}
	return pct, len(cards) > 0
}

// add takes one more number and judges the window that ends with it.
func (l *gpuLoad) add(at int64, pct float64) {
	if n := len(l.Recent); n > 0 && at <= l.Recent[n-1].AtMS { // the clock was set back
		l.Recent, l.LowMS = nil, 0
	}
	from := at - gpuLowWindow.Milliseconds()
	l.Recent = append(slices.DeleteFunc(l.Recent, func(s gpuSample) bool { return s.AtMS <= from }), gpuSample{at, pct})
	sum, last := 0.0, from
	l.Known = len(l.Recent) >= gpuLowCount
	for _, s := range l.Recent {
		sum += s.Pct
		l.Known = l.Known && s.AtMS-last <= gpuLowHole.Milliseconds()
		last = s.AtMS
	}
	switch {
	case !l.Known || sum/float64(len(l.Recent)) >= gpuLowPct:
		l.LowMS = 0
	case l.LowMS == 0:
		l.LowMS = l.Recent[0].AtMS // not from: nobody measured before the first number
	}
}

// low is for how many minutes in a row the mean has been low, up to the last number. nil: not
// known.
func (l *gpuLoad) low() *int {
	if !l.Known || len(l.Recent) == 0 {
		return nil
	}
	n := 0
	if l.LowMS > 0 {
		n = int((l.Recent[len(l.Recent)-1].AtMS - l.LowMS) / 60_000)
	}
	return &n
}

func readMeters() map[string]*gpuMeter {
	m := map[string]*gpuMeter{}
	raw, err := os.ReadFile(gpuMeterPath())
	if err != nil || json.Unmarshal(raw, &m) != nil {
		return map[string]*gpuMeter{}
	}
	for id, x := range m {
		if x == nil {
			delete(m, id)
		}
	}
	return m
}

// idleCards finds the machines whose cards have cost money for nothing.
func idleCards(live []*gpuPod, now int64) (l []api.GPUWarning) {
	var g []api.GPU
	for _, p := range live {
		g = append(g, p.view(now))
	}
	for _, g := range withCards(g) {
		if g.LowUtilMin == nil || *g.LowUtilMin <= gpuLowWarn {
			continue
		}
		l = append(l, api.GPUWarning{Code: "low_util", GPU: g.ID, Text: plain(fmt.Sprintf(
			"%s of %s@%s, %d × %s, costs $%.2f an hour, and its card has been less than %.0f%% busy for %d min: delete it if it is not needed, or take a cheaper one",
			g.ID, g.Agent, g.Client, g.Count, g.Type, g.CostPerHour, gpuLowPct, *g.LowUtilMin))})
	}
	return l
}

// loadText is the load of the cards for people.
func loadText(g api.GPU) string {
	var s []string
	for _, c := range g.Cards {
		if c.UtilPct == nil {
			s = append(s, "?")
			continue
		}
		s = append(s, fmt.Sprintf("%.0f%%", *c.UtilPct))
	}
	t := strings.Join(s, " ")
	if t == "" {
		return "-"
	}
	if g.LowUtilMin != nil && *g.LowUtilMin > 0 {
		t += fmt.Sprintf(", low for %d min", *g.LowUtilMin)
	}
	return t
}
