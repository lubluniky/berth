package client

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// feed gives a load one number every 15 s for d and returns what is known at the end.
func feed(l *gpuLoad, at *int64, d time.Duration, pct func(i int) float64) *int {
	for i := range int(d / (15 * time.Second)) {
		*at += 15_000
		l.add(*at, pct(i))
	}
	return l.low()
}

func num(n *int) string {
	if n == nil {
		return "unknown"
	}
	return strconv.Itoa(*n)
}

func TestLowLoad(t *testing.T) {
	idle, full := func(int) float64 { return 0 }, func(int) float64 { return 95 }
	l, at := &gpuLoad{}, int64(1e12)
	step := func(what, want string, d time.Duration, pct func(int) float64) {
		t.Helper()
		if got := num(feed(l, &at, d, pct)); got != want {
			t.Errorf("%s: %s, want %s", what, got, want)
		}
	}
	step("three minutes are too few", "unknown", 3*time.Minute, idle)
	step("the first window counts from its start", "4", 2*time.Minute, idle)
	step("it goes on", "23", 19*time.Minute, idle)
	step("one short check in it", "29", 6*time.Minute, func(i int) float64 { return map[bool]float64{true: 90}[i == 7] })
	step("work", "0", 2*time.Minute, full)
	step("the load is still in the window", "0", 4*time.Minute, idle)
	step("a card that works in short bursts", "0", time.Hour, func(i int) float64 { return map[bool]float64{true: 95}[i%6 == 0] })
	step("work again", "0", 5*time.Minute, full)
	step("idle again", "20", 20*time.Minute, idle)
	at += 40_000
	step("one lost number is no hole", "21", 15*time.Second, idle)
	at += 10 * 60_000
	step("a hole is no idleness", "unknown", 15*time.Second, idle)
	step("nor does it join what was before", "5", 5*time.Minute, idle)
	at -= 3600_000
	step("a clock set back", "unknown", time.Minute, idle)
	step("still too few", "unknown", 2*time.Minute, idle)

	raw, _ := json.Marshal(l) // the second layer starts anew
	l = &gpuLoad{}
	_ = json.Unmarshal(raw, l)
	step("after a restart", "4", 2*time.Minute, idle)

	// 95 % for 15 s every two minutes is 12 % in the mean, so some windows are under the limit.
	// They must not add up to a warning.
	l, longest := &gpuLoad{}, 0
	for i := range 4 * 240 {
		at += 15_000
		l.add(at, map[bool]float64{true: 95}[i%8 == 0])
		if n := l.low(); n != nil {
			longest = max(longest, *n)
		}
	}
	if longest > gpuLowWarn/2 {
		t.Errorf("short bursts count as idle for %d min", longest)
	}

	pct := func(v ...float64) (c []api.GPUCard) {
		for _, x := range v {
			c = append(c, api.GPUCard{UtilPct: &x})
		}
		return c
	}
	if p, ok := busiest(pct(3, 80, 0)); !ok || p != 80 {
		t.Error("the busiest card counts", p, ok)
	}
	if _, ok := busiest(append(pct(3), api.GPUCard{})); ok {
		t.Error("a card that says nothing is taken for idle")
	}
	if _, ok := busiest(nil); ok {
		t.Error("no cards are taken for idle")
	}
}

// From the number of the card to the owner, through the real second layer.
func TestIdleCardIsTold(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	r, err := openRunpod()
	if err != nil {
		t.Fatal(err)
	}
	id := upGPU(t, cfg, "docs-x")
	set := func(s string) {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, p := range f.pods {
			p.Cards = s
		}
	}
	list := func() (g api.GPU, text string) {
		t.Helper()
		var js, people strings.Builder
		if err := GPUList(t.Context(), cfg, true, &js); err != nil {
			t.Fatal(err)
		}
		if err := GPUList(t.Context(), cfg, false, &people); err != nil {
			t.Fatal(err)
		}
		var l []api.GPU
		if json.Unmarshal([]byte(js.String()), &l) != nil || len(l) != 1 {
			t.Fatal(js.String())
		}
		return l[0], people.String()
	}
	low := func() []string {
		news, err := r.sweep(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return slices.DeleteFunc(codes(news), func(c string) bool { return c != "low_util" })
	}
	if g, s := list(); g.LowUtilMin != nil || !strings.Contains(s, "LOAD") {
		t.Errorf("nothing was measured: %s %s", num(g.LowUtilMin), s)
	}
	set("3, 1, 2, 3, 4, 5\n0, 1, 2, 3, 4, 5\n")
	meters := map[string]*gpuMeter{id: {}}
	past := func(d time.Duration) { // as if the card had been idle for d already
		m, at := meters[id], time.Now().Add(-d-20*time.Second).UnixMilli()
		m.Load = gpuLoad{}
		feed(&m.Load, &at, d, func(int) float64 { return 2 })
	}
	measure := func() {
		t.Helper()
		if err := r.measure(t.Context(), meters); err != nil {
			t.Fatal(err)
		}
	}
	past(20 * time.Minute)
	measure()
	if g, s := list(); num(g.LowUtilMin) != "20" || !strings.Contains(s, "3% 0%, low for 20 min") || g.CostPerHour != 0.25 {
		t.Errorf("%s %s", num(g.LowUtilMin), s)
	}
	if c := low(); len(c) > 0 {
		t.Error("told at 20 minutes, not after them")
	}
	past(23 * time.Minute)
	measure()
	if c := append(low(), low()...); len(c) != 1 {
		t.Errorf("told %d times in one round after another", len(c))
	}
	if j := journalText(); !strings.Contains(j, "$0.25 an hour") || !strings.Contains(j, "for 23 min") {
		t.Error(j)
	}
	g, s := list()
	js, _ := json.Marshal(g)
	t.Logf("berth gpu list:\n%s%s", s, js) // to look at, with -v
	has := func(l []api.GPUWarning) bool { return slices.Contains(codes(l), "low_util") }
	reply, err := cfg.gpuAsk(t.Context(), gpuRequest{Op: "list", Fresh: true}, nil)
	if err != nil || !has(reply.Warnings) || !has(Snapshot(t.Context(), cfg).GPUWarnings) {
		t.Error("the warning is missing in the list or in the status", err)
	}
	// Work and idleness in turns are no news either, and after an hour it is said again.
	set(busyCard)
	meters[id].Load = gpuLoad{}
	measure()
	low()
	set("0, 1, 2, 3, 4, 5\n")
	past(23 * time.Minute)
	measure()
	if len(low()) > 0 {
		t.Error("told again within the hour")
	}
	_ = withBook(func(b *gpuBook) error { b.Warned["low_util "+id] -= 3601_000; return nil })
	low() // drops what is older than an hour
	if c := append(low(), low()...); len(c) != 1 {
		t.Errorf("told %d times after an hour", len(c))
	}
	if p := book(t).pod(id); p == nil || p.Ended > 0 || len(f.deleted) > 0 {
		t.Error("a warning has deleted the machine")
	}
	meters[id].AtMS -= gpuMeterOld.Milliseconds()
	raw, _ := json.Marshal(meters)
	_ = os.WriteFile(gpuMeterPath(), raw, 0o600)
	if g, _ := list(); g.LowUtilMin != nil {
		t.Error("old numbers are told as new")
	}
}

// TestRecordedLoad replays a real record: "2006/01/02 15:04:05.000, load, …" in UTC a line. The
// record is not here: BERTH_GPU_RECORD names it, BERTH_GPU_SPARSE=1 is for one number a minute.
func TestRecordedLoad(t *testing.T) {
	p := os.Getenv("BERTH_GPU_RECORD")
	if p == "" {
		t.Skip("no record given")
	}
	if os.Getenv("BERTH_GPU_SPARSE") != "" {
		c, h := gpuLowCount, gpuLowHole
		gpuLowCount, gpuLowHole = 4, 150*time.Second
		defer func() { gpuLowCount, gpuLowHole = c, h }()
	}
	f, err := os.Open(filepath.Clean(p))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	l, n, sum, was, longest := &gpuLoad{}, 0, 0.0, "", 0
	told := time.Time{}
	for s := bufio.NewScanner(f); s.Scan(); {
		c := strings.Split(s.Text(), ",")
		at, err := time.Parse("2006/01/02 15:04:05.000", strings.TrimSpace(c[0]))
		if err != nil || len(c) < 2 {
			continue
		}
		pct, _ := strconv.ParseFloat(strings.TrimSpace(c[1]), 64)
		l.add(at.UnixMilli(), pct)
		n, sum = n+1, sum+pct
		low, state := l.low(), "unknown"
		if low != nil {
			state = map[bool]string{true: "low", false: "works"}[*low > 0]
			longest = max(longest, *low)
			if *low > gpuLowWarn && at.Sub(told) >= time.Hour {
				told = at
				fmt.Printf("%s  WARNING, low for %d min\n", at.Local().Format("15:04:05"), *low)
			}
		}
		if state != was {
			fmt.Printf("%s  %s\n", at.Local().Format("15:04:05"), state)
			was = state
		}
	}
	fmt.Printf("%d numbers, mean %.1f %%, longest idleness %d min\n", n, sum/float64(max(n, 1)), longest)
}

// A card that stops telling its load is not measured: neither the old minutes nor a 0 stay.
func TestSilentCardIsNotIdle(t *testing.T) {
	const one, silent = "2, 1, 2, 3, 4, 5\n", "[N/A], 1, 2, 3, 4, 5\n"
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	r, err := openRunpod()
	if err != nil {
		t.Fatal(err)
	}
	id := upGPU(t, cfg, "docs-x")
	for name, c := range map[string]struct {
		before, after string
		load          float64
		want          string
	}{
		"one card, idle":   {one, silent, 2, "23"},
		"one card, busy":   {one, silent, 90, "0"},
		"one of two, idle": {one + one, one + silent, 2, "23"},
		"one of two, busy": {one + one, silent + one, 90, "0"},
	} {
		_ = withBook(func(b *gpuBook) error { clear(b.Warned); return nil })
		meters := map[string]*gpuMeter{id: {}}
		at := time.Now().Add(-23*time.Minute - 20*time.Second).UnixMilli()
		feed(&meters[id].Load, &at, 23*time.Minute, func(int) float64 { return c.load })
		see := func(cards string) (string, bool) {
			t.Helper()
			f.mu.Lock()
			for _, p := range f.pods {
				p.Cards = cards
			}
			f.mu.Unlock()
			if err := r.measure(t.Context(), meters); err != nil {
				t.Fatal(err)
			}
			l := withCards([]api.GPU{{ID: id}})
			if len(l[0].Cards) == 0 {
				t.Fatalf("%s: the cards are not seen", name)
			}
			news, err := r.sweep(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			return num(l[0].LowUtilMin), slices.Contains(codes(news), "low_util")
		}
		if got, _ := see(c.before); got != c.want {
			t.Errorf("%s: %s min before, want %s", name, got, c.want)
		}
		_ = withBook(func(b *gpuBook) error { clear(b.Warned); return nil }) // as if an hour had passed
		if got, told := see(c.after); got != "unknown" || told {
			t.Errorf("%s: not measured, but %s min and a warning: %v", name, got, told)
		}
		if got, told := see(c.before); got != "unknown" || told {
			t.Errorf("%s: measured again, the count must start anew: %s min and a warning: %v", name, got, told)
		}
	}
}
