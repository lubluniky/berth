package client

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const busyCard = "97, 11481, 97887, 64, 412.50, 600.00\n"

func TestParseCards(t *testing.T) {
	l := parseCards(busyCard + "[N/A], 5, 100, nan, -1, [Not Supported]\nFailed to initialize NVML\n[N/A],[N/A],[N/A],[N/A],[N/A],[N/A]\n101, 1, 2, 3, 4, 5\n")
	b, _ := json.Marshal(l)
	if string(b) != `[{"util_pct":97,"mem_used_mb":11481,"mem_total_mb":97887,"temp_c":64,"power_w":412.5,"power_limit_w":600},{"mem_used_mb":5,"mem_total_mb":100},{"mem_used_mb":1,"mem_total_mb":2,"temp_c":3,"power_w":4,"power_limit_w":5}]` {
		t.Errorf("%s", b)
	}
}

// Whatever the cards say to the map, a machine without work goes at its time.
func TestGPUMeterIsNoWork(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	r, err := openRunpod()
	if err != nil {
		t.Fatal(err)
	}
	id := upGPU(t, cfg, "docs-x")
	edit(t, id, func(p *gpuPod) { p.Created -= 1e7; p.Work -= 1e7 })
	pod := func() (p *fakePod) {
		for _, p = range f.pods {
		}
		return p
	}
	f.mu.Lock()
	pod().Cards, pod().Idle = busyCard, 1700
	f.mu.Unlock()
	if err := r.look(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	before, _ := json.Marshal(book(t).pod(id))
	end := book(t).pod(id).expires()
	meters := map[string]*gpuMeter{}
	for range 20 {
		if err := r.measure(t.Context(), meters); err != nil {
			t.Fatal(err)
		}
	}
	if after, _ := json.Marshal(book(t).pod(id)); string(after) != string(before) {
		t.Errorf("looking has changed the book:\n%s\n%s", before, after)
	}
	l, _ := gpuGlance(t.Context(), cfg, time.Second)
	if len(l) != 1 || len(l[0].Cards) != 1 || *l[0].Cards[0].UtilPct != 97 || l[0].State != "idle" || l[0].ExpiresMS != end {
		t.Errorf("%+v, want the end at %d", l, end)
	}
	// Its half hour is over, the guard has not ended it, and the map still sees a busy card.
	f.mu.Lock()
	pod().Idle += 190
	f.mu.Unlock()
	edit(t, id, func(p *gpuPod) { p.Work -= 190_000 })
	if err := r.measure(t.Context(), meters); err != nil {
		t.Fatal(err)
	}
	if _, err := r.sweep(t.Context()); err != nil {
		t.Error(err)
	}
	if len(f.deleted) != 1 {
		t.Error("the numbers for the map have kept a machine alive")
	}
	if err := r.measure(t.Context(), meters); err != nil || len(meters) != 0 {
		t.Error("the numbers of a machine that is gone stay", err, meters)
	}
}

func TestGPUMeterFails(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	r, err := openRunpod()
	if err != nil {
		t.Fatal(err)
	}
	id := upGPU(t, cfg, "docs-x")
	set := func(s string) {
		for _, p := range f.pods {
			p.Cards = s
		}
	}
	meters := map[string]*gpuMeter{}
	ask := func() int {
		n := f.count("POST /pods/")
		if err := r.measure(t.Context(), meters); err != nil {
			t.Fatal(err)
		}
		return f.count("POST /pods/") - n
	}
	set("hang")
	if ask()+ask()+ask() != 2 {
		t.Error("a machine that does not answer is asked on and on")
	}
	raw, _ := json.Marshal(withCards(book(t).views()))
	if strings.Contains(string(raw), "cards") || book(t).pod(id).silent() {
		t.Errorf("%s", raw)
	}
	set(busyCard)
	meters[id].next = time.Time{}
	if ask() != 1 || len(withCards(book(t).views())[0].Cards) != 1 {
		t.Error("no numbers after a failure")
	}
	// Runpod's own numbers decide about a machine with a silent guard: nothing may disturb them.
	edit(t, id, func(p *gpuPod) { p.Guard -= 1e6 })
	if ask() != 0 {
		t.Error("a machine without a guard was asked")
	}
	edit(t, id, func(p *gpuPod) { p.Guard += 1e6 })
	meters[id].AtMS -= gpuMeterOld.Milliseconds()
	set("")
	ask()
	if l := withCards(book(t).views()); l[0].Cards != nil {
		t.Error("old numbers are told as new")
	}
}
