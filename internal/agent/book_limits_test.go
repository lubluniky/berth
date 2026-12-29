package agent

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// The first start of this version finds more in the old file than it will leave there.
func TestBookTakesUpTheOldHistory(t *testing.T) {
	a, _, _ := setup(t, newRT())
	now := time.Now()
	var b strings.Builder
	for i := range 700 { // two of them a month old, as an older agent wrote them
		at := now.Add(time.Duration(i-700) * time.Minute)
		if i < 2 {
			at = now.AddDate(0, -1, 0)
		}
		fmt.Fprintf(&b, `{"id":"t-%06d","machine":"t","project":"p","command":"c","result":"ok","cpu":4,"mem_mb":8192,"mem_peak_mb":900,"cpu_seconds":3,"finished_ms":%d,"duration_ms":2000}`+"\n", i, at.UnixMilli())
	}
	if err := os.WriteFile(a.historyPath(), []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	os.RemoveAll(filepath.Join(a.Dir, "record"))
	for range 2 {
		n, w := again(t, a)
		if got := len(kinds(w.record(0), "done")); got != 698 {
			t.Fatalf("%d old commands", got)
		}
		if h := n.book.hint(&api.Done{Project: "p", Command: "c", CPU: 4, Result: "ok"}, 8192); h != "" {
			t.Errorf("nobody knows where the old runs were, yet: %q", h)
		}
	}
}

func TestBookKeepsWithinItsLimits(t *testing.T) {
	dir := t.TempDir()
	day := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	k := openBook(dir, "", day)
	at := func(d int) api.Record {
		return api.Record{TimeMS: day.AddDate(0, 0, d).UnixMilli(), Kind: api.RecordLoad}
	}
	for d := range 20 {
		k.write(at(d))
	}
	l := k.files()
	if len(l) != bookDays+1 || l[0].name != "2026-12-06-001.jsonl" {
		t.Fatalf("%d days are left, from %s", len(l), l[0].name)
	}
	// A crash cut the last line, and the next one must not be lost with it.
	last := filepath.Join(dir, l[len(l)-1].name)
	h, _ := os.OpenFile(last, os.O_APPEND|os.O_WRONLY, 0)
	_, _ = h.WriteString(`{"time_ms":17`)
	h.Close()
	k = openBook(dir, "", day.AddDate(0, 0, 19))
	k.write(at(19))
	var out bytes.Buffer
	if err := k.copySince(&out, at(19).TimeMS); err != nil || strings.Count(out.String(), "\n") != 2 {
		t.Fatalf("%v %q", err, out.String())
	}
	// Ten full files of one day: the oldest go, the one in use stays.
	for i := 2; i <= 11; i++ {
		p := filepath.Join(dir, fmt.Sprintf("2026-12-20-%03d.jsonl", i))
		if err := os.WriteFile(p, []byte("\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(p, bookPart); err != nil {
			t.Fatal(err)
		}
	}
	k = openBook(dir, "", day.AddDate(0, 0, 19))
	k.write(at(19))
	var total int64
	l = k.files()
	for _, f := range l {
		total += f.size
	}
	if total > bookMax+bookPart || l[len(l)-1].name != "2026-12-20-012.jsonl" || l[0].name < "2026-12-20-004" {
		t.Errorf("%d MB in %v", total>>20, l)
	}
}

// An idle server must not notice this: one look a minute, and no line.
func BenchmarkMinuteOfAnEmptyServer(b *testing.B) {
	a, err := New(&Config{Name: "t", Class: "guest", CPU: 4, MemMB: 16384, DiskGB: 200, Port: 7733}, newRT(), &fakeHost{}, b.TempDir(), b.TempDir(), []int{0, 1, 2, 3})
	if err != nil {
		b.Fatal(err)
	}
	c := &clock{t: time.Now()}
	a.Now = c.now
	for b.Loop() {
		c.add(time.Minute)
		a.minute()
	}
}

// A disk that is too slow for good costs lines, not memory and not time.
func TestBookDropsWhatItCannotHold(t *testing.T) {
	k := openBook(t.TempDir(), "", time.Now())
	for range bookAhead + 5 {
		k.add(api.Record{TimeMS: time.Now().UnixMilli(), Kind: api.RecordLoad})
	}
	if n := k.lost.Load(); n != 5 {
		t.Errorf("%d lines lost", n)
	}
	go k.run()
	k.flush(true)
	k.flush(false) // after the end it does not wait for ever
	var out bytes.Buffer
	if _ = k.copySince(&out, 0); strings.Count(out.String(), "\n") != bookAhead {
		t.Error("not all is written")
	}
}
