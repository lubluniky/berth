package agent

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// The book is what a server remembers of its work: every command and box, and once a minute
// what was booked and who waited. history.jsonl holds the latest commands only.
const (
	bookEvery = time.Minute
	bookDays  = 14
	bookMax   = 64 << 20 // bytes in all files
	bookPart  = 8 << 20  // in one of them: the oldest go one by one
	bookAhead = 4096     // lines that may wait for the disk
)

// Lines are handed over under the agent's lock, which keeps them in order, and written by one
// goroutine: a disk that hangs must not hold up a booking or a renewal.
type book struct {
	lines chan entry
	lost  atomic.Int64  // lines that found no place in the queue
	over  chan struct{} // closed when nobody writes any more

	pastMu sync.Mutex // never held while the disk is at work
	past   []pastRun  // for the advice, the oldest first
	hints  []pastRun  // for the hint at the end of a command

	looked time.Time // only for minute: when the load was last looked at,
	quiet  string    // the state in which the server was empty then, or "",
	told   told      // and how far the lines tell of the load

	// Only for who writes.
	dir   string
	name  string // of the file written last
	size  int64
	torn  bool // its last line has no end
	swept string
	said  string
}

type entry struct {
	api.Record               // without Kind: only look for files that are too old
	done       chan struct{} // closed when all before it is written
	last       bool          // write nothing after it
}

func dayOf(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.DateOnly) }

// openBook takes up the book, and into it the commands of history.jsonl that it lacks: an
// older agent wrote only there, and is about to be followed by one that shortens the file.
func openBook(dir, history string, now time.Time) *book {
	k := &book{dir: dir, lines: make(chan entry, bookAhead), over: make(chan struct{})}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		k.complain(err)
	}
	k.sweep(now.UnixMilli())
	seen := map[string]bool{}
	for _, f := range k.files() {
		_ = eachLine(filepath.Join(dir, f.name), f.size, func(l []byte) error {
			var r api.Record
			if bytes.Contains(l[:min(len(l), 80)], []byte(`"kind":"`+api.RecordDone+`"`)) && json.Unmarshal(l, &r) == nil && r.Done != nil {
				seen[r.Done.ID] = true
				k.remember(r.Done)
			}
			return nil
		})
	}
	oldest := now.AddDate(0, 0, -bookDays).UnixMilli()
	_ = eachLine(history, 1<<40, func(l []byte) error {
		var d api.Done
		if json.Unmarshal(l, &d) == nil && d.ID != "" && !seen[d.ID] && d.FinishedMS > oldest {
			k.write(doneRecord(d))
			k.remember(&d)
		}
		return nil
	})
	return k
}

func (k *book) run() {
	defer close(k.over)
	for e := range k.lines {
		switch {
		case e.Kind != "":
			k.write(e.Record)
		case e.TimeMS != 0 && dayOf(e.TimeMS) != k.swept:
			k.sweep(e.TimeMS)
		}
		if n := k.lost.Swap(0); n > 0 {
			log.Printf("the record of the work: the disk is too slow, %d lines are lost", n)
		}
		if e.done != nil {
			close(e.done)
		}
		if e.last {
			return
		}
	}
}

// add hands a line over and never waits.
func (k *book) add(r api.Record) {
	select {
	case k.lines <- entry{Record: r}:
	default:
		k.lost.Add(1)
	}
}

// flush waits until all that was handed over is written. Never call it with a lock held.
func (k *book) flush(last bool) {
	e := entry{done: make(chan struct{}), last: last}
	select {
	case k.lines <- e:
	case <-k.over:
		return
	}
	select {
	case <-e.done:
	case <-k.over:
	}
}

// eachLine calls f for every whole line among the first size bytes of a file.
func eachLine(path string, size int64, f func([]byte) error) error {
	h, err := os.Open(path)
	if err != nil {
		return err
	}
	defer h.Close()
	br := bufio.NewReaderSize(io.LimitReader(h, size), 64<<10)
	for {
		l, err := br.ReadBytes('\n')
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := f(l); err != nil {
			return err
		}
	}
}

type bookFile struct {
	name string // 2026-12-27-001.jsonl
	size int64
}

func (k *book) files() (l []bookFile) {
	ents, _ := os.ReadDir(k.dir) // sorted by name, and so by time
	for _, e := range ents {
		if _, err := time.Parse(time.DateOnly, e.Name()[:min(len(e.Name()), 10)]); err != nil || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		if fi, err := e.Info(); err == nil {
			l = append(l, bookFile{e.Name(), fi.Size()})
		}
	}
	return
}

// sweep drops what is too old, then the oldest of what is too much.
func (k *book) sweep(ms int64) {
	k.swept = dayOf(ms)
	oldest, total := dayOf(time.UnixMilli(ms).AddDate(0, 0, -bookDays).UnixMilli()), int64(0)
	l := k.files()
	for _, f := range l {
		total += f.size
	}
	for _, f := range l {
		if f.name != k.name && (f.name[:10] < oldest || total > bookMax) {
			if err := os.Remove(filepath.Join(k.dir, f.name)); err != nil {
				k.complain(err)
				continue
			}
			total -= f.size
		}
	}
}

// turn finds the file for a day: its last one, or the next when that is full.
func (k *book) turn(day string) {
	n, last := 1, bookFile{}
	for _, f := range k.files() {
		if strings.HasPrefix(f.name, day+"-") {
			last = f
			n, _ = strconv.Atoi(strings.TrimSuffix(f.name[11:], ".jsonl"))
		}
	}
	if last.size >= bookPart {
		n, last = n+1, bookFile{}
	}
	k.name, k.size, k.torn = fmt.Sprintf("%s-%03d.jsonl", day, n), last.size, false
	if last.size > 0 { // a crash may have cut its last line
		if h, err := os.Open(filepath.Join(k.dir, k.name)); err == nil {
			var b [1]byte
			_, err = h.ReadAt(b[:], last.size-1)
			k.torn = err != nil || b[0] != '\n'
			h.Close()
		}
	}
}

// write puts one line at the end of the day's file and leaves it to the kernel when that goes
// to the disk: what a power cut takes is the last seconds of a record, never a result.
func (k *book) write(r api.Record) {
	b, err := json.Marshal(r)
	if err != nil {
		k.complain(err)
		return
	}
	day := dayOf(r.TimeMS)
	if !strings.HasPrefix(k.name, day) || k.size >= bookPart {
		k.turn(day)
		k.sweep(r.TimeMS)
	}
	if k.torn {
		b = append([]byte{'\n'}, b...)
	}
	f, err := os.OpenFile(filepath.Join(k.dir, k.name), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err == nil {
		var n int
		n, err = f.Write(append(b, '\n'))
		k.size, k.torn = k.size+int64(n), n > 0 && err != nil || n == 0 && k.torn
		err = errors.Join(err, f.Close())
	}
	k.complain(err)
}

func (k *book) complain(err error) {
	s := ""
	if err != nil {
		s = err.Error()
	}
	if s != "" && s != k.said {
		log.Printf("the record of the work: %s", s)
	}
	k.said = s
}

// The live exit, a later fetch and status all expose the same fields.
func hideRecordFields(d *api.Done) {
	d.Pattern, d.Advice = "", nil
	d.CoreRule, d.TimeoutS = "", 0
}

func doneRecord(d api.Done) api.Record {
	d.Hint = ""
	return api.Record{TimeMS: d.FinishedMS, Kind: api.RecordDone, Machine: d.Machine, Done: &d}
}

// done writes a command down that has ended.
func (k *book) done(d api.Done) {
	k.add(doneRecord(d))
	k.remember(&d)
}

// minute writes down once a minute what is booked, what is used and who waits. A server
// without tasks and queue says so once and is then silent until that changes.
func (a *Agent) minute() {
	now, k := a.Now(), a.book
	if now.Sub(k.looked) < bookEvery && !now.Before(k.looked) {
		return
	}
	k.looked = now
	k.add(api.Record{TimeMS: now.UnixMilli()}) // an idle server also drops old files
	m := a.Host.Stats()
	a.mu.Lock()
	cores, _ := a.coresLeftLocked(now)
	budget, _, disk := a.spaceLocked()
	mem := budget.free()
	c := a.Cfg
	l := &api.Load{State: "online", CPULimit: c.CPU, CPUReserved: a.busyLocked(cores), CPUUsed: m.CPUUsed, MemLimitMB: c.MemMB, MemReserved: min(c.MemMB, c.MemMB-mem), MemUsedMB: m.MemUsedMB,
		DiskLimitGB: c.TaskDiskGB(), DiskReserved: c.TaskDiskGB() - disk, Boxes: []api.LoadBox{}, Queue: []api.LoadWaiter{}}
	if a.strain != "" {
		l.State = "pressured"
	}
	if a.persist.Drain {
		l.State = "draining"
	}
	for _, b := range a.boxes {
		if !b.isStopped() {
			ordinary, f := b.bookedMB()
			l.Boxes = append(l.Boxes, api.LoadBox{MemRequestMB: b.spec.MemMB, MemBookedMB: b.chargeMB(budget.enabled, ordinary, f), ID: b.ID, RequestID: b.reqID, Agent: b.Agent, Project: b.Project, State: b.State, Keep: b.Keep, CPU: b.CPU, MemoryGrowth: b.MemoryGrowth, MemMB: b.spec.limitMB(), DiskGB: b.DiskGB, Files: b.Files,
				CPUUsed: b.CPUUsed, CPUSeconds: max(b.tally.cpu, b.usage.CPUSeconds), MemUsedMB: b.MemUsedMB, CreatedMS: b.CreatedMS, StartedMS: b.StartedMS, Way: b.way()})
		}
	}
	a.silentLocked(now)
	for _, w := range a.waiters {
		l.Queue = append(l.Queue, api.LoadWaiter{RequestID: w.RequestID, Agent: w.Agent, Client: w.Client, Project: w.Project, CPU: w.CPU, MemMB: w.MemMB, DiskGB: w.diskGB, SinceMS: w.SinceMS, For: w.lacks,
			Way: api.Way{Urgent: w.ask.Urgent, Front: w.front, OwnCores: w.ask.OwnCores, HoldCores: w.ask.HoldCores}})
	}
	for _, w := range a.waitingLocked() {
		way := a.boxes[w.Box].way()
		for _, e := range a.boxes[w.Box].queue {
			if e.id == w.RequestID {
				way = e.way()
			}
		}
		l.Queue = append(l.Queue, api.LoadWaiter{RequestID: w.RequestID, Box: w.Box, Agent: w.Agent, Client: w.Client, Project: w.Project, CPU: w.CPU, MemMB: w.MemMB, DiskGB: a.boxes[w.Box].DiskGB, SinceMS: w.SinceMS, For: []string{api.WaitCores}, Way: way})
	}
	a.mu.Unlock()
	slices.SortFunc(l.Boxes, func(a, b api.LoadBox) int { return int(a.CreatedMS - b.CreatedMS) })
	slices.SortFunc(l.Queue, func(a, b api.LoadWaiter) int { return int(a.SinceMS - b.SinceMS) })
	quiet := ""
	if len(l.Boxes)+len(l.Queue) == 0 {
		quiet = l.State
	}
	if quiet == "" || quiet != k.quiet {
		if !a.trackOff() {
			l.Track, k.told = a.rec.lately(c.Name, k.told)
		}
		k.add(api.Record{TimeMS: now.UnixMilli(), Kind: api.RecordLoad, Machine: c.Name, Load: l})
	}
	k.quiet = quiet
}

// trackOff looks for a file that keeps the load of the cores out of the book, without a restart.
func (a *Agent) trackOff() bool {
	_, err := os.Lstat(filepath.Join(a.Dir, "track-off"))
	return err == nil
}

// lineTime reads the moment that every line starts with.
func lineTime(l []byte) (int64, bool) {
	s, ok := bytes.CutPrefix(l, []byte(`{"time_ms":`))
	n := bytes.IndexByte(s, ',')
	if !ok || n < 1 {
		return 0, false
	}
	ms, err := strconv.ParseInt(string(s[:n]), 10, 64)
	return ms, err == nil
}

// copySince writes the lines from that moment on. Work goes on meanwhile: what is written
// after the start is left out.
func (k *book) copySince(w io.Writer, since int64) error {
	for _, f := range k.files() {
		if f.name[:10] < dayOf(since) {
			continue
		}
		err := eachLine(filepath.Join(k.dir, f.name), f.size, func(l []byte) error {
			if ms, ok := lineTime(l); !ok || ms < since || !json.Valid(l) {
				return nil // before that moment, or cut by a crash
			}
			_, err := w.Write(l)
			return err
		})
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (a *Agent) hRecord(w http.ResponseWriter, r *http.Request) error {
	since, err := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	if err != nil || since < 0 {
		return api.Failf("bad-request", "since is a moment in milliseconds")
	}
	a.book.flush(false)
	out := bufio.NewWriterSize(w, 64<<10)
	mine, err := a.recordTo(a.callerOf(r), out, since)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	if err := errors.Join(a.book.copySince(mine, since), out.Flush()); err != nil {
		log.Printf("sending the record: %v", err)
		panic(http.ErrAbortHandler) // the client must not take a part for the whole
	}
	return nil
}
