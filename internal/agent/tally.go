package agent

import (
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// tally is what a box went through before a command. all is about the whole life of the box,
// next about what came after its latest command.
type tally struct {
	all, next api.Waited
	cpu       float64
	freed     time.Time
}

// lacks says what a request wants and does not get. Nothing means that there is room, but it
// is kept for somebody who has waited longer.
func (a *Agent) lacks(r *api.BoxRequest, cores, mem, files, disk int) (l []string) {
	const plenty = 1 << 40
	room := func(mem, files, disk int) bool {
		return a.fitsMemoryLocked(r, mem, files, disk) || fits(r, false, mem, files, disk)
	}
	if cores < r.CPU {
		l = append(l, api.WaitCores)
	}
	if !room(mem, files, disk) {
		noMem, noDisk := !room(mem, files, plenty), !room(plenty, plenty, disk)
		if noMem || !noDisk { // or one of the two ways lacks memory and the other disk
			l = append(l, api.WaitMemory)
		}
		if noDisk {
			l = append(l, api.WaitDisk)
		}
	}
	if len(l) == 0 {
		l = []string{api.WaitOlder}
	}
	return
}

// refused counts the time since the last refusal for what was missing then.
func (w *waiter) refused(now time.Time, lacks []string) {
	w.count(now)
	w.lacks = lacks
}

func (w *waiter) count(now time.Time) {
	if w.lacked == nil {
		w.lacked = map[string]time.Duration{}
	}
	if !w.last.IsZero() {
		for _, l := range w.lacks {
			w.lacked[l] += now.Sub(w.last)
		}
	}
}

// waited notes how long the box has waited for its room. w is nil when it got it at once.
func (b *boxState) waited(w *waiter, now time.Time) {
	if w == nil {
		return
	}
	b.tally.all = w.sum(now)
	b.tally.next = b.tally.all
}

// sum is the whole wait up to now, and what was missing the longest.
func (w *waiter) sum(now time.Time) (s api.Waited) {
	w.count(now)
	s.WaitMS = now.Sub(w.first).Milliseconds()
	for _, l := range []string{api.WaitCores, api.WaitMemory, api.WaitDisk, api.WaitOlder} {
		if t, ok := w.lacked[l]; ok && (s.WaitFor == "" || t > w.lacked[s.WaitFor]) {
			s.WaitFor = l
		}
	}
	return
}

// leaveLocked takes a request out of the queue that got no room, and writes it down.
func (a *Agent) leaveLocked(id, how string) {
	w := a.waiters[id]
	if w == nil {
		return
	}
	delete(a.waiters, id)
	end := a.Now()
	if how == api.LeftSilent {
		end = w.last
	}
	a.book.add(api.Record{TimeMS: end.UnixMilli(), Kind: api.RecordLeft, Machine: a.Cfg.Name, Left: &api.Left{
		RequestID: w.RequestID, Agent: w.Agent, Client: w.Client, Project: w.Project, CPU: w.CPU, MemMB: w.MemMB, DiskGB: w.diskGB,
		How: how, SinceMS: w.SinceMS, LastMS: w.last.UnixMilli(), Waited: w.sum(end)}})
}

type counted struct {
	io.ReadCloser
	n atomic.Int64
}

func (c *counted) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// sending measures one transfer into a box. Call what it returns when the transfer is over.
func (a *Agent) sending(id string, r *http.Request) (done func()) {
	body := &counted{ReadCloser: r.Body}
	r.Body = body
	from := a.Now().UnixMilli()
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		b := a.boxes[id]
		if b == nil {
			return
		}
		for _, w := range []*api.Waited{&b.tally.all, &b.tally.next} {
			if w.SendFromMS == 0 {
				w.SendFromMS = from
			}
			w.SendToMS = a.Now().UnixMilli()
			w.SendBytes += body.n.Load()
		}
	}
}

// takeTallyLocked hands what came before a command to that command.
func (b *boxState) takeTallyLocked() api.Waited {
	w := b.tally.next
	b.tally.next = api.Waited{}
	return w
}

// endedLocked writes the life of a box down.
func (a *Agent) endedLocked(b *boxState, result string) {
	end := b.tally.freed
	if end.IsZero() {
		end = a.Now()
	}
	a.book.add(api.Record{TimeMS: end.UnixMilli(), Kind: api.RecordBox, Machine: a.Cfg.Name, Box: &api.Ended{
		ID: b.ID, RequestID: b.reqID, Agent: b.Agent, Client: b.Client, Project: b.Project, Keep: b.Keep, CPU: b.CPU, MemoryGrowth: b.MemoryGrowth, MemMB: b.spec.limitMB(), DiskGB: b.DiskGB, Files: b.Files,
		Result: result, Commands: b.execs, CPUSeconds: max(b.tally.cpu, b.usage.CPUSeconds), CreatedMS: b.CreatedMS, StoppedMS: end.UnixMilli(), Waited: b.tally.all}})
}
