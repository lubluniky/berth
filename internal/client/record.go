package client

import (
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// record collects what the servers recorded about the load since the last line of
// berth status --watch.
type record struct {
	mu   sync.Mutex
	next map[string]string      // server -> the moment to ask for
	new  map[string][]api.Track // server -> pieces not printed yet
	macs map[string]*macRecord
}

// macRecord is put together from what all servers know about one Mac: it reports to each of
// them, but not at the same moment, and not while they are away.
type macRecord struct {
	agent.Ring
	lo, hi int64 // slots not printed yet; hi is 0 when there are none
}

func newRecord() *record {
	return &record{next: map[string]string{}, new: map[string][]api.Track{}, macs: map[string]*macRecord{}}
}

func (r *record) moment(server string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.next[server]
}

func (r *record) take(server string, s *api.ServerStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next[server] = s.TracksNext
	if len(s.TracksNext) > 64 {
		r.next[server] = ""
	}
	// A server whose clock is far ahead would push the hour out of the rings.
	ahead := time.Now().Add(time.Minute).UnixMilli() / api.TrackStepMS
	for _, t := range s.Tracks[:min(len(s.Tracks), 200)] {
		switch {
		case !sound(&t):
		case t.Machine == server:
			r.new[server] = append(r.new[server], t)
		case api.NameRe.MatchString(t.Machine) && (r.macs[t.Machine] != nil || len(r.macs) < 100):
			m := r.macs[t.Machine]
			if m == nil {
				m = &macRecord{}
				r.macs[t.Machine] = m
			}
			for i, v := range t.Total {
				slot := t.FromMS/api.TrackStepMS + int64(i)
				if v < 0 || slot > ahead || m.At(slot) >= 0 {
					continue
				}
				m.Put(slot, v, nil)
				if m.At(slot) != v {
					continue // too old by now
				}
				if m.hi == 0 {
					m.lo, m.hi = slot, slot
				}
				m.lo, m.hi = min(m.lo, slot), max(m.hi, slot)
			}
		}
	}
	s.Tracks = nil // the view keeps the rest of the answer
}

// sound says whether a piece is what the contract with the app promises.
func sound(t *api.Track) bool {
	n := len(t.Total)
	return t.StepMS == api.TrackStepMS && t.FromMS > 0 && t.FromMS%t.StepMS == 0 && n > 0 && n <= api.TrackSlots && len(t.Cores) <= 4096 &&
		!slices.ContainsFunc(t.Total, func(v int16) bool { return v < api.NoLoad }) &&
		!slices.ContainsFunc(t.Cores, func(c string) bool {
			return len(c) != n || strings.ContainsFunc(c, func(r rune) bool { return r != api.NoLevel && (r < 'a' || r > 'k') })
		})
}

// news hands over what came since the last call. isMac says no to names that are servers:
// one server does not speak for another.
func (r *record) news(isMac func(string) bool) (out []api.Track) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, l := range r.new {
		out = append(out, l...)
	}
	clear(r.new)
	for n, m := range r.macs {
		if m.hi > 0 && isMac(n) {
			if t := m.Track(n, m.lo, m.hi); t != nil {
				out = append(out, *t)
			}
		}
		m.lo, m.hi = 0, 0
	}
	slices.SortStableFunc(out, func(a, b api.Track) int { return strings.Compare(a.Machine, b.Machine) })
	return out
}
