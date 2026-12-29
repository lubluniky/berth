package agent

import (
	"bytes"
	"encoding/gob"
	"errors"
	"log"
	"os"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// saveEvery is how often the record goes to the disk: some 40 KB, and what a crash loses.
const saveEvery = time.Minute

// The record on the disk. Another version is as good as none.
type savedRecord struct {
	Version int
	Own     savedRing
	Macs    map[string]savedRing
}

type savedRing struct {
	First, Last int64
	Total       []int16
	Cores       [][]byte
}

const recordVersion = 1

func (r *Ring) saved() savedRing { return savedRing{r.first, r.last, r.total, r.cores} }

// ring checks what a file says: a damaged one must not stop the agent, now or later.
func (s savedRing) ring(now int64) (Ring, bool) {
	r := Ring{s.First, s.Last, s.Total, s.Cores}
	if s.Last <= 0 || s.First <= 0 || s.First > s.Last || len(s.Total) != slots || len(s.Cores) > 4096 {
		return Ring{}, false
	}
	for _, c := range s.Cores {
		if len(c) != slots {
			return Ring{}, false
		}
		for _, l := range c {
			if l != api.NoLevel && (l < 'a' || l > 'k') {
				return Ring{}, false
			}
		}
	}
	r.Rewind(now) // the clock was set back in between
	return r, r.last > 0 && r.last > now-slots
}

// save writes the record down. The lock is not held while the disk is at work.
func (r *Recorder) save(path string) error {
	var b bytes.Buffer
	r.mu.Lock()
	s := savedRecord{recordVersion, r.own.saved(), map[string]savedRing{}}
	for n, m := range r.macs {
		s.Macs[n] = m.saved()
	}
	err := gob.NewEncoder(&b).Encode(s)
	r.mu.Unlock()
	if err == nil {
		_, err = WriteFileAtomic(path, b.Bytes(), 0o600)
	}
	return err
}

// load takes up the record of the previous run. The time in between stays without data.
func (r *Recorder) load(path string, now time.Time) error {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var s savedRecord
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&s); err != nil {
		return err
	}
	if s.Version != recordVersion {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	slot := slotOf(now.UnixMilli())
	if own, ok := s.Own.ring(slot); ok {
		if !r.each {
			own.cores = nil
		}
		r.own = own
	}
	for n, m := range s.Macs {
		if m, ok := m.ring(slot); ok && api.NameRe.MatchString(n) {
			r.macs[n] = &m
		}
	}
	return nil
}

func (r *Recorder) keep(path string) {
	for range time.Tick(saveEvery) {
		if err := r.save(path); err != nil {
			log.Printf("the record of the load was not saved: %v", err)
		}
	}
}
