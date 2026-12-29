package agent

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// seat is where the kernel is told which cores a box has. crun keeps the processes one level
// below systemd's scope, and what is written there stays. The scope itself belongs to
// systemd: every daemon-reload puts back what it knows. So the cores and the quota go below,
// and the scope is made with all cores that a box can ever get. Only the weight has to be
// on the scope, for it is the scopes that compete, and is put right again from time to time.
type seat struct {
	mu          sync.Mutex
	scope, leaf string
	all         string // cores
	weight      string // what the scope should have
}

const (
	asideWeight = "1"
	asideQuota  = "100000 100000" // one core's worth of time
	noQuota     = "max 100000"
)

func newSeat(cg string, cpus []int) *seat {
	return &seat{scope: cg, leaf: leafOf(cg), all: coreList(cpus)}
}

// leafOf is where crun puts the processes, and the exact limits.
func leafOf(cg string) string {
	if _, err := os.Stat(cg + "/container"); err == nil {
		return cg + "/container"
	}
	return cg
}

// set writes a value and reads back what became of it.
func set(dir, file, v, back string) error {
	if err := os.WriteFile(filepath.Join(dir, file), []byte(v), 0); err != nil {
		return err
	}
	b, err := os.ReadFile(filepath.Join(dir, back))
	if err != nil {
		return err
	}
	if got := strings.TrimSpace(string(b)); got != v {
		return fmt.Errorf("%s is %q instead of %q", back, got, v)
	}
	return nil
}

// cores never says yes to a mask that the kernel only took down: with one core in it that
// the scope does not have, the box runs on all of them.
func (s *seat) cores(v string) error { return set(s.leaf, "cpuset.cpus", v, "cpuset.cpus.effective") }

func (s *seat) quota(v string) error { return set(s.leaf, "cpu.max", v, "cpu.max") }

func (s *seat) weigh(v string) error {
	if err := set(s.scope, "cpu.weight", v, "cpu.weight"); err != nil {
		return err
	}
	s.weight = v
	return nil
}

// Only the scope competes with other boxes. Keep the leaf's cpuset and quota intact.
func (p *Podman) SetWeight(id string, weight int) error {
	v, ok := p.seats.Load(id)
	if !ok {
		return fmt.Errorf("%s has no place for other cores", id)
	}
	s := v.(*seat)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.weigh(strconv.Itoa(weight))
}

// SetCores takes its steps in an order in which the box never has more than before or after.
func (p *Podman) SetCores(id string, cpus []int) error {
	v, ok := p.seats.Load(id)
	if !ok {
		return fmt.Errorf("%s has no place for other cores", id)
	}
	s := v.(*seat)
	s.mu.Lock()
	defer s.mu.Unlock()
	// Moving a running command leaves its weight alone.
	weight := s.weight
	if weight == "" || weight == asideWeight {
		weight = strconv.Itoa(normalWeight)
	}
	if len(cpus) == 0 {
		if err := s.quota(asideQuota); err != nil {
			return err
		}
		weight = asideWeight
	} else if err := s.cores(coreList(cpus)); err != nil {
		return err
	}
	// A daemon-reload can reset the scope between write and readback.
	// Keep the intended weight for reweigh, but finish the move: only
	// cpuset and quota determine whether the old cores are free.
	if weight != s.weight {
		s.weight = weight
		if err := s.weigh(weight); err != nil {
			log.Printf("%s: cpu weight: %v", id, err)
		}
	}
	if len(cpus) == 0 {
		return s.cores(s.all)
	}
	return s.quota(noQuota)
}

// reweigh repairs the weight after systemd has reset it.
func (p *Podman) reweigh(id string) {
	v, ok := p.seats.Load(id)
	if !ok {
		return
	}
	s := v.(*seat)
	if !s.mu.TryLock() {
		return // it is just being set
	}
	defer s.mu.Unlock()
	if got := strings.TrimSpace(string(readKernel(filepath.Join(s.scope, "cpu.weight")))); got == "" || s.weight == "" || got == s.weight {
		return
	}
	if err := s.weigh(s.weight); err != nil {
		log.Printf("%s: %v", id, err)
	}
}
