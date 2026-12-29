package agent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// heldPodman is what Podman knows only by heart.
type heldPodman struct {
	Boxes    map[string]heldCtr   `json:"boxes"`
	CacheUse map[string]string    `json:"cache_use"`
	ImageUse map[string]string    `json:"image_use"`
	ImageAt  map[string]time.Time `json:"image_at"`
}

type heldCtr struct {
	Cgroup   string    `json:"cgroup"`
	Upper    string    `json:"upper"`
	MemFiles string    `json:"mem_files"`
	Cache    string    `json:"cache"`
	Seat     *heldSeat `json:"seat"` // nil if its cores stay
}

type heldSeat struct {
	All    string `json:"all"`
	Weight string `json:"weight"`
}

func (p *Podman) Under(g *gate) { p.steps = g }

func (p *Podman) Carry() ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := heldPodman{Boxes: map[string]heldCtr{}, CacheUse: p.cacheUse, ImageUse: p.imageUse, ImageAt: p.imageAt}
	for id, in := range p.info {
		c := heldCtr{Cgroup: in.cgroup, Upper: in.upper, MemFiles: in.memFiles, Cache: in.cache}
		if v, ok := p.seats.Load(id); ok {
			s := v.(*seat)
			s.mu.Lock()
			c.Seat = &heldSeat{s.all, s.weight}
			s.mu.Unlock()
		}
		h.Boxes[id] = c
	}
	return json.Marshal(h)
}

func (p *Podman) Adopt(b []byte) error {
	var h heldPodman
	if err := json.Unmarshal(b, &h); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, c := range h.Boxes {
		if !strings.HasPrefix(c.Cgroup, jobsCgroup+"/") || filepath.Clean(c.Cgroup) != c.Cgroup {
			return fmt.Errorf("%s is in %q, which is no place for a task", id, c.Cgroup)
		}
		p.info[id] = ctrInfo{cgroup: c.Cgroup, upper: c.Upper, memFiles: c.MemFiles, cache: c.Cache}
		if _, err := os.Stat(c.Cgroup); err != nil {
			continue // it has just stopped by itself, as the next heartbeat will find
		}
		p.cgroups.Store(id, c.Cgroup)
		if c.Seat != nil {
			p.seats.Store(id, &seat{scope: c.Cgroup, leaf: leafOf(c.Cgroup), all: c.Seat.All, weight: c.Seat.Weight})
		}
	}
	for id, k := range h.CacheUse {
		p.cacheUse[id] = k
	}
	for id, k := range h.ImageUse {
		p.imageUse[id] = k
	}
	for k, t := range h.ImageAt {
		p.imageAt[k] = t
	}
	return nil
}
