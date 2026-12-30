// Package agent runs on every server. It alone knows what is free there, hands out
// reservations with a lease, and runs each task in its own container.
package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lubluniky/berth/internal/api"
)

const (
	StateDir   = "/var/lib/berth"
	ConfigPath = "/etc/berth/agent.json"
	RunDir     = "/run/berth"
	SocketPath = RunDir + "/agent.sock"
	BinPath    = "/usr/local/bin/berth"
	PoolDir    = StateDir + "/pool"
	PoolImage  = StateDir + "/pool.img"
	Bridge     = "berth0"
	JobsSlice  = "berth-jobs.slice"
	BaseImage  = "localhost/berth/base"
	// BaseName is what clients call the default image.
	BaseName = "base"
)

// Peer is a machine allowed to use this server.
type Peer struct {
	Name  string `json:"name"`
	Node  string `json:"node"`  // Tailscale stable node ID, does not change with a rename
	Login string `json:"login"` // owner of that node
}

type Config struct {
	Name   string `json:"name"`
	Class  string `json:"class"` // primary or guest
	CPU    int    `json:"cpu"`
	MemMB  int    `json:"mem_mb"`
	DiskGB int    `json:"disk_gb"` // size of the pool file: everything berth stores
	Port   int    `json:"port"`
	Subnet string `json:"subnet"`
	Peers  []Peer `json:"peers"`
	// Images lists prefixes a task may name with --image.
	Images []string `json:"images"`
	// BaseTag is the digest tag of the default image built by setup.
	BaseTag string `json:"base_tag"`
	// Interface is the Tailscale interface; empty turns the network listener off.
	Interface string `json:"interface"`
	// DiskFirst puts the files of tasks on the disk unless a task asks for memory. Only setup
	// sets it, together with the size of a small main server.
	DiskFirst bool `json:"disk_first,omitempty"`
}

var DefaultImages = []string{"docker.io/library/", "mcr.microsoft.com/playwright"}

func (c *Config) Validate() error {
	switch {
	case !api.NameRe.MatchString(c.Name):
		return fmt.Errorf("server name %q: lowercase letters, digits and dashes", c.Name)
	case c.Class != "primary" && c.Class != "guest":
		return errors.New("class must be primary or guest")
	case c.CPU < 1 || c.MemMB < 1024 || c.DiskGB < 20:
		return errors.New("a server must give at least 1 core, 1 GB of memory and 20 GB of disk")
	case c.Port < 1024 || c.Port > 65535:
		return errors.New("bad port")
	}
	return nil
}

// The pool is split once: task disks, package caches, then 15% for images and logs. These
// are hard limits that add up to the pool, so nothing in it can ever run into a full disk.
func (c *Config) TaskDiskGB() int {
	if c.Class == "guest" {
		return c.DiskGB * 45 / 100
	}
	return c.DiskGB * 50 / 100
}

// The store of trees takes its room out of the share of the caches.
func (c *Config) CacheDiskGB() int {
	return c.DiskGB*85/100 - c.TaskDiskGB() - (c.TreesMB()+1023)>>10
}

// TreesMB is the most that the store of trees may take: a twentieth of the pool at most.
func (c *Config) TreesMB() int {
	most := 10 << 10
	if c.Class == "guest" {
		most = 2 << 10
	}
	return min(most, c.DiskGB<<10/20)
}

func (c *Config) ProjectCacheGB() int {
	return min(20, max(2, (c.CacheDiskGB()+2)/5))
}

// FilesMemMB is how much memory the files of all tasks together may take. The rest is
// always left to processes, so that files never keep free cores from getting work. On a
// guest server there is none: memory there is for its own services.
func (c *Config) FilesMemMB() int {
	if c.Class == "guest" {
		return 0
	}
	return c.MemMB * 60 / 100
}

// probeMB is the memory of the self-test: a server that cannot give one task so much never opens.
const probeMB = 512

// floorMB is what always stays free on a server with so much memory: a twentieth of it, and
// 15 % beside services of its own.
func floorMB(class string, total int) int {
	floor := total / 20
	if class == "guest" {
		floor *= 3
	}
	return max(512, floor)
}

// memoryFor is the memory for tasks when nobody names it. A main server keeps back 2 GB, and
// new tasks stop at three floors on top of that, see really. With 4 GB the two together leave
// next to nothing: there it gives what one task of 1 GB needs, but never over three quarters.
func memoryFor(class string, total int) int {
	if class == "guest" {
		return total / 4
	}
	return max(total-max(2048, total/12), min(1024+3*floorMB(class, total), total*3/4))
}

// smallServer says whether memoryFor keeps back less than 2 GB, which is below 4.5 GB. Files in
// memory are booked at a quarter: a few boxes full of them hold more than such a server has.
func smallServer(total int) bool { return memoryFor("primary", total) > total-2048 }

// mostMB is the memory that the largest task can ask for: more is never free, see really.
func (c *Config) mostMB(floor int) int {
	if c.Class == "guest" || floor == 0 {
		return c.MemMB
	}
	return c.MemMB - 3*floor
}

// MemArg writes a size the way --mem takes it: the number in it may not go over a million.
func MemArg(mb int) string {
	if mb > 1<<20 {
		return fmt.Sprintf("%dg", mb>>10)
	}
	return fmt.Sprintf("%dm", mb)
}

// checkMemory says before anything is changed that a server cannot give tasks so much, or
// that it is too little for one task, and what to ask for instead.
func checkMemory(class string, mb, total int) error {
	if total <= 0 {
		return errors.New("cannot tell how much memory this server has: /proc/meminfo does not say")
	}
	floor := floorMB(class, total)
	least, most, only := 3*floor+probeMB, total-512, ""
	if class == "guest" {
		least, only = 1024, fmt.Sprintf(" while %d MB more are free", floor)
	}
	var why string
	switch {
	case most < least:
		return fmt.Errorf("this server has %d MB of memory, too little: tasks need %d MB at least, and 512 MB stay with the system", total, least)
	case mb > most:
		why = fmt.Sprintf("%d MB for tasks is too much: this server has %d MB, and 512 MB stay with the system", mb, total)
	case mb >= least:
		return nil
	case class == "guest":
		why = fmt.Sprintf("a guest server gives tasks 1024 MB of memory at least, and here they would get %d of %d MB", mb, total)
	default:
		why = fmt.Sprintf("%d MB for tasks is too little on this server: %d MB have to stay free, and one task needs %d MB on top of that", mb, 3*floor, probeMB)
	}
	d := max(memoryFor(class, total), least)
	if d > 1<<20 {
		d = d >> 10 << 10 // as MemArg writes it
	}
	return fmt.Errorf("%s. With --mem %s a task gets up to %d MB%s", why, MemArg(d), (&Config{Class: class, MemMB: d}).mostMB(floor), only)
}

// filesMB is the memory to set aside for so many GB of files: the kernel also needs some
// for every name and inode.
func filesMB(gb int) int { return gb<<10 + gb<<7 }

// bookedMB is what so many GB of files count for among the tasks: a quarter. Everybody asks
// for the 10 GB of the default and keeps about one there, so booked in full they ran a server
// out of memory on paper while 98 % of it was free. What a task really holds counts as soon
// as it is more, see boxState.bookedMB, and its own limit stays the full size.
func bookedMB(gb int) int { return filesMB(gb) / 4 }

// alone says whether one task with so many files in memory fits the server at all.
func (c *Config) alone(r *api.BoxRequest) bool {
	return filesMB(r.DiskGB) <= c.FilesMemMB() && r.MemMB+filesMB(r.DiskGB) <= c.MemMB
}

// rootGB is the disk a task gets beside its files in memory, for what it installs as root.
func rootGB(gb int) int { return min(5, max(1, gb/2)) }

func (c *Config) ImageAllowed(img string) bool {
	if img == BaseName {
		return true
	}
	if !api.ImageRe.MatchString(img) || strings.Contains(img, "..") {
		return false
	}
	for _, p := range c.Images {
		if strings.HasPrefix(img, p) {
			return true
		}
	}
	return false
}

func LoadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c := &Config{}
	if err := json.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, c.Validate()
}

// WriteFileAtomic replaces path in one step and reports whether it changed.
func WriteFileAtomic(path string, data []byte, mode os.FileMode) (bool, error) {
	if old, err := os.ReadFile(path); err == nil && string(old) == string(data) {
		return false, os.Chmod(path, mode)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return false, err
	}
	// A name of its own: two writers at once must not share a half-written file.
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".new-*")
	if err != nil {
		return false, err
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Close(), os.Chmod(f.Name(), mode)); err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		os.Remove(f.Name())
		return false, err
	}
	return true, nil
}

// SetupResult is the last line setup prints, for the CLI.
type SetupResult struct {
	OK      bool   `json:"ok"`
	Changed bool   `json:"changed"`
	Name    string `json:"name"`
	Addr    string `json:"addr"` // host:port on the tailnet, empty without Tailscale
	CPU     int    `json:"cpu"`
	MemMB   int    `json:"mem_mb"`
	DiskGB  int    `json:"disk_gb"`
}
