package agent

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

type LinuxHost struct {
	coreTimes map[int][2]float64
	cfg       *Config
	net       *Firewall
	devices   *deviceGuard

	mu         sync.Mutex
	idle, busy float64
	cpuUsed    float64
	bootMS     int64
	at         time.Time
	wait       waits // only for Strain, which one heartbeat calls
}

func NewHost(cfg *Config, fw *Firewall) *LinuxHost { return &LinuxHost{cfg: cfg, net: fw} }

func (h *LinuxHost) Devices() error { return h.devices.health() }

func (h *LinuxHost) Isolated() error { return h.net.Check() }

func (h *LinuxHost) Busy() { h.net.CheckNetwork() }

func (h *LinuxHost) Stats() (m api.Machine) {
	m.CPUTotal = runtime.NumCPU()
	m.CPUUsed, m.BootMS = h.cpu()
	mem := keyed("/proc/meminfo")
	m.MemTotalMB = int(mem["MemTotal"] >> 10)
	m.MemUsedMB = int((mem["MemTotal"] - mem["MemAvailable"]) >> 10)
	var st syscall.Statfs_t
	if syscall.Statfs(StateDir, &st) == nil {
		bs := uint64(st.Bsize)
		m.DiskTotalGB = int(st.Blocks * bs >> 30)
		// The pool file is allocated in full. Count what is really stored in it.
		_, pool := usageOf(PoolDir)
		used := int((st.Blocks - st.Bfree) * bs >> 30)
		m.DiskUsedGB = max(0, used-h.cfg.DiskGB+pool>>10)
		m.DiskStoreGB = pool >> 10
	}
	return
}

// cpu is how many cores were busy lately, and when the machine started.
func (h *LinuxHost) cpu() (used float64, bootMS int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if time.Since(h.at) > 900*time.Millisecond {
		idle, busy, boot := procStat()
		if d := (idle - h.idle) + (busy - h.busy); !h.at.IsZero() && d > 0 {
			h.cpuUsed = float64(int((busy-h.busy)/d*float64(runtime.NumCPU())*100)) / 100
		}
		h.idle, h.busy, h.bootMS, h.at = idle, busy, boot, time.Now()
	}
	return h.cpuUsed, h.bootMS
}

// Cores is how busy each core was since the last call. Nobody else may call it.
func (h *LinuxHost) Cores() map[int]float64 {
	b, _ := os.ReadFile("/proc/stat")
	now, busy := coreTimes(string(b)), map[int]float64{}
	for c, t := range now {
		was, ok := h.coreTimes[c]
		if all := t[0] + t[1] - was[0] - was[1]; ok && all > 0 {
			busy[c] = min(1, max(0, (t[1]-was[1])/all))
		}
	}
	h.coreTimes = now
	return busy
}

func procStat() (idle, busy float64, bootMS int64) {
	b, _ := os.ReadFile("/proc/stat")
	l, rest, _ := strings.Cut(string(b), "\n")
	if _, s, ok := strings.Cut(rest, "\nbtime "); ok {
		s, _, _ = strings.Cut(s, "\n")
		n, _ := strconv.ParseInt(s, 10, 64)
		bootMS = n * 1000
	}
	t := cpuTimes(l)
	return t[0], t[1], bootMS
}

// Strain looks at the pressure the machine's own services feel, not at how busy the
// machine is: berth's tasks live in another slice and do not count. Limits are the share
// of the last 10 seconds in which some process had to wait.
func (h *LinuxHost) Strain() (string, bool) {
	guest := h.cfg.Class == "guest"
	if free, floor := h.Memory(); free < floor {
		return shortOf(free), !guest // there Guard has done it already
	}
	if !guest {
		return "", false
	}
	var cpu, mem, disk float64
	for _, g := range serviceGroups(cgroupRoot) {
		cpu = max(cpu, pressure(g+"/cpu.pressure"))
		mem = max(mem, pressure(g+"/memory.pressure"))
		disk = max(disk, pressure(g+"/io.pressure"))
	}
	used, _ := h.cpu()
	return h.wait.judge(time.Now(), cpu, mem, disk, used > 0.9*float64(runtime.NumCPU()))
}

// waits judges how long services had to wait, in percent of the time.
type waits struct{ cpu time.Time } // since when they wait for the processor very long

const (
	cpuHigh     = 50
	cpuPatience = 30 * time.Second
)

// judge: a task gives way at once where only its end helps. For the processor that is not
// so, a service gets a core within milliseconds because of the weights: there it is enough
// to take nothing new, unless it goes on for long. A service that has reached a limit of
// its own waits as well; tasks are to blame only when the machine has nothing left.
func (w *waits) judge(now time.Time, cpu, mem, disk float64, full bool) (string, bool) {
	say := func(what string, v float64) string {
		return fmt.Sprintf("its services wait for %s %.0f%% of the time", what, v)
	}
	if !full || cpu <= cpuHigh {
		w.cpu = time.Time{}
	} else if w.cpu.IsZero() {
		w.cpu = now
	}
	switch {
	case mem > 5:
		return say("memory", mem), true
	case disk > 25:
		return say("disk", disk), true
	case full && cpu > 20:
		return say("CPU", cpu), !w.cpu.IsZero() && now.Sub(w.cpu) >= cpuPatience
	}
	return "", false
}

const cgroupRoot = "/sys/fs/cgroup"

// serviceGroups are the cgroups at the top that are not berth's: system.slice, those of
// container engines, and whatever else the owner of the server has made.
func serviceGroups(root string) (out []string) {
	ents, _ := os.ReadDir(root)
	for _, e := range ents {
		n := e.Name()
		if !e.IsDir() || n == "berth.slice" || n == "berthd.slice" {
			continue
		}
		// systemd makes a group for every mount. Only a file system that runs as a process
		// has somebody in there who could wait.
		if strings.HasSuffix(n, ".mount") && len(readKernel(filepath.Join(root, n, "cgroup.procs"))) == 0 {
			continue
		}
		out = append(out, filepath.Join(root, n))
	}
	return
}

// Memory keeps a twentieth of the machine free, on a server with services of its own 15 %:
// they must find it there when they want it.
func (h *LinuxHost) Memory() (free, floor int) {
	free, floor, _ = h.memoryTotals()
	return
}

func (h *LinuxHost) memoryTotals() (free, floor, total int) {
	mem := keyed("/proc/meminfo")
	if mem["MemTotal"] == 0 {
		return 0, 0, 0 // not known: no reason to end anything, and no room for more
	}
	floor = int(mem["MemTotal"] >> 10 / 20)
	if h.cfg.Class == "guest" {
		floor *= 3
	}
	free = int(mem["MemAvailable"] >> 10)
	if h.cfg.Class != "guest" {
		// The tasks have a limit of their own, all together. At that one the kernel would
		// choose whom to end, so it counts as the end of the memory. Guests never book more
		// than they have.
		if limit := readInt(jobsCgroup + "/memory.max"); limit > 0 {
			st := keyed(jobsCgroup + "/memory.stat")
			free = min(free, int((limit-readInt(jobsCgroup+"/memory.current")+st["file"]-st["shmem"])>>20))
		}
	}
	return free, max(512, floor), int(mem["MemTotal"] >> 10)
}

func pressure(path string) float64 {
	for l := range strings.Lines(string(readKernel(path))) {
		if rest, ok := strings.CutPrefix(l, "some avg10="); ok {
			v, _, _ := strings.Cut(rest, " ")
			n, _ := strconv.ParseFloat(v, 64)
			return n
		}
	}
	return 0
}

func (*LinuxHost) threadGroup(cpu int) string {
	b, _ := os.ReadFile(fmt.Sprintf("/sys/devices/system/cpu/cpu%d/topology/thread_siblings_list", cpu))
	return strings.TrimSpace(string(b))
}

// Cores lists CPU numbers so that hyperthreads of one core stand next to each other:
// two tasks then share a physical core as rarely as possible. The machine's first core
// goes last, because the kernel and the services like it most.
func Cores() []int {
	type c struct{ cpu, first int }
	var all []c
	for i := range runtime.NumCPU() {
		first := i
		b, err := os.ReadFile(fmt.Sprintf("/sys/devices/system/cpu/cpu%d/topology/thread_siblings_list", i))
		if err == nil {
			s := strings.TrimSpace(string(b))
			if j := strings.IndexAny(s, ",-"); j > 0 {
				s = s[:j]
			}
			if n, err := strconv.Atoi(s); err == nil {
				first = n
			}
		}
		all = append(all, c{i, first})
	}
	sort.Slice(all, func(i, j int) bool {
		a, b := all[i], all[j]
		if a.first != b.first {
			if (a.first == 0) != (b.first == 0) {
				return b.first == 0
			}
			return a.first < b.first
		}
		return a.cpu < b.cpu
	})
	out := make([]int, len(all))
	for i, v := range all {
		out[i] = v.cpu
	}
	return out
}
