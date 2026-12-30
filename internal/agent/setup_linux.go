package agent

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

//go:embed Containerfile
var containerfile string

const (
	unitPath       = "/etc/systemd/system/berth.service"
	slicePath      = "/etc/systemd/system/" + JobsSlice
	topSlicePath   = "/etc/systemd/system/berth.slice"
	agentSlicePath = "/etc/systemd/system/berthd.slice"
	packagesPath   = StateDir + "/packages" // what setup added to the server
	tsNotePath     = StateDir + "/tailscale-installed"
	aptNotePath    = StateDir + "/apt-at-work"
	unitsNotePath  = StateDir + "/podman-units-off"
	fwdNotePath    = StateDir + "/ip-forward-was-off"
	ratiosNotePath = StateDir + "/dirty-ratios-before"
	fwdPath        = "/proc/sys/net/ipv4/ip_forward"
	seccompPath    = filesDir + "/seccomp.json"
)

// What podman alone makes outside berth's directories. /run/netns and
// /var/lib/cni are shared with others: they only go away when they are empty.
var podmanDirs = []string{"/etc/containers", "/var/lib/containers", "/var/cache/containers", "/run/containers", "/run/crun", "/run/libpod", "/run/podman", "/run/netns",
	"/var/lib/cni/networks", "/var/lib/cni", cniDir, filepath.Dir(cniDir)}

// containerd watches this directory, and ends itself when it goes away, if only for a
// moment. apt takes it away together with podman once it is empty.
const (
	cniDir  = "/etc/cni/net.d"
	cniHold = cniDir + "/.berth-removal" // only there while packages are removed
)

var errBusy = errors.New("the server is busy")

var needed = []string{"podman", "crun", "netavark", "aardvark-dns", "conmon", "xfsprogs", "nftables"}

// SetupOptions are the wishes of `berth server add`. Zero values keep what is there, or
// pick a default from the size of the machine.
type SetupOptions struct {
	Name, Class      string
	CPU, MemMB, Disk int
	Port             int
	Peers            []Peer
	Images           []string
	NoTailscale      bool
	InstallTailscale bool
	LoginServer      string
	AuthKeyFile      string
	Force            bool
}

func step(format string, a ...any) { fmt.Fprintf(os.Stderr, "• "+format+"\n", a...) }

// Setup brings the server to the wanted state. Every step first looks at what is there,
// so a second run changes nothing.
func Setup(o SetupOptions) (*SetupResult, error) {
	if os.Getuid() != 0 {
		return nil, errors.New("setup needs root")
	}
	if err := takeTurn(); err != nil {
		return nil, err
	}
	if err := checkDevices("/dev"); err != nil {
		return nil, err
	}
	if err := preflight(); err != nil {
		return nil, err
	}
	old, err := lookFirst(ConfigPath, o, runtime.NumCPU(), memTotalMB(), func() error {
		if err := os.MkdirAll(StateDir, 0o711); err != nil || !o.InstallTailscale {
			return err
		}
		return joinTailnet(o)
	})
	if err != nil {
		return nil, err
	}
	cfg, err := plan(old, o)
	if err != nil {
		return nil, err
	}
	res := &SetupResult{OK: true, Name: cfg.Name, CPU: cfg.CPU, MemMB: cfg.MemMB, DiskGB: cfg.TaskDiskGB()}
	if cfg.Interface != "" {
		ip, _, err := interfaceAddr(cfg.Interface)
		if err != nil {
			return nil, fmt.Errorf("this server is not on the tailnet: %w (add --tailscale to install and join)", err)
		}
		res.Addr = net.JoinHostPort(ip, fmt.Sprint(cfg.Port))
	}
	if cfg.Class == "guest" {
		for _, r := range []string{"cpu", "memory", "io"} {
			if _, err := os.ReadFile("/proc/pressure/" + r); err != nil {
				return nil, fmt.Errorf("a guest needs the kernel to say when its services wait (PSI, boot option psi=1): %w", err)
			}
		}
	}
	if old == nil && cfg.Interface != "" {
		// berth closes this port on every other interface.
		l, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Port))
		if err != nil {
			return nil, fmt.Errorf("port %d is taken on this server (%w): choose another with --port", cfg.Port, err)
		}
		l.Close()
	}
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	bin, err := os.ReadFile(self)
	if err != nil {
		return nil, err
	}
	cfgJSON, _ := json.MarshalIndent(cfg, "", "  ")
	cfgJSON = append(cfgJSON, '\n')
	files := []struct {
		path string
		data []byte
		mode os.FileMode
	}{
		{BinPath, bin, 0o755},
		{ConfigPath, cfgJSON, 0o600},
		{slicePath, []byte(sliceUnit(cfg)), 0o644},
		{topSlicePath, []byte(topSliceUnit(cfg)), 0o644},
		{agentSlicePath, []byte(agentSliceUnit), 0o644},
		{unitPath, []byte(serviceUnit()), 0o644},
		{filesDir + "/containers.conf", []byte("[containers]\n[engine]\nevents_logger = \"none\"\nimage_copy_tmp_dir = \"" + PoolDir + "/tmp\"\n[network]\nnetwork_backend = \"netavark\"\n"), 0o644},
		{filesDir + "/storage.conf", []byte("[storage]\ndriver = \"overlay\"\nrunroot = \"" + RunDir + "/storage\"\ngraphroot = \"" + PoolDir + "/storage\"\n"), 0o644},
		{filesDir + "/registries.conf", []byte("unqualified-search-registries = []\n"), 0o644},
		{filesDir + "/resolv.conf", []byte("nameserver 1.1.1.1\nnameserver 8.8.8.8\noptions timeout:2 attempts:3\n"), 0o644},
		{filesDir + "/hosts", []byte("127.0.0.1 localhost berth\n::1 localhost\n"), 0o644},
		{filesDir + "/no-auth.json", []byte("{}\n"), 0o644}, // podman 4.3 wants it to exist
		{filesDir + "/hostname", []byte("berth\n"), 0o644},
		// Conmon in Debian 12 puts the score of its children back to 0. Set here, by root,
		// it is also a floor that the task cannot go below.
		{filesDir + "/crun", fmt.Appendf(nil, "#!/bin/sh\nexec choom -n %d -- crun \"$@\"\n", taskOOMScore), 0o755},
		{filesDir + "/empty", nil, 0o644},
		{filesDir + "/helper/init", bin, 0o755},
	}
	var stale []string
	inPlace := true // as far as the files go: only the program has changed
	for _, f := range files {
		if b, err := os.ReadFile(f.path); err != nil || !bytes.Equal(b, f.data) {
			stale = append(stale, f.path)
			inPlace = inPlace && bytes.Equal(f.data, bin)
		}
	}
	active, err := agentActive()
	if err != nil {
		return nil, err
	}
	// The mark alone restarts the agent too, and one from before the mark still takes tasks.
	_, marked := os.Lstat(unprovenPath(StateDir))
	var runs api.ServerStatus
	if !active || localStatus(&runs) != nil {
		inPlace = false
	}
	// Another version, or this one built from other files: a replacement that failed leaves the
	// new program on the disk and the one before in memory.
	other := active && (runs.Machine.AgentVersion != api.Version || !runsProgram(bin))
	why := "an update restarts the agent"
	switch {
	case !inPlace:
	case marked == nil:
		inPlace, why = false, "the last self-test did not pass, so the agent has to start anew"
	case !slices.Contains(runs.Features, api.Swap):
		inPlace, why = false, "the agent that runs cannot be replaced in place"
	default:
		if err := trySwap(self); err != nil {
			inPlace, why = false, "the agent cannot be replaced in place: "+err.Error()
		}
	}
	if (len(stale) > 0 || marked == nil || other) && active && !o.Force && !inPlace {
		if n, err := runningBoxes(); err != nil {
			return nil, fmt.Errorf("the agent runs but does not say whether it has tasks, and %s: repeat, or add --force to restart it: %w", why, err)
		} else if n > 0 {
			return nil, fmt.Errorf("%d tasks are running, and %s: take the server out of work (berth drain %s), wait, and repeat, or add --force", n, why, cfg.Name)
		}
	}
	count := func() (int, error) {
		if o.Force {
			return 0, nil // they may end
		}
		// Asked anew each time: systemd may have started it meanwhile. One that starts after
		// the mark has no tasks and takes none.
		if on, err := agentActive(); err != nil || !on {
			return 0, err
		}
		return runningBoxes()
	}
	if err := installPackages(); err != nil {
		return nil, err
	}
	if err := makePool(cfg); err != nil {
		return nil, err
	}
	prof, err := seccompProfile()
	if err != nil {
		return nil, err
	}
	if !same(seccompPath, prof) {
		if n, err := count(); n > 0 || err != nil {
			return nil, fmt.Errorf("tasks are running, and what they may ask of the kernel has changed: take the server out of work (berth drain %s), wait, and repeat, or add --force", cfg.Name)
		}
		inPlace = false
	}
	if !inPlace && (len(stale) > 0 || other || !same(seccompPath, prof)) {
		// Before the first file changes: if this is cut short, the next run must not take
		// the old agent with new files for a finished installation.
		if err := shutDoor(StateDir, count, false); err != nil {
			return nil, fmt.Errorf("%w: take the server out of work (berth drain %s), wait, and repeat, or add --force", err, cfg.Name)
		}
	}
	if ch, err := WriteFileAtomic(seccompPath, prof, 0o644); err != nil {
		return nil, err
	} else if ch {
		step("wrote %s", seccompPath)
		res.Changed = true
	}
	if b, err := os.ReadFile(fwdPath); err == nil && strings.TrimSpace(string(b)) == "0" {
		// podman will turn it on for tasks.
		if err := os.WriteFile(fwdNotePath, nil, 0o600); err != nil {
			return nil, err
		}
	}
	for _, f := range files {
		ch, err := WriteFileAtomic(f.path, f.data, f.mode)
		if err != nil {
			return nil, err
		}
		if ch {
			step("wrote %s", f.path)
			res.Changed = true
		}
	}
	if err := prepare(cfg); err != nil {
		return nil, err
	}
	if !inPlace {
		if _, err := sh("systemctl", "daemon-reload"); err != nil {
			return nil, err
		}
	}
	if err := buildBase(cfg, res); err != nil {
		return nil, err
	}
	if _, err := sh("systemctl", "enable", "berth.service"); err != nil {
		return nil, err
	}
	if inPlace {
		if len(stale) > 0 || other {
			if err := swapAgent(); err != nil {
				return nil, err
			}
			res.Changed = true
		}
	} else if owed, err := restartOwed(StateDir, res.Changed, agentActive); err != nil {
		return nil, err
	} else if owed {
		// An agent from before the mark took tasks all this time.
		if err := shutDoor(StateDir, count, true); err != nil {
			return nil, fmt.Errorf("%w: the files are in place, but the agent has to start anew and gets no tasks until then: wait and repeat, or add --force", err)
		}
		step("starting the agent")
		if _, err := sh("systemctl", "restart", "berth.service"); err != nil {
			return nil, err
		}
		res.Changed = true
	}
	if err := waitAgent(); err != nil {
		out, _ := sh("journalctl", "-u", "berth.service", "-n", "15", "--no-pager", "-o", "cat")
		return nil, fmt.Errorf("the agent did not start: %w\n%s", err, out)
	}
	err = Probe(cfg)
	for n := 0; n < 4 && errors.Is(err, errBusy); n++ {
		if n == 0 {
			step("the server is busy, most likely with the installation itself: the self-test waits")
		}
		time.Sleep(20 * time.Second)
		err = Probe(cfg)
	}
	if inPlace && err != nil && !errors.Is(err, errBusy) {
		// No new tasks until somebody has looked at it.
		err = errors.Join(err, os.WriteFile(unprovenPath(StateDir), nil, 0o600))
	}
	if errors.Is(err, errBusy) && inPlace {
		step("the self-test could not run, the server is too busy: repeat this command later")
	} else if errors.Is(err, errBusy) {
		return nil, errors.New("the self-test could not run, the server is too busy: it is installed but gets no tasks until this command is repeated and passes")
	} else if err != nil {
		return nil, fmt.Errorf("self-test: %w", err)
	}
	if err := os.Remove(unprovenPath(StateDir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if !res.Changed {
		step("nothing to change")
	}
	return res, nil
}

// agentActive asks systemd now. No answer is not a no.
func agentActive() (bool, error) {
	out, err := sh("systemctl", "is-active", "berth.service")
	switch out = strings.TrimSpace(out); out {
	case "active", "reloading":
		return true, nil
	case "inactive", "failed", "activating", "deactivating", "maintenance", "unknown":
		return false, nil
	}
	return false, fmt.Errorf("systemd does not say whether the agent runs: %q, %v", out, err)
}

// runsProgram says whether the agent that runs is surely this very program.
func runsProgram(bin []byte) bool {
	pid, err := sh("systemctl", "show", "-p", "MainPID", "--value", "berth.service")
	n, e := strconv.Atoi(pid)
	return err == nil && e == nil && n > 0 && same("/proc/"+pid+"/exe", bin)
}

func same(path string, want []byte) bool {
	b, err := os.ReadFile(path)
	return err == nil && bytes.Equal(b, want)
}

func trySwap(bin string) error {
	return localCall("POST", "/v1/swap?try=1&bin="+url.QueryEscape(bin), nil, nil)
}

// swapAgent replaces the agent while tasks run. It answers only if that has failed.
func swapAgent() error {
	var before, after api.ServerStatus
	if err := localCall("GET", "/v1/status", nil, &before); err != nil {
		return err
	}
	step("replacing the agent, %d tasks go on", len(before.Boxes))
	err := localCall("POST", "/v1/swap?bin="+url.QueryEscape(BinPath), nil, nil)
	if err == nil || api.CodeOf(err) != "" {
		return fmt.Errorf("the agent on the server is still the one before, and works: %w", cmp.Or(err, errors.New("it gave no reason")))
	}
	if err := waitAgent(); err != nil {
		return fmt.Errorf("the new agent does not answer: %w", err)
	}
	if err := localCall("GET", "/v1/status", nil, &after); err != nil {
		return err
	}
	if after.Swapped != before.Swapped+1 {
		return errors.New("the new agent could not go on and has started anew: the tasks that ran are lost")
	}
	return nil
}

func preflight() error {
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		return errors.New("berth needs a server with systemd")
	}
	b, _ := os.ReadFile("/sys/fs/cgroup/cgroup.controllers")
	for _, c := range []string{"cpu", "cpuset", "memory", "io", "pids"} {
		if !slices.Contains(strings.Fields(string(b)), c) {
			return fmt.Errorf("berth needs cgroup v2 with the %s controller", c)
		}
	}
	var u syscall.Utsname
	_ = syscall.Uname(&u)
	var rel []byte
	for _, c := range u.Release {
		if c == 0 {
			break
		}
		rel = append(rel, byte(c))
	}
	var maj, min int
	if _, err := fmt.Sscanf(string(rel), "%d.%d", &maj, &min); err != nil || maj < 5 || maj == 5 && min < 19 {
		return fmt.Errorf("berth needs Linux 5.19 or newer, this is %s", rel)
	}
	if _, err := exec.LookPath("apt-get"); err != nil {
		return errors.New("only Debian and Ubuntu servers are supported")
	}
	return nil
}

func memTotalMB() int { return int(keyed("/proc/meminfo")["MemTotal"] >> 10) }

// sizeFor is a size of the server: the one that was asked for, else the one it has, else the default.
func sizeFor(old *Config, class string, cur, want, normal int) int {
	switch {
	case want != 0:
		return want
	case old != nil && cur != 0 && old.Class == class:
		return cur
	}
	return normal
}

// lookFirst makes the first changes, but only on a server that can give what is asked of it.
func lookFirst(path string, o SetupOptions, cores, total int, change func() error) (*Config, error) {
	old, err := LoadConfig(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if _, err := planSizes(old, o, cores, total); err != nil {
		return nil, err
	}
	return old, change()
}

// planSizes is the class, the cores and the memory of the server. It only looks.
func planSizes(old *Config, o SetupOptions, cores, total int) (*Config, error) {
	c := &Config{Class: "primary", Port: api.DefaultPort, Interface: "tailscale0", Images: DefaultImages}
	if old != nil {
		*c = *old
	}
	c.Class = cmp.Or(o.Class, c.Class)
	normal := cores - max(1, cores/16)
	if c.Class == "guest" {
		normal = max(1, cores/4)
	}
	c.CPU = sizeFor(old, c.Class, c.CPU, o.CPU, normal)
	if c.CPU < 1 || c.CPU > cores {
		return nil, fmt.Errorf("the machine has %d cores, and tasks cannot get %d of them", cores, c.CPU)
	}
	c.MemMB = sizeFor(old, c.Class, c.MemMB, o.MemMB, memoryFor(c.Class, total))
	if old == nil || old.Class != c.Class || old.MemMB != c.MemMB {
		c.DiskFirst = c.Class == "primary" && smallServer(total)
	}
	return c, checkMemory(c.Class, c.MemMB, total)
}

func plan(old *Config, o SetupOptions) (*Config, error) {
	c, err := planSizes(old, o, runtime.NumCPU(), memTotalMB())
	if err != nil {
		return nil, err
	}
	if o.Name != "" {
		if old != nil && old.Name != o.Name {
			return nil, fmt.Errorf("this server is already set up as %q", old.Name)
		}
		c.Name = o.Name
	}
	if o.Port != 0 {
		c.Port = o.Port
	}
	if o.NoTailscale {
		c.Interface = ""
	} else if o.InstallTailscale || len(o.Peers) > 0 {
		c.Interface = "tailscale0"
	}
	for _, p := range o.Peers {
		c.Peers = slices.DeleteFunc(slices.Clone(c.Peers), func(q Peer) bool { return q.Name == p.Name })
		c.Peers = append(c.Peers, p)
	}
	slices.SortFunc(c.Peers, func(a, b Peer) int { return strings.Compare(a.Name, b.Name) })
	for _, i := range o.Images {
		if !slices.Contains(c.Images, i) {
			c.Images = append(slices.Clone(c.Images), i)
		}
	}
	guest := c.Class == "guest"
	os.Remove(PoolImage + ".new") // from a setup that was interrupted
	var st syscall.Statfs_t
	if err := syscall.Statfs(StateDir, &st); err != nil {
		return nil, err
	}
	free, disk := int(st.Bavail*uint64(st.Bsize)>>30), int(st.Blocks*uint64(st.Bsize)>>30)
	if fi, err := os.Stat(PoolImage); err == nil {
		have := int(fi.Size() >> 30)
		c.DiskGB = max(have, o.Disk) // it can grow, see makePool
		if o.Disk != 0 && o.Disk < have {
			return nil, fmt.Errorf("the pool is already %d GB: to make it smaller, remove the server and add it again", have)
		}
		free += have
	} else {
		c.DiskGB = o.Disk
		if c.DiskGB == 0 && guest {
			c.DiskGB = max(20, free/5)
		} else if c.DiskGB == 0 {
			c.DiskGB = max(20, free-disk*15/100) // the server is there for berth alone
		}
	}
	if free-c.DiskGB < disk/7 && (old == nil || c.DiskGB > old.DiskGB) {
		return nil, fmt.Errorf("a pool of %d GB would leave less than 15%% of the disk free (%d of %d GB are free now, the pool included)", c.DiskGB, free, disk)
	}
	if c.Subnet == "" {
		n, err := PickSubnet()
		if err != nil {
			return nil, err
		}
		c.Subnet = n
	}
	h := sha256.Sum256([]byte(containerfile))
	c.BaseTag = BaseImage + ":" + hex.EncodeToString(h[:6])
	return c, c.Validate()
}

// weight is the share of the processor and the disk against the 100 of the services.
func weight(c *Config) int {
	if c.Class == "guest" {
		return 1
	}
	return 50
}

// topSliceUnit holds the slice of the tasks and nothing else. A weight counts only among
// neighbours, and the neighbours of the server's services are the slices at the top. The
// agent has a slice of its own, or it could not stop tasks in time on a busy machine.
func topSliceUnit(c *Config) string {
	return fmt.Sprintf("[Unit]\nDescription=Everything that runs for berth's tasks\n\n[Slice]\nCPUAccounting=yes\nCPUWeight=%d\nIOAccounting=yes\nIOWeight=%d\n", weight(c), weight(c))
}

// The memory the agent needs to act stays in memory when there is little left.
const agentSliceUnit = "[Unit]\nDescription=The agent of berth\n\n[Slice]\nMemoryAccounting=yes\nMemoryMin=64M\n"

// podman sets no device rules for a container with its own user ids, and a layer of an image can
// bring the node of a disk. closed leaves null, zero, full, random and urandom; the terminals
// come on top. The rules of the slice hold for every task in it, whoever starts it.
const sliceDevices = "DevicePolicy=closed\nDeviceAllow=char-pts rw\nDeviceAllow=/dev/tty rw\nDeviceAllow=/dev/ptmx rw\n"

func sliceUnit(c *Config) string {
	w := weight(c)
	disk := ""
	if c.Class == "guest" {
		// Weights mean nothing to most virtual disks. With 150 MB/s of writes by tasks a
		// database beside them answered 2.5 times slower, with 50 it did not notice.
		disk = "IOReadBandwidthMax=" + StateDir + " 150M\nIOWriteBandwidthMax=" + StateDir + " 50M\n"
	}
	// The whole slice is capped too: a mistake in the agent cannot take more.
	return fmt.Sprintf(`[Unit]
Description=Tasks of berth

[Slice]
CPUAccounting=yes
CPUQuota=%d%%
CPUWeight=%d
IOAccounting=yes
IOWeight=%d
%sMemoryAccounting=yes
MemoryMax=%dM
MemorySwapMax=0
TasksMax=100000
%s`, c.CPU*100, w, w, disk, c.MemMB+512, sliceDevices)
}

func serviceUnit() string {
	return `[Unit]
Description=berth agent: runs tasks for the fleet
After=network-online.target tailscaled.service nftables.service docker.service
Wants=network-online.target

[Service]
ExecStart=` + BinPath + ` agent
Slice=berthd.slice
MemoryMin=64M
Restart=always
RestartSec=2
KillMode=mixed
TimeoutStopSec=120
OOMScoreAdjust=-900
OOMPolicy=continue
LimitNOFILE=1048576
TasksMax=infinity

[Install]
WantedBy=multi-user.target
`
}

// packageStates has dpkg's letter for each package it knows: i is installed, c is removed but
// for its settings, others are of work that was cut short.
func packageStates() (map[string]byte, error) {
	out, err := sh("dpkg-query", "-W", "-f", "${db:Status-Abbrev} ${Package}\n")
	if err != nil {
		return nil, err
	}
	m := map[string]byte{}
	for l := range strings.Lines(out) {
		f := strings.Fields(l)
		if len(f) != 2 || len(f[0]) < 2 {
			continue
		}
		switch st := f[0][1]; st {
		case 'n':
		case 't', 'W': // installed, another package has yet to take note of it
			m[f[1]] = 'i'
		default:
			m[f[1]] = st
		}
	}
	return m, nil
}

// installPackages adds what is missing, never upgrades or removes anything, and writes
// down what it added so that removal can undo exactly that.
func installPackages() error {
	if err := settlePackages(); err != nil {
		return err
	}
	before, err := packageStates()
	if err != nil {
		return err
	}
	var miss []string
	for _, p := range needed {
		if before[p] != 'i' {
			miss = append(miss, p)
		}
	}
	if len(miss) > 0 {
		var absent []string // what podman will create outside berth's own directories
		for _, d := range podmanDirs {
			if _, err := os.Lstat(d); errors.Is(err, os.ErrNotExist) && before["podman"] != 'i' {
				absent = append(absent, d)
			}
		}
		step("installing %s", strings.Join(miss, " "))
		if _, err := sh("apt-get", "update", "-qq"); err != nil {
			step("apt-get update: %v", err)
		}
		install := append([]string{"install", "-y", "-qq", "--no-install-recommends", "--no-upgrade", "--no-remove"}, miss...)
		sim, err := sh("apt-get", append([]string{"-s"}, install...)...)
		if err != nil {
			return err
		}
		var added []string
		for l := range strings.Lines(sim) {
			f := strings.Fields(l)
			if len(f) < 3 || f[0] != "Inst" {
				continue
			}
			if before[f[1]] == 'i' {
				return fmt.Errorf("apt would also change %s, which this server already has: update the server's packages yourself and repeat", f[1])
			}
			added = append(added, f[1])
		}
		// Written down before the work: it may be cut short.
		f, err := os.OpenFile(packagesPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		fmt.Fprintln(f, strings.Join(append(slices.Clone(added), absent...), "\n"))
		if err := errors.Join(f.Sync(), f.Close()); err != nil {
			return err
		}
		if err := aptGet(install...); err != nil {
			return err
		}
	}
	if err := os.Remove(aptNotePath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// From the list and not from this run: the one before may have been cut short.
	_, err = os.Lstat(unitsNotePath)
	if b, _ := os.ReadFile(packagesPath); err != nil && slices.Contains(strings.Fields(string(b)), "podman") {
		// berth calls podman directly; its services would only be extra surface. Only once:
		// whoever turns them on later needs them.
		_, _ = sh("systemctl", "disable", "--now", "podman.socket", "podman.service", "podman-auto-update.timer", "podman-restart.service",
			"podman-auto-update.service", "podman-clean-transient.service")
		// Stopping it without a single container counts as a failure.
		_, _ = sh("systemctl", "reset-failed", "podman-restart.service")
		if err := os.WriteFile(unitsNotePath, nil, 0o600); err != nil {
			return err
		}
	}
	raw, err := exec.Command("podman", "--version").Output()
	if err != nil {
		return fmt.Errorf("podman --version: %w", err)
	}
	out := strings.TrimPrefix(strings.TrimSpace(string(raw)), "podman version ")
	var maj, min int
	if _, err := fmt.Sscanf(out, "%d.%d", &maj, &min); err != nil || maj < 4 || maj == 4 && min < 3 {
		return fmt.Errorf("berth needs podman 4.3 or newer, this system offers %s (Ubuntu 24.04 or Debian 12 is enough)", out)
	}
	return nil
}

func makePool(cfg *Config) error {
	if fi, err := os.Stat(PoolImage); err == nil {
		if have := int(fi.Size() >> 30); have < cfg.DiskGB {
			// The agent sees the new size when it mounts the pool: XFS grows in use.
			step("growing the pool from %d to %d GB", have, cfg.DiskGB)
			if _, err := sh("fallocate", "-l", fmt.Sprintf("%dG", cfg.DiskGB), PoolImage); err != nil {
				return err
			}
		}
		return nil
	}
	step("making a %d GB pool for everything berth stores", cfg.DiskGB)
	tmp := PoolImage + ".new"
	os.Remove(tmp)
	// Allocated in full, so berth can never surprise the server's other services.
	if _, err := sh("fallocate", "-l", fmt.Sprintf("%dG", cfg.DiskGB), tmp); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		return err
	}
	// XFS makes files in its groups side by side, but within one only in turn. The usual
	// four are too few for package managers: with 32 they write files three times faster.
	groups := fmt.Sprintf("agcount=%d", min(32, max(4, cfg.DiskGB/4)))
	if _, err := sh("mkfs.xfs", "-q", "-s", "size=4096", "-d", groups, tmp); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, PoolImage)
}

// seccompProfile is the distribution's profile for containers without the calls that
// make new namespaces and mounts, or that have a long record of kernel bugs. A task has
// no use for them, and nested namespaces would give it every capability inside.
func seccompProfile() ([]byte, error) {
	b, err := os.ReadFile("/usr/share/containers/seccomp.json")
	if err != nil {
		return nil, err
	}
	var p map[string]any
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, fmt.Errorf("seccomp.json: %w", err)
	}
	drop := strings.Fields(`clone clone3 setrlimit prlimit64 socket socketpair socketcall unshare setns mount umount umount2 pivot_root mount_setattr move_mount open_tree
		fsopen fsconfig fsmount fspick io_uring_setup io_uring_enter io_uring_register userfaultfd
		keyctl add_key request_key bpf perf_event_open`)
	rules, _ := p["syscalls"].([]any)
	var out []any
	for _, r := range rules {
		m, _ := r.(map[string]any)
		{
			names, _ := m["names"].([]any)
			names = slices.DeleteFunc(names, func(n any) bool { s, _ := n.(string); return slices.Contains(drop, s) })
			if len(names) == 0 {
				continue
			}
			m["names"] = names
		}
		out = append(out, m)
	}
	if len(out) < 5 || p["defaultAction"] != "SCMP_ACT_ERRNO" {
		return nil, errors.New("seccomp.json of this system has an unknown form")
	}
	// Native calls only. The 32-bit ones include socketcall, whose arguments a filter cannot
	// see: libseccomp would let all of it through along with the first allowed socket.
	arches, _ := p["archMap"].([]any)
	for _, a := range arches {
		if m, _ := a.(map[string]any); m != nil {
			m["subArchitectures"] = []string{}
		}
	}
	if len(arches) == 0 || p["architectures"] != nil {
		return nil, errors.New("seccomp.json of this system has an unknown form")
	}
	const newNamespaces = 0x7e020000
	// The kernel reads only the low half of these arguments, so only that half is compared.
	is := func(index, value int) any {
		return map[string]any{"index": index, "value": 0xffffffff, "valueTwo": value, "op": "SCMP_CMP_MASKED_EQ"}
	}
	allow := func(name string, args ...any) {
		out = append(out, map[string]any{"names": []string{name}, "action": "SCMP_ACT_ALLOW", "args": args})
	}
	// RLIMIT_CORE stays what podman set: a call to change it does nothing. Reading is fine.
	const rlimitCore = 4
	for r := range 16 {
		if r != rlimitCore {
			allow("prlimit64", is(1, r))
			allow("setrlimit", is(0, r))
		}
	}
	null := func(op string) any { return map[string]any{"index": 2, "value": 0, "valueTwo": 0, "op": op} }
	allow("prlimit64", is(1, rlimitCore), null("SCMP_CMP_EQ"))
	// Sockets of the usual kinds only. Others reach the server past the firewall (vsock) or
	// make the kernel load modules that hardly anybody looks after.
	const unix, inet, inet6, netlink = 1, 2, 10, 16
	allow("socket", is(0, unix))
	allow("socketpair", is(0, unix))
	for _, family := range []int{inet, inet6} {
		for _, proto := range []int{0, 1, 6, 17, 58} { // any, ICMP, TCP, UDP, ICMPv6
			for _, kind := range []int{1, 2} { // stream, datagram; the flags above are free
				allow("socket", is(0, family), map[string]any{"index": 1, "value": 0xf, "valueTwo": kind, "op": "SCMP_CMP_MASKED_EQ"}, is(2, proto))
			}
		}
	}
	allow("socket", is(0, netlink), is(2, 0))  // addresses and routes
	allow("socket", is(0, netlink), is(2, 15)) // device events
	refuse := func(errno int, args ...any) {
		out = append(out, map[string]any{"names": []string{"socket"}, "action": "SCMP_ACT_ERRNO", "errnoRet": errno, "args": args})
	}
	// Programs that can do without a kind of socket look for these very errors. useradd, su
	// and with them many packages give up unless the audit log is refused like this.
	refuse(int(syscall.EINVAL), is(0, netlink), is(2, 9))
	for family := range 47 {
		if !slices.Contains([]int{unix, inet, inet6, netlink}, family) {
			refuse(int(syscall.EAFNOSUPPORT), is(0, family))
		}
	}
	p["syscalls"] = append(out,
		map[string]any{"names": []string{"clone"}, "action": "SCMP_ACT_ALLOW",
			"args": []any{map[string]any{"index": 0, "value": newNamespaces, "valueTwo": 0, "op": "SCMP_CMP_MASKED_EQ"}}},
		map[string]any{"names": []string{"prlimit64"}, "action": "SCMP_ACT_ERRNO", "errnoRet": 0, "args": []any{is(1, rlimitCore), null("SCMP_CMP_NE")}},
		map[string]any{"names": []string{"setrlimit"}, "action": "SCMP_ACT_ERRNO", "errnoRet": 0, "args": []any{is(0, rlimitCore)}},
		// Its flags are behind a pointer, so it cannot be filtered: libc falls back to clone.
		map[string]any{"names": []string{"clone3"}, "action": "SCMP_ACT_ERRNO", "errnoRet": 38})
	return json.MarshalIndent(p, "", " ")
}

func buildBase(cfg *Config, res *SetupResult) error {
	tag := cfg.BaseTag
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	if _, err := run(podmanCmd(ctx, "image", "exists", tag)); err == nil {
		return nil
	}
	step("building the base image (a few minutes)")
	res.Changed = true
	dir, err := os.MkdirTemp(PoolDir+"/tmp", "build")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	cmd := podmanCmd(ctx, "build", "--quiet", "--network", "host", "--cgroup-parent", JobsSlice,
		"--memory", fmt.Sprint(min(cfg.MemMB, 4096))+"m", "--tag", tag, "--file", "-", dir)
	cmd.Stdin = strings.NewReader(containerfile)
	if _, err := run(aside(cmd)); err != nil {
		return fmt.Errorf("base image: %w", err)
	}
	// Older base images and build stages.
	out, _ := run(podmanCmd(ctx, "images", "--format", "{{.Repository}}:{{.Tag}}"))
	for i := range strings.FieldsSeq(out) {
		if i != tag && strings.HasPrefix(i, BaseImage+":") {
			_, _ = run(podmanCmd(ctx, "rmi", i))
		}
	}
	// The images it was built from: their layers stay as long as the base needs them.
	// By force, for they can have several names: that takes the containers on them along.
	if err := shutDoors(); err != nil {
		step("the images it was built from stay: %v", err)
		return nil
	}
	ids, _ := run(podmanCmd(ctx, "images", "--digests", "--format", "{{.ID}} {{.Digest}}"))
	for l := range strings.Lines(ids) {
		if f := strings.Fields(l); len(f) == 2 && strings.Contains(containerfile, f[1]) {
			_, _ = run(podmanCmd(ctx, "rmi", "--force", f[0]))
		}
	}
	_, _ = run(podmanCmd(ctx, "image", "prune", "--force"))
	return nil
}

// ---- talking to the local agent ----

func localClient() *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", SocketPath)
	}}}
}

func localCall(method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, "http://berth"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set(api.Header, "1")
	res, err := localClient().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		f := &api.Fail{}
		if json.NewDecoder(res.Body).Decode(f) != nil {
			return errors.New(res.Status)
		}
		return f
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// localStatus asks the agent here, which may be just starting.
func localStatus(s *api.ServerStatus) (err error) {
	for range 10 {
		if err = localCall("GET", "/v1/status", nil, s); err == nil {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return err
}

func runningBoxes() (int, error) {
	var s api.ServerStatus
	if err := localStatus(&s); err != nil {
		return 0, err
	}
	if len(s.Boxes) == 0 && s.Machine.DiskReserved > 0 {
		return 1, nil // over, but its files are still being deleted: a restart would wait for that
	}
	n := 0
	for _, b := range s.Boxes {
		if b.Client != "root" || b.Agent != "self-test" { // left by a setup that was cut short
			n++
		}
	}
	return n, nil
}

func waitAgent() error {
	var err error
	for range 60 {
		if err = localCall("GET", "/v1/status", nil, nil); err == nil {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return err
}

// Probe runs a real task and proves from inside that the internet is reachable and the
// server, its neighbours and the tailnet are not.
//
// errBusy means that a guest's own services needed the machine: nothing was learned.
func Probe(cfg *Config) error {
	var st api.ServerStatus
	if err := localCall("GET", "/v1/status", nil, &st); err != nil {
		return err
	}
	if st.Machine.State == "pressured" {
		return errBusy
	}
	var b api.Box
	foreign := false
	err := localCall("POST", "/v1/box", api.BoxRequest{RequestID: "probe-" + newID(), Agent: "self-test", Project: "berth", Command: "self-test",
		Image: BaseName, CPU: 1, MemMB: probeMB, DiskGB: 1, Foreign: &foreign}, &b)
	if api.CodeOf(err) == "full" {
		if _, err := os.Lstat(unprovenPath(StateDir)); err == nil {
			return errBusy
		}
		step("skipping the self-test: the server is full")
		return nil
	}
	if api.CodeOf(err) == "pressured" {
		return errBusy
	}
	if err != nil {
		return err
	}
	defer localCall("DELETE", "/v1/box/"+b.ID+"?done=1", nil, nil)
	for range 6 {
		if err := localCall("GET", "/v1/box/"+b.ID+"?wait=20", nil, &b); api.CodeOf(err) == "pressured" {
			return errBusy
		} else if err != nil {
			return err
		}
		if b.State != "creating" {
			break
		}
	}
	gw := strings.TrimSuffix(cfg.Subnet, "0/16") + "1"
	closed := []string{gw + ":22", gw + ":80", "169.254.169.254:80", azureHost + ":80", "100.100.100.100:80", "100.100.100.100:53"}
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		ip, _, _ := net.ParseCIDR(a.String())
		if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.String() == gw {
			continue
		}
		closed = append(closed, net.JoinHostPort(ip.String(), "22"), net.JoinHostPort(ip.String(), fmt.Sprint(cfg.Port)))
	}
	cmd := "set -e; test \"$(nproc)\" = 1; grep -q 'NoNewPrivs:.1' /proc/self/status; test \"$(id -u)\" = 1000; " +
		"ulimit -S -c 0; grep -Eq '^Max core file size +1 +1 ' /proc/self/limits; test \"$(cat /proc/self/oom_score_adj)\" = 1000; ! unshare -Ur true 2>/dev/null; " +
		helper + " box-probe-calls; if timeout -s KILL 2 " + helper + " box-probe-32 2>/dev/null; then echo 32-bit calls are open; exit 1; fi; " +
		"node -v; go version; pnpm -v; curl -sS -m 10 -o /dev/null https://registry.npmjs.org/left-pad; " +
		helper + " box-probe " + strings.Join(closed, " ")
	var e api.ExecReply
	if err := localCall("POST", "/v1/box/"+b.ID+"/exec", api.ExecRequest{Command: cmd, TimeoutS: 60}, &e); err != nil {
		return err
	}
	req, _ := http.NewRequest("GET", "http://berth/v1/log/"+e.ID+"?follow=1", nil)
	req.Header.Set(api.Header, "1")
	res, err := localClient().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	var out strings.Builder
	r := bufio.NewReader(res.Body)
	for {
		k, p, err := api.ReadFrame(r)
		if err != nil {
			return err
		}
		if k == api.FrameExit {
			var d api.Done
			_ = json.Unmarshal(p, &d)
			if d.Result == "evicted" {
				return errBusy
			}
			if d.Result != "ok" {
				return fmt.Errorf("%s, exit code %d\n%s", d.Result, d.ExitCode, out.String())
			}
			step("self-test passed: the internet is reachable, %d private addresses are not", len(closed))
			return nil
		}
		if k != api.FramePing {
			out.Write(p)
		}
	}
}

// ---- Tailscale ----

func joinTailnet(o SetupOptions) error {
	if out, err := exec.Command("tailscale", "status", "--json").Output(); err == nil {
		var st struct{ BackendState string }
		if json.Unmarshal(out, &st) == nil && st.BackendState == "Stopped" {
			return errors.New("Tailscale is set up on this server but switched off: switch it on there (tailscale up), so that its settings stay as they are, and repeat")
		}
	}
	if _, err := exec.LookPath("tailscale"); err != nil {
		step("installing Tailscale from its own package repository")
		rel := map[string]string{}
		b, _ := os.ReadFile("/etc/os-release")
		for l := range strings.Lines(string(b)) {
			k, v, _ := strings.Cut(strings.TrimSpace(l), "=")
			rel[k] = strings.Trim(v, `"`)
		}
		id, code := rel["ID"], rel["VERSION_CODENAME"]
		if (id != "ubuntu" && id != "debian") || !api.NameRe.MatchString(code) {
			return fmt.Errorf("install Tailscale by hand on %s %s", id, code)
		}
		base := "https://pkgs.tailscale.com/stable/" + id + "/" + code
		for _, f := range [][2]string{{base + ".noarmor.gpg", "/usr/share/keyrings/tailscale-archive-keyring.gpg"}, {base + ".tailscale-keyring.list", "/etc/apt/sources.list.d/tailscale.list"}} {
			if _, err := sh("curl", "-fsSL", "--proto", "=https", "-o", f[1], f[0]); err != nil {
				return err
			}
		}
		if err := os.WriteFile(tsNotePath, nil, 0o600); err != nil {
			return err
		}
		if _, err := sh("apt-get", "update", "-qq"); err != nil {
			return err
		}
		if _, err := sh("apt-get", "install", "-y", "-qq", "--no-upgrade", "--no-remove", "tailscale"); err != nil {
			return err
		}
	}
	if _, _, err := interfaceAddr("tailscale0"); err == nil {
		if !hasServerTag() {
			step("this server is in the tailnet without " + serverTag + ": the policy for the fleet does not cover it")
		}
		return nil
	}
	// The server only answers: it takes no routes and no DNS from the tailnet.
	args := []string{"up", "--accept-dns=false", "--accept-routes=false", "--timeout=10m"}
	if o.LoginServer != "" {
		args = append(args, "--login-server="+o.LoginServer)
	}
	if o.AuthKeyFile != "" {
		args = append(args, "--auth-key=file:"+o.AuthKeyFile)
	} else {
		step("open the link below to let this server into the tailnet")
	}
	up := func(extra ...string) (string, error) {
		var said bytes.Buffer
		cmd := exec.Command("tailscale", append(args, extra...)...)
		cmd.Stdout, cmd.Stderr = os.Stderr, io.MultiWriter(os.Stderr, &said)
		err := cmd.Run()
		return said.String(), err
	}
	said, err := up("--advertise-tags=" + serverTag)
	if err != nil && o.AuthKeyFile != "" && strings.Contains(said, "requested tags") {
		// headscale takes the tag from the key and refuses to be asked for it.
		_, err = up("--advertise-tags=")
	}
	if err != nil {
		return fmt.Errorf("tailscale up: %w", err)
	}
	for range 20 {
		if _, _, err := interfaceAddr("tailscale0"); err == nil {
			if !hasServerTag() {
				// Without the tag the server would count as one of the owner's own machines.
				_, _ = sh("tailscale", "logout")
				return fmt.Errorf("the server joined without %s and was logged out again: use a key made for that tag", serverTag)
			}
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return errors.New("tailscale is up but tailscale0 has no address")
}

// serverTag is what the tailnet policy knows fleet servers by.
const serverTag = "tag:berth"

func hasServerTag() bool {
	b, err := exec.Command("tailscale", "status", "--json").Output()
	var st struct{ Self struct{ Tags []string } }
	return err == nil && json.Unmarshal(b, &st) == nil && slices.Contains(st.Self.Tags, serverTag)
}

// ---- removal ----

// Teardown removes everything setup made. It keeps going after an error and reports all
// of them, so a second run can finish the job. name, if not empty, is what the caller
// takes this server for.
func Teardown(name string, force, keepPackages bool) error {
	if os.Getuid() != 0 {
		return errors.New("teardown needs root")
	}
	if err := takeTurn(); err != nil {
		return err
	}
	if c, err := LoadConfig(ConfigPath); err == nil && name != "" && c.Name != name {
		return fmt.Errorf("this server is set up as %q, not %q: nothing was removed", c.Name, name)
	}
	if n, _ := runningBoxes(); n > 0 && !force {
		return fmt.Errorf("%d tasks are running: wait for them, or add --force", n)
	}
	if _, err := os.Lstat(StateDir); errors.Is(err, os.ErrNotExist) {
		if _, err := os.Lstat(unitPath); errors.Is(err, os.ErrNotExist) {
			step("berth is not installed here")
			return nil
		}
	}
	var errs []error
	try := func(name string, args ...string) {
		if _, err := sh(name, args...); err != nil {
			errs = append(errs, err)
		}
	}
	if _, err := os.Stat(unitPath); err == nil {
		step("stopping the agent")
		try("systemctl", "disable", "--now", "berth.service")
	}
	_, podErr := exec.LookPath("podman")
	if mounted(PoolDir) && podErr == nil {
		step("removing containers, network and images")
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if err := shutDoors(); err != nil {
			step("the containers go with the pool: %v", err)
		} else {
			_, _ = run(podmanCmd(ctx, "rm", "--all", "--force", "--time", "0"))
			_, _ = run(podmanCmd(ctx, "network", "rm", "--force", "berth"))
		}
	}
	_, _ = sh("systemctl", "stop", JobsSlice, "berthd.slice", "berth.slice")
	if _, err := exec.LookPath("nft"); err == nil {
		_, _ = nft("table inet berth\ndelete table inet berth\ntable bridge berth\ndelete table bridge berth\n", "-f", "-")
	}
	if _, err := net.InterfaceByName(Bridge); err == nil {
		try("ip", "link", "delete", Bridge)
	}
	for _, d := range []string{PoolDir, RunDir} {
		// podman mounts parts of these over themselves.
		out, _ := sh("findmnt", "-n", "-r", "-o", "TARGET")
		var under []string
		for m := range strings.FieldsSeq(out) {
			if m == d || strings.HasPrefix(m, d+"/") {
				under = append(under, m)
			}
		}
		slices.Sort(under)
		for _, m := range slices.Backward(under) {
			_, err := sh("umount", m)
			for n := 0; err != nil && n < 30 && holder(m) != ""; n++ {
				if n == 0 {
					step("waiting for %s, which reads %s", holder(m), m)
				}
				time.Sleep(time.Second) // most likely a backup
				_, err = sh("umount", m)
			}
			if err != nil {
				errs = append(errs, err)
			}
		}
		if mounted(d) {
			return errors.Join(append(errs, fmt.Errorf("%s is still in use by %s: nothing more was removed, run the removal again later", d, cmp.Or(holder(d), "something")))...)
		}
	}
	if b, err := os.ReadFile(packagesPath); err == nil {
		// Even if the packages stay: a removal that was cut short may still be at work on them.
		if err = settlePackages(); err == nil && !keepPackages {
			err = removePackages(strings.Fields(string(b)))
		}
		if err != nil {
			// The list of what to remove must survive for the next try.
			return errors.Join(append(errs, fmt.Errorf("packages: %w; the rest is kept, run the removal again", err))...)
		}
	}
	if _, err := os.Stat(fwdNotePath); err == nil {
		if who := routesForOthers(); who != "" {
			step("ip_forward stays on: %s may need it", who)
		} else if err := os.WriteFile(fwdPath, []byte("0"), 0); err != nil {
			errs = append(errs, err)
		}
	}
	if err := oldRatios(); err != nil {
		errs = append(errs, err)
	}
	if _, err := os.Stat(tsNotePath); err == nil {
		step("Tailscale stays: it may be your only way in. Remove it with: tailscale logout && apt-get purge tailscale")
	}
	step("removing files")
	for _, p := range []string{cniHold, unitPath, slicePath, topSlicePath, agentSlicePath} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	try("systemctl", "daemon-reload")
	_, _ = sh("systemctl", "reset-failed", "berth.service", "podman-restart.service")
	for _, d := range []string{StateDir, RunDir, filepath.Dir(ConfigPath)} {
		if err := os.RemoveAll(d); err != nil {
			errs = append(errs, err)
		}
	}
	if err := os.Remove(BinPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// holder names a process that has something below dir open.
func holder(dir string) string {
	for _, pat := range []string{"/proc/[0-9]*/fd/*", "/proc/[0-9]*/cwd", "/proc/[0-9]*/root"} {
		links, _ := filepath.Glob(pat)
		for _, l := range links {
			if t, err := os.Readlink(l); err == nil && (t == dir || strings.HasPrefix(t, dir+"/")) {
				pid := strings.Split(l, "/")[2]
				name, _ := os.ReadFile("/proc/" + pid + "/comm")
				return strings.TrimSpace(string(name)) + " (pid " + pid + ")"
			}
		}
	}
	return ""
}

// turn is held by the one setup or removal at work on this server.
var turn *os.File

// takeTurn waits until no other setup or removal is at work. The one before may go on for a
// while after its connection broke. The lock is on a directory, so it leaves no file.
func takeTurn() error {
	f, err := os.Open("/var/lib/dpkg")
	if err != nil {
		return err
	}
	for n := 0; ; n++ {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			turn = f // until this process ends
			return nil
		}
		if n == 0 {
			step("waiting for another setup or removal on this server")
		}
		if n == 1200 || !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return fmt.Errorf("another setup or removal is at work on this server: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// aptUnit is the service that apt works in for berth. A connection that breaks does not end
// it, and once it has ended nothing of it is left: neither apt nor a dpkg without its apt.
const aptUnit = "berth-apt.service"

func asAptUnit(args ...string) error {
	// systemd keeps the name for a moment after the service before has ended.
	if err := waitForApt(); err != nil {
		return err
	}
	log := StateDir + "/apt.log"
	unit := []string{"--quiet", "--wait", "--collect", "--unit=" + aptUnit, "--property=StandardOutput=truncate:" + log, "--property=StandardError=inherit"}
	for _, e := range aptEnv {
		unit = append(unit, "--setenv="+e)
	}
	cmd := exec.Command("systemd-run", append(append(unit, "--"), args...)...)
	cmd.Env = podmanEnv()
	if turn != nil {
		// It may outlive this process and start the service only then.
		cmd.ExtraFiles = []*os.File{turn}
	}
	_, err := run(cmd)
	if err != nil {
		b, _ := os.ReadFile(log)
		err = fmt.Errorf("%s: %w: %s", args[0], err, bytes.TrimSpace(b[max(0, len(b)-2000):]))
	}
	return err
}

// aptGet notes what it is asked before it starts. The caller deletes the note when all is
// done, so a later run finds it if this one was cut short.
func aptGet(args ...string) error {
	f, err := os.OpenFile(aptNotePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	fmt.Fprintln(f, strings.Join(args, " "))
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	// The system may have its own apt at work.
	return asAptUnit(append([]string{"apt-get", "-o", "DPkg::Lock::Timeout=300"}, args...)...)
}

// purgeNoted has the packages that a removal before this one began to take away.
func purgeNoted() map[string]bool {
	b, _ := os.ReadFile(aptNotePath)
	m := map[string]bool{}
	for l := range strings.Lines(string(b)) {
		if f := strings.Fields(l); len(f) > 0 && f[0] == "purge" {
			for _, p := range f[1:] {
				m[p] = true
			}
		}
	}
	return m
}

// aptAtWork names whoever works on the packages now.
func aptAtWork() (string, error) {
	st, err := sh("systemctl", "show", "--property=LoadState", "--value", aptUnit)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(st) != "not-found" {
		return aptUnit, nil // systemd forgets it soon after its end, and its name is free then
	}
	// apt holds the first one, dpkg the second: it may have outlived its apt.
	for _, p := range []string{"/var/lib/dpkg/lock-frontend", "/var/lib/dpkg/lock"} {
		f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o640)
		if err != nil {
			return "", err
		}
		err = syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &syscall.Flock_t{Type: syscall.F_WRLCK})
		f.Close() // which gives the lock back
		if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EACCES) {
			return "another apt", nil
		} else if err != nil {
			return "", fmt.Errorf("%s: %w", p, err)
		}
	}
	return "", nil
}

func waitForApt() error {
	const patience = 10 * time.Minute
	for end := time.Now().Add(patience); ; time.Sleep(200 * time.Millisecond) {
		who, err := aptAtWork()
		if err != nil || who == "" {
			return err
		}
		if time.Now().After(end) {
			return fmt.Errorf("%s has been at work for %s", who, patience)
		}
	}
}

// settlePackages returns once nobody works on the packages, and lets dpkg end what an
// interrupted apt of ours began; apt refuses to work until then.
func settlePackages() error {
	if err := waitForApt(); err != nil {
		return err
	}
	if _, err := os.Stat(aptNotePath); err != nil {
		return nil
	}
	_ = asAptUnit("dpkg", "--configure", "-a") // apt says it better if this was not enough
	return waitForApt()
}

// changedSettings tells which of the package's files in /etc somebody has edited.
func changedSettings(pkg string) string {
	out, _ := sh("dpkg-query", "-W", "-f", "${Conffiles}\n", pkg)
	for l := range strings.Lines(out) {
		if f := strings.Fields(l); len(f) == 2 && len(f[1]) == md5.Size*2 {
			if b, err := os.ReadFile(f[0]); err == nil && fmt.Sprintf("%x", md5.Sum(b)) != f[1] {
				return f[0]
			}
		}
	}
	return ""
}

// forwardingDeclared names a settings file that turns on the passing of packets.
func forwardingDeclared() string {
	files := []string{"/etc/sysctl.conf", "/etc/ufw/sysctl.conf"}
	for _, d := range []string{"/etc", "/run", "/usr/local/lib", "/usr/lib"} {
		f, _ := filepath.Glob(d + "/sysctl.d/*.conf")
		files = append(files, f...)
	}
	for _, p := range files {
		b, _ := os.ReadFile(p)
		for l := range strings.Lines(string(b)) {
			k, v, _ := strings.Cut(l, "=")
			k = strings.ReplaceAll(strings.TrimLeft(strings.TrimSpace(k), "-"), "/", ".")
			v, _, _ = strings.Cut(v, "#")
			v, _, _ = strings.Cut(v, ";")
			if (k == "net.ipv4.ip_forward" || k == "net.ipv4.conf.all.forwarding") && strings.TrimSpace(v) == "1" {
				return p
			}
		}
	}
	return ""
}

// routesForOthers tells who else needs the server to pass packets on.
func routesForOthers() string {
	if p := forwardingDeclared(); p != "" {
		return p
	}
	ifs, _ := net.Interfaces()
	for _, i := range ifs {
		if a, _ := i.Addrs(); len(a) == 0 || i.Flags&net.FlagUp == 0 {
			continue // some appear by themselves with a kernel module
		}
		if _, err := os.Stat("/sys/class/net/" + i.Name + "/device"); err != nil && i.Name != "lo" && i.Name != "tailscale0" {
			return i.Name
		}
	}
	return ""
}

// removePackages takes away only what setup added, and only if nothing else needs it now.
func removePackages(added []string) error {
	have, err := packageStates()
	if err != nil {
		return err
	}
	begun := purgeNoted()
	ours := map[string]bool{}
	var list, dirs []string
	for _, p := range added {
		if slices.Contains(podmanDirs, p) {
			dirs = append(dirs, p)
		}
		// Only settings left: by the wish of somebody, unless it was a removal of ours.
		if st := have[p]; st != 0 && (st != 'c' || begun[p]) && !ours[p] {
			if f := changedSettings(p); f != "" {
				step("%s stays: %s was edited", p, f)
				continue
			}
			ours[p] = true
			list = append(list, p)
		}
	}
	podman := ours["podman"]
	if podman || begun["podman"] && have["podman"] == 0 {
		// Somebody may have started to use podman on their own since, or what shares its place.
		if own := strangersContainers(); own != "" {
			step("podman stays: %s is not berth's", own)
			return nil
		}
	}
	if len(list) == 0 {
		if begun["podman"] && have["podman"] == 0 {
			cleanAfterPodman(dirs)
		}
		return nil
	}
	if podman && have["podman"] == 'i' {
		for _, q := range [][]string{{"ps", "--all", "--quiet"}, {"images", "--all", "--quiet"}, {"volume", "ls", "--quiet"}} {
			if out, err := exec.Command("podman", q...).Output(); err != nil || len(bytes.TrimSpace(out)) > 0 {
				step("podman stays: it holds things that are not berth's")
				return nil
			}
		}
		_, _ = sh("systemctl", "stop", "podman-restart.service")
		_, _ = nft("", "delete", "table", "inet", "netavark")
		// netavark leaves its empty chains behind.
		_, _ = sh("sh", "-c", `for t in filter nat; do
  iptables-save -t $t 2>/dev/null | grep -E '^-A .*NETAVARK' | grep -vE '^-A NETAVARK' | sed 's/^-A/-D/' | while read -r r; do echo "$r" | xargs iptables -t $t; done
  for c in $(iptables-save -t $t 2>/dev/null | sed -nE 's/^:(NETAVARK[^ ]*).*/\1/p'); do iptables -t $t -F "$c"; done
  for c in $(iptables-save -t $t 2>/dev/null | sed -nE 's/^:(NETAVARK[^ ]*).*/\1/p'); do iptables -t $t -X "$c"; done
done`)
	}
	sim, err := sh("apt-get", append([]string{"purge", "-s"}, list...)...)
	if err != nil {
		return err
	}
	for l := range strings.Lines(sim) {
		if f := strings.Fields(l); len(f) > 1 && (f[0] == "Remv" || f[0] == "Purg") && !ours[f[1]] {
			step("packages stay: %s now depends on them", f[1])
			return nil
		}
	}
	if fi, err := os.Stat(cniDir); err == nil && fi.IsDir() && keepCNI(dirs) {
		// apt leaves a directory that is not empty. Teardown takes the file away.
		if err := os.WriteFile(cniHold, nil, 0o600); err != nil {
			return err
		}
	}
	step("removing packages: %s", strings.Join(list, " "))
	for range 2 {
		if err = aptGet(append([]string{"purge", "-y", "-qq", "-o", "DPkg::Options::=--force-remove-reinstreq"}, list...)...); err != nil {
			return err
		}
		if have, err = packageStates(); err != nil {
			return err
		}
		// Of one whose removal was cut short, the first purge leaves the settings.
		list = slices.DeleteFunc(list, func(p string) bool { return have[p] == 0 })
		if len(list) == 0 {
			break
		}
	}
	if podman || begun["podman"] && have["podman"] == 0 {
		cleanAfterPodman(dirs)
	}
	return os.Remove(aptNotePath)
}

// strangersContainers finds containers, images, volumes or secrets where podman keeps them
// when berth does not call it. Buildah and CRI-O use the same place, and it can be asked
// when podman itself is half gone.
func strangersContainers() string {
	const store = "/var/lib/containers/storage"
	for _, pat := range []string{"/home/*/.local/share/containers", store + "/volumes/*"} {
		if own, _ := filepath.Glob(pat); len(own) > 0 {
			return own[0]
		}
	}
	lists, _ := filepath.Glob(store + "/*/*.json")
	for _, p := range lists {
		b, err := os.ReadFile(p)
		if err != nil || !slices.Contains([]string{"", "[]", "{}", "null"}, string(bytes.TrimSpace(b))) {
			return p
		}
	}
	return ""
}

// keepCNI says whether containerd's directory must stay. A setup by an older berth did not
// write down whether it was there before.
func keepCNI(dirs []string) bool {
	_, err := exec.LookPath("containerd")
	return err == nil || !slices.Contains(dirs, cniDir)
}

// cleanAfterPodman removes what podman left. dirs did not exist before berth came.
func cleanAfterPodman(dirs []string) {
	os.Remove("/var/lib/systemd/timers/stamp-podman-auto-update.timer")
	// Debian's package leaves empty locks. Older ones are somebody else's.
	_, _ = sh("find", "/etc/containers", "/etc/cni", "-name", "*.lock", "-empty", "-newer", packagesPath, "-delete")
	for _, d := range dirs {
		switch {
		case strings.HasPrefix(d, "/etc/cni"):
			if !keepCNI(dirs) {
				_ = os.Remove(d)
			}
		case d == "/run/netns" || strings.HasPrefix(d, "/var/lib/cni"):
			_ = os.Remove(d)
		case d == "/etc/containers":
			// Settings that somebody wrote there since are not ours.
			_, _ = sh("find", d, "-depth", "-type", "d", "-empty", "-delete")
			if _, err := os.Lstat(d); err == nil {
				step("%s stays: it has files that are not berth's", d)
			}
		default:
			_, _ = sh("rm", "-rf", "--one-file-system", d)
		}
	}
}
