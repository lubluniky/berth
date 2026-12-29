package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

var tailnet = netip.MustParsePrefix("100.64.0.0/10")

// Main is `berth agent`, started by systemd as root.
func Main() error {
	if os.Getuid() != 0 {
		return errors.New("the agent runs as root, started by systemd")
	}
	cfg, err := LoadConfig(ConfigPath)
	if err != nil {
		return err
	}
	log.SetFlags(0)
	was, err := inherited()
	if err != nil {
		return fmt.Errorf("what the agent before has left: %w", err)
	}
	if was != nil {
		reapOthers(was)
	}
	if err := prepare(cfg); err != nil {
		return err
	}
	guard := &deviceGuard{}
	guard.watch("/dev/null")
	if err := guard.health(); err != nil {
		log.Printf("not taking tasks: %v", err)
	}
	if err := installConmon(); err != nil {
		return fmt.Errorf("install private devices helper: %w", err)
	}
	fw := &Firewall{Cfg: cfg, Restored: restoreNetwork}
	err = fw.Check()
	for n := 0; n < 5 && err != nil && was != nil; n++ { // to give up would end the tasks
		time.Sleep(2 * time.Second)
		err = fw.Check()
	}
	if err != nil {
		return err
	}
	pod := NewPodman(cfg)
	logs := filepath.Join(PoolDir, "logs")
	if was == nil {
		if err := ensureNetwork(cfg); err != nil {
			return err
		}
		// Logs are only reachable through memory, so old ones have no reader.
		os.RemoveAll(logs)
	}
	if err := os.MkdirAll(logs, 0o700); err != nil {
		return err
	}
	host := NewHost(cfg, fw)
	host.devices = guard
	a, err := open(cfg, pod, host, StateDir, logs, Cores(), was)
	if err != nil {
		return err
	}
	if err := pod.Sweep(); err != nil {
		return err
	}
	if err := a.KeepResults(filepath.Join(PoolDir, "results")); err != nil {
		return err
	}
	if err := a.KeepTrees(filepath.Join(PoolDir, "trees")); err != nil {
		log.Printf("no store for trees, they come as before: %v", err)
	} else {
		go a.trees.yield()
	}
	a.Hear(4 * time.Second) // clients who wait ask at least every 2.5
	var ul net.Listener
	if was != nil {
		ul = listener(was.Socket, "socket")
		listening.set(listener(was.Tailnet, "tailnet"), was.Address)
	}
	if ul == nil {
		os.Remove(SocketPath)
		old := syscall.Umask(0o177)
		ul, err = net.Listen("unix", SocketPath)
		syscall.Umask(old)
		if err != nil {
			return err
		}
	}
	listening.socket = ul
	if was != nil { // before anybody can ask for something
		a.resume()
		log.Printf("version %s goes on after %s, %s since the last word of the one before", api.Version, was.Version, time.Since(was.At).Round(time.Millisecond))
	}
	bad := make(chan error, 2)
	go func() { bad <- a.Serve(ul, true, nil) }()
	if cfg.Interface != "" {
		go a.serveTailnet(cfg)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	log.Printf("berth agent %s: %d cores, %d MB, %d GB for tasks", cfg.Name, cfg.CPU, cfg.MemMB, cfg.TaskDiskGB())
	if cfg.Class == "guest" {
		go func() {
			for {
				a.Guard()
				// Without tasks there is hardly anything to end. A new one ends the pause.
				pause := 100 * time.Millisecond
				if a.quiet() {
					pause = time.Second
				}
				select {
				case <-a.taken:
				case <-time.After(pause):
				}
			}
		}()
	}
	go a.rec.run()
	go a.rec.keep(a.recordPath())
	tick := time.NewTicker(2 * time.Second)
	for {
		select {
		case <-tick.C:
			fw.Distrust()
			a.Tick()
		case err := <-bad:
			return err
		case <-sig:
			if err := a.rec.save(a.recordPath()); err != nil {
				log.Printf("the record of the load was not saved: %v", err)
			}
			a.Shutdown("the agent on the server was stopped")
			return nil
		}
	}
}

// serveTailnet listens on the machine's Tailscale address and nowhere else, and follows
// that address when tailscaled restarts.
func (a *Agent) serveTailnet(cfg *Config) {
	id := &Tailscale{Socket: TailscaledSocket, Peers: cfg.Peers}
	var cur net.Listener
	var addr string
	said := ""
	say := func(s string) {
		if s != said {
			log.Print(s)
			said = s
		}
	}
	ended := make(chan net.Listener, 8)
	serve := func(l net.Listener) {
		_ = a.Serve(l, false, id)
		ended <- l
	}
	if cur, addr = listening.tailnet, listening.address; cur != nil {
		go serve(cur)
	}
	ended <- nil // look at once the first time
	wait := time.NewTicker(3 * time.Second)
	for {
		select {
		case l := <-ended:
			if l == cur { // the listener died by itself
				cur, addr = nil, ""
				listening.set(nil, "")
			}
		case <-wait.C:
		}
		ip, index, err := interfaceAddr(cfg.Interface)
		if err != nil {
			say("no link to the tailnet: " + err.Error())
			if cur != nil {
				cur.Close()
				cur, addr = nil, ""
				listening.set(nil, "")
			}
			continue
		}
		// The socket is bound to one interface by number: a restart of tailscaled makes a
		// new interface with the same name and address.
		want := net.JoinHostPort(ip, strconv.Itoa(cfg.Port)) + "%" + strconv.Itoa(index)
		if want == addr {
			continue
		}
		if cur != nil {
			cur.Close()
			cur, addr = nil, ""
			listening.set(nil, "")
		}
		lc := net.ListenConfig{KeepAlive: 15 * time.Second, Control: func(_, _ string, c syscall.RawConn) (err error) {
			// Linux would otherwise accept packets for this address from any interface.
			e := c.Control(func(fd uintptr) {
				err = syscall.SetsockoptString(int(fd), syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, cfg.Interface)
			})
			return errors.Join(e, err)
		}}
		l, err := lc.Listen(context.Background(), "tcp4", net.JoinHostPort(ip, strconv.Itoa(cfg.Port)))
		if err != nil {
			say("cannot listen on " + want + ": " + err.Error())
			continue
		}
		cur, addr = l, want
		say("listening on " + want + " (" + cfg.Interface + ")")
		listening.set(l, want)
		go serve(l)
	}
}

func interfaceAddr(name string) (string, int, error) {
	i, err := net.InterfaceByName(name)
	if err != nil {
		return "", 0, fmt.Errorf("%s: %w", name, err)
	}
	addrs, err := i.Addrs()
	if err != nil {
		return "", 0, err
	}
	for _, a := range addrs {
		if p, err := netip.ParsePrefix(a.String()); err == nil && tailnet.Contains(p.Addr()) {
			return p.Addr().String(), i.Index, nil
		}
	}
	return "", 0, fmt.Errorf("%s has no Tailscale address", name)
}

// aptEnv keeps the package manager from asking and from restarting anything.
var aptEnv = []string{"DEBIAN_FRONTEND=noninteractive", "NEEDRESTART_SUSPEND=1", "NEEDRESTART_MODE=l", "LANG=C.UTF-8"}

func sh(name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Env = append(podmanEnv(), aptEnv...)
	out, err := run(cmd)
	if err != nil {
		return out, fmt.Errorf("%s: %w", name, err)
	}
	return out, nil
}

func mounted(dir string) bool {
	_, err := sh("mountpoint", "-q", dir)
	return err == nil
}

// prepare mounts what the agent needs. It is safe to run again.
func prepare(cfg *Config) error {
	behindServices = cfg.Class == "guest"
	for _, d := range []string{StateDir, PoolDir, RunDir, StateDir + "/networks"} {
		if err := os.MkdirAll(d, 0o711); err != nil {
			return err
		}
	}
	if !mounted(RunDir) {
		// Its own small tmpfs: whatever happens here cannot fill the host's /run.
		if _, err := sh("mount", "-t", "tmpfs", "-o", "size=512m,mode=0711,nosuid,nodev", "berth", RunDir); err != nil {
			return err
		}
	}
	if !mounted(PoolDir) {
		// Direct I/O: without it every write is cached twice, once for the pool file.
		dev, err := sh("losetup", "--find", "--show", "--direct-io=on", "--sector-size", "4096", PoolImage)
		if err != nil {
			return err
		}
		// nosuid: a setuid file in a task's layer or cache means nothing to the host.
		// No nodev: XFS quota works through a device node that podman creates here.
		if _, err := sh("mount", "-t", "xfs", "-o", "prjquota,nosuid,noatime,logbsize=256k", dev, PoolDir); err != nil {
			_, _ = sh("losetup", "--detach", dev)
			return err
		}
	}
	if dev, err := sh("findmnt", "-n", "-o", "SOURCE", "--mountpoint", PoolDir); err == nil {
		dev = strings.TrimSpace(dev)
		if limit, _ := usageOf(PoolDir); limit>>10 < cfg.DiskGB-2 { // the file has grown
			_, err := sh("losetup", "--set-capacity", dev)
			if err == nil {
				_, err = sh("xfs_growfs", "-d", PoolDir)
			}
			if err != nil {
				return fmt.Errorf("the pool does not grow: %w", err)
			}
		}
		// The loop device goes away by itself on unmount.
		_, _ = sh("losetup", "--detach", dev)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(PoolDir, &st); err != nil {
		return err
	}
	// Bound the unwritten data of this one disk. With the kernel's default, one task
	// that writes fast fills its own memory limit with dirty pages and gets killed. But
	// not too tight: an install writes 300,000 small files to the package cache, and can
	// end long before a slow disk has them all.
	// And not as a hard limit (strict_limit): a kernel without 39ac99852fca ("raise wb_thresh
	// to prevent write blocking with strictlimit") then lets a new task leave next to nothing
	// unwritten while the pool was idle, and its first write waits up to half a minute for the
	// flusher. Written also when it is 0: the setting outlives the agent.
	unwritten := 256
	if cfg.Class != "guest" {
		unwritten = max(unwritten, cfg.MemMB/12)
	}
	bdi := fmt.Sprintf("/sys/class/bdi/%d:%d/", st.Dev>>8&0xfff, st.Dev&0xff|st.Dev>>12&^0xff)
	if _, err := os.Stat(bdi + "strict_limit"); err != nil {
		log.Print("disk write limit: needs Linux 6.2, left out")
	} else if err := os.WriteFile(bdi+"strict_limit", []byte("0"), 0); err != nil {
		log.Printf("disk write limit: %v", err)
	} else if err := os.WriteFile(bdi+"max_bytes", []byte(strconv.Itoa(unwritten<<20)), 0); err != nil {
		log.Printf("disk write limit: %v", err)
	}
	if err := oldRatios(); err != nil {
		log.Printf("write settings: %v", err)
	}
	return os.MkdirAll(PoolDir+"/tmp", 0o700)
}

// oldRatios takes back what earlier versions set: they let writers run until 60 % of the
// memory waited for the disk. On one disk with 251 GB of memory that is minutes of writing,
// and everybody waits. Only if nobody has set something else since.
func oldRatios() error {
	was, err := os.ReadFile(ratiosNotePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if now, _ := dirtyRatios(); now == "60 5" {
		if err := setDirtyRatios(string(was)); err != nil {
			return err
		}
	}
	return os.Remove(ratiosNotePath)
}

func dirtyRatios() (string, error) {
	all, err := os.ReadFile("/proc/sys/vm/dirty_ratio")
	if err != nil {
		return "", err
	}
	background, err := os.ReadFile("/proc/sys/vm/dirty_background_ratio")
	return strings.TrimSpace(string(all)) + " " + strings.TrimSpace(string(background)), err
}

// setDirtyRatios takes what dirtyRatios gives. A 0 means that the server's owner has set
// a limit in bytes, which writing a ratio would drop.
func setDirtyRatios(s string) error {
	all, background, _ := strings.Cut(s, " ")
	if now, err := dirtyRatios(); err != nil || strings.HasPrefix(now, "0 ") || strings.HasSuffix(now, " 0") {
		return err
	}
	// The kernel wants no order between the two.
	return errors.Join(
		os.WriteFile("/proc/sys/vm/dirty_background_ratio", []byte(background), 0),
		os.WriteFile("/proc/sys/vm/dirty_ratio", []byte(all), 0))
}

// networkWhole tells whether podman's own forwarding and address translation are still
// in place. Another firewall's restart (nftables, ufw, docker) may wipe them.
func networkWhole(cfg *Config) bool {
	if _, err := nft("", "list", "table", "inet", "netavark"); err == nil {
		return true
	}
	out, err := sh("iptables-save")
	return err != nil || strings.Contains(out, "-j NETAVARK_FORWARD") && strings.Contains(out, "-A POSTROUTING -s "+cfg.Subnet+" -j NETAVARK")
}

func restoreNetwork() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	log.Print("the network rules of running tasks were wiped: restoring them")
	if _, err := run(podmanCmd(ctx, "network", "reload", "--all")); err != nil {
		log.Printf("network reload: %v", err)
	}
}

func ensureNetwork(cfg *Config) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := run(podmanCmd(ctx, "network", "inspect", "--format", "{{range .Subnets}}{{.Subnet}}{{end}} {{.NetworkInterface}}", "berth")); err == nil {
		if out == cfg.Subnet+" "+Bridge {
			return nil
		}
		if err := shutDoors(); err != nil { // its containers go too
			return err
		}
		if _, err := run(podmanCmd(ctx, "network", "rm", "--force", "berth")); err != nil {
			return err
		}
	}
	if _, err := run(podmanCmd(ctx, "network", "create", "--subnet", cfg.Subnet, "--disable-dns", "berth")); err != nil {
		return err
	}
	// Podman before 4.4 has no flag for the name of the bridge, but keeps to the one here.
	path := StateDir + "/networks/berth.json"
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	net := map[string]any{}
	if err := json.Unmarshal(b, &net); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	net["network_interface"] = Bridge
	if b, err = json.MarshalIndent(net, "", "     "); err != nil {
		return err
	}
	if err := os.WriteFile(path+".new", b, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".new", path)
}
