package agent

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Firewall keeps tasks on the public internet only. It lives in its own nftables tables:
// a drop there is final whatever docker, ufw or podman decide later, and removing berth
// removes exactly these tables.
type Firewall struct {
	Cfg *Config
	// Restored repairs podman's part after somebody wiped the rules.
	Restored func()

	mu      sync.Mutex
	looked  time.Time
	fixing  atomic.Bool
	applied string // rules as the kernel printed them right after they were set
	at      time.Time
	err     error
	nets    string
	gen     uint32 // the kernel's number for the rules when they were last looked at
	listed  time.Time
	seen    string // networkNow at that time
}

// azureHost answers for the platform on every machine in Azure, credentials among it, and is a
// public address for all others.
const azureHost = "168.63.129.16"

var privateNets = []string{
	"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
	"192.0.0.0/24", "192.168.0.0/16", azureHost + "/32", "198.18.0.0/15", "224.0.0.0/3",
}

func hostNets() []string {
	seen := map[string]bool{}
	var out []string
	add := func(p netip.Prefix) {
		s := p.Masked().String()
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	var fixed []netip.Prefix
	for _, n := range privateNets {
		p := netip.MustParsePrefix(n)
		fixed = append(fixed, p)
		add(p)
	}
	ifs, _ := net.Interfaces()
	for _, i := range ifs {
		if i.Name == Bridge {
			continue
		}
		addrs, _ := i.Addrs()
	next:
		for _, a := range addrs {
			p, err := netip.ParsePrefix(a.String())
			if err != nil || !p.Addr().Is4() {
				continue
			}
			for _, f := range fixed {
				if f.Contains(p.Addr()) {
					continue next
				}
			}
			add(p)
		}
	}
	slices.Sort(out[len(privateNets):])
	return out
}

// networkNow changes whenever hostNets or uplinks may have changed, and costs one question
// instead of one for every interface: a server with many containers has many.
func networkNow() string {
	addrs, _ := net.InterfaceAddrs()
	return fmt.Sprint(addrs, uplinks())
}

// uplinks are the interfaces that lead to the internet: a private network may well have
// public addresses, and then only its route tells it apart.
func uplinks() []string {
	b := readKernel("/proc/net/route")
	var out []string
	for l := range strings.Lines(string(b)) {
		if f := strings.Fields(l); len(f) > 7 && f[1] == "00000000" && f[7] == "00000000" && !slices.Contains(out, f[0]) {
			out = append(out, f[0])
		}
	}
	if len(out) == 0 {
		return []string{"none"}
	}
	slices.Sort(out)
	return out
}

func (f *Firewall) rules(nets, ups []string) string {
	guard := ""
	if f.Cfg.Interface != "" {
		guard = fmt.Sprintf("    tcp dport %d iifname != { \"%s\", \"lo\" } drop\n", f.Cfg.Port, f.Cfg.Interface)
	}
	// podman had to turn forwarding on: that must not make a router of the server.
	router := ""
	if own := cards(ups); len(own) > 0 && forwardingNote() {
		u := `"` + strings.Join(own, `", "`) + `"`
		router = fmt.Sprintf("    iifname { %s } oifname { %s } drop\n", u, u)
	}
	rate := ""
	if f.Cfg.Class == "guest" {
		// Both directions, all tasks together: the services keep most of the link.
		rate = "    limit rate over 25 mbytes/second burst 25 mbytes drop\n"
	}
	return fmt.Sprintf(`table inet berth
delete table inet berth
table inet berth {
  set private { type ipv4_addr; flags interval; auto-merge; elements = { %s } }
  set flows { type ipv4_addr; size 65535; flags dynamic; }
  chain forward {
    type filter hook forward priority -10; policy accept;
    oifname "%[2]s" ct state established,related jump paced
    oifname "%[2]s" drop
%[7]s    iifname != "%[2]s" accept
    meta nfproto != ipv4 drop
    ip saddr != %[3]s drop
    ip daddr @private drop
    oifname != { %[6]s } drop
    tcp dport { 25, 465, 587 } drop
    ct state new add @flows { ip saddr ct count over 4000 } drop
%[5]s  }
  chain paced {
%[5]s    accept
  }
  chain input {
    type filter hook input priority -10; policy accept;
    iifname "%[2]s" drop
%[4]s  }
}
table bridge berth
delete table bridge berth
table bridge berth {
  chain forward {
    type filter hook forward priority 0; policy accept;
    ibrname "%[2]s" drop
  }
}
`, strings.Join(nets, ", "), Bridge, f.Cfg.Subnet, guard, rate, `"`+strings.Join(ups, `", "`)+`"`, router)
}

// forwardingNote: it was off before berth, and nobody has asked for it since.
func forwardingNote() bool {
	_, err := os.Lstat(fwdNotePath)
	return err == nil && forwardingDeclared() == ""
}

// cards leaves out bridges: what passes between two ports of one, a virtual machine and the
// network for example, comes in and goes out through the same interface.
func cards(ifs []string) []string {
	return slices.DeleteFunc(slices.Clone(ifs), func(n string) bool {
		_, err := os.Stat("/sys/class/net/" + n + "/bridge")
		return n == "none" || err == nil
	})
}

func nft(stdin string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "nft", args...)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("nft: %v %s", err, strings.TrimSpace(errb.String()))
	}
	return out.String(), nil
}

// listing omits counters and the dynamic set, so it is the same until someone edits it.
func listing() (string, error) {
	var b strings.Builder
	for _, a := range [][]string{{"list", "chain", "inet", "berth", "forward"}, {"list", "chain", "inet", "berth", "input"},
		{"list", "chain", "inet", "berth", "paced"},
		{"list", "set", "inet", "berth", "private"}, {"list", "table", "bridge", "berth"}} {
		s, err := nft("", append([]string{"-s"}, a...)...)
		if err != nil {
			return "", err
		}
		b.WriteString(s)
	}
	return b.String(), nil
}

func (f *Firewall) applyLocked() error {
	nets, ups := hostNets(), uplinks()
	if _, err := nft(f.rules(nets, ups), "-f", "-"); err != nil {
		return err
	}
	l, err := listing()
	if err != nil {
		return err
	}
	f.applied, f.nets = l, strings.Join(append(nets, ups...), " ")
	return nil
}

// wallTrust is for the many requests that come together. The heartbeat takes no answer of
// theirs: one that is a moment old would leave a wiped wall open until the heartbeat after.
const wallTrust = 2 * time.Second

func (f *Firewall) trusted(now time.Time) bool { return now.Sub(f.at) < wallTrust }

// Distrust makes the next Check look at the rules, however short ago somebody did.
func (f *Firewall) Distrust() {
	f.mu.Lock()
	f.at = time.Time{}
	f.mu.Unlock()
}

// Check makes sure the rules in the kernel are ours, and restores them if a restart of
// another firewall wiped them. The answer is cached for wallTrust.
func (f *Firewall) Check() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.trusted(time.Now()) {
		return f.err
	}
	f.at = time.Now()
	// Five runs of nft every two seconds are a load that the services of a server feel, so
	// they only happen when somebody has changed rules, and once a minute in any case.
	gen, genErr := rulesGeneration() // before the listing: a later change then has a later number
	seen := networkNow()
	if genErr == nil && gen == f.gen && f.err == nil && f.applied != "" && seen == f.seen && time.Since(f.listed) < time.Minute {
		return nil
	}
	same := strings.Join(append(hostNets(), uplinks()...), " ") == f.nets
	if f.seen = seen; networkNow() != seen {
		f.seen = "" // it changes right now: look again next time
	}
	f.err = nil
	l, err := listing()
	if err == nil && genErr == nil {
		f.gen, f.listed = gen, time.Now()
	}
	if err != nil || l != f.applied || f.applied == "" || !same {
		if f.applied != "" {
			f.looked = time.Time{} // whoever did this may have wiped podman's rules too
		}
		f.err = f.applyLocked()
	}
	return f.err
}

// rulesGeneration asks the kernel for the number that grows with every change of nft rules,
// whoever makes it.
func rulesGeneration() (uint32, error) {
	const (
		netfilter = 12         // NETLINK_NETFILTER
		newGen    = 10<<8 | 15 // NFNL_SUBSYS_NFTABLES, NFT_MSG_NEWGEN
		getGen    = 10<<8 | 16 // the same, NFT_MSG_GETGEN
		number    = 1          // NFTA_GEN_ID
	)
	fd, err := syscall.Socket(syscall.AF_NETLINK, syscall.SOCK_RAW|syscall.SOCK_CLOEXEC, netfilter)
	if err != nil {
		return 0, err
	}
	defer syscall.Close(fd)
	if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Sec: 1}); err != nil {
		return 0, err
	}
	ask := make([]byte, syscall.NLMSG_HDRLEN+4) // a header, and which family: any
	binary.NativeEndian.PutUint32(ask, uint32(len(ask)))
	binary.NativeEndian.PutUint16(ask[4:], getGen)
	binary.NativeEndian.PutUint16(ask[6:], syscall.NLM_F_REQUEST)
	if err := syscall.Sendto(fd, ask, 0, &syscall.SockaddrNetlink{Family: syscall.AF_NETLINK}); err != nil {
		return 0, err
	}
	b := make([]byte, 4096)
	n, _, err := syscall.Recvfrom(fd, b, 0)
	for err == syscall.EINTR {
		n, _, err = syscall.Recvfrom(fd, b, 0)
	}
	if err != nil {
		return 0, err
	}
	if b = b[:n]; n < len(ask) || binary.NativeEndian.Uint16(b[4:]) != newGen {
		return 0, errors.New("unexpected answer about nft rules")
	}
	for b = b[len(ask):]; len(b) >= 4; {
		size, kind := int(binary.NativeEndian.Uint16(b)), binary.NativeEndian.Uint16(b[2:])
		if size < 4 || size > len(b) {
			break
		}
		if kind == number && size == 8 {
			return binary.BigEndian.Uint32(b[4:]), nil
		}
		b = b[min(len(b), (size+3)&^3):]
	}
	return 0, errors.New("no number in the answer about nft rules")
}

// CheckNetwork repairs podman's rules when tasks are running and the rules are gone.
func (f *Firewall) CheckNetwork() {
	f.mu.Lock()
	due := time.Since(f.looked) > 10*time.Second
	if due {
		f.looked = time.Now()
	}
	f.mu.Unlock()
	if !due || !f.fixing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer f.fixing.Store(false)
		if !networkWhole(f.Cfg) {
			f.Restored()
		}
	}()
}

// PickSubnet returns a private /16 that no interface or route of the host uses.
func PickSubnet() (string, error) {
	out, err := exec.Command("ip", "-4", "route", "show", "table", "all").Output()
	if err != nil {
		return "", err
	}
	var used []netip.Prefix
	for f := range strings.FieldsSeq(string(out)) {
		if p, err := netip.ParsePrefix(f); err == nil && p.Bits() > 0 {
			used = append(used, p)
		} else if a, err := netip.ParseAddr(f); err == nil && a.Is4() && !a.IsUnspecified() {
			used = append(used, netip.PrefixFrom(a, 32))
		}
	}
next:
	for i := 233; i < 250; i++ {
		p := netip.MustParsePrefix(fmt.Sprintf("10.%d.0.0/16", i))
		for _, u := range used {
			if u.Overlaps(p) {
				continue next
			}
		}
		return p.String(), nil
	}
	return "", errors.New("no free 10.x.0.0/16 network on this machine")
}
