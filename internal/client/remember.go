package client

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"slices"
	"strings"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

var tailnet = netip.MustParsePrefix("100.64.0.0/10")

func onTailnet(addr string) bool {
	a, err := netip.ParseAddrPort(addr)
	return err == nil && tailnet.Contains(a.Addr())
}

// SSHShell is the way in through ssh to a server.
func SSHShell(dest string) []string {
	return []string{"ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", dest}
}

// sshOnly takes the destination out of a way in that somebody else wrote down. Anything but
// plain ssh, or ssh with the options berth itself gives, could run a program here.
func sshOnly(shell []string) (string, error) {
	if len(shell) == 0 {
		return "", errors.New("it has neither a tailnet address nor a way in through ssh")
	}
	if shell[0] != "ssh" {
		return "", fmt.Errorf("its way in is another command than ssh (%q), and a command from a file is not run here", short(shell[0], 40))
	}
	dest := shell[len(shell)-1]
	if len(shell) < 2 || !sshDest.MatchString(dest) {
		return "", fmt.Errorf("%q is no address for ssh", short(dest, 60))
	}
	if len(shell) != 2 && !slices.Equal(shell, SSHShell(dest)) {
		return "", errors.New("its ssh has options that are not berth's own, and those are not taken from a file: berth server remember NAME --ssh host")
	}
	return dest, nil
}

// taken refuses a way in that leads to a machine this one knows under another name: it would
// be counted twice.
func (c *Config) taken(ctx context.Context, name, dest string) error {
	for _, w := range c.Watched {
		if w.Name != name && sameHost(ctx, dest, w.SSH) {
			return exitf(ExitUsage, "%s leads to the machine that is watched as %s: remember it under that name, or berth server unwatch %s", dest, w.Name, w.Name)
		}
	}
	for _, s := range c.Servers {
		if s.Name != name && len(s.Shell) > 1 && sameHost(ctx, dest, s.Shell[len(s.Shell)-1]) {
			return exitf(ExitUsage, "%s leads to the server %s, which is in the config already", dest, s.Name)
		}
	}
	return nil
}

// Remember makes this machine use a server that is set up already. It only writes the config:
// nothing goes to the server, so whether the way works shows in berth status.
func Remember(ctx context.Context, cfg *Config, name, dest, addr string) error {
	if !api.NameRe.MatchString(name) {
		return exitf(ExitUsage, "server name %q: lowercase letters, digits and dashes", name)
	}
	if name == cfg.Client {
		return exitf(ExitUsage, "%s is this very machine", name)
	}
	w := cfg.watched(name)
	if dest == "" && addr == "" && w != nil {
		dest = w.SSH
	}
	if dest == "" && addr == "" {
		return exitf(ExitUsage, "say how to get in: --ssh user@host, or --addr with its tailnet address")
	}
	if dest != "" && !sshDest.MatchString(dest) {
		return exitf(ExitUsage, "bad --ssh %q: want user@host or a name from ~/.ssh/config", dest)
	}
	if a, err := netip.ParseAddr(addr); err == nil {
		addr = netip.AddrPortFrom(a, api.DefaultPort).String()
	}
	if addr != "" && !onTailnet(addr) {
		return exitf(ExitUsage, "bad --addr %q: want a tailnet address such as 100.101.102.103:%d", addr, api.DefaultPort)
	}
	if dest != "" {
		if err := cfg.taken(ctx, name, dest); err != nil {
			return err
		}
	}
	if addr != "" {
		for _, s := range cfg.Servers {
			if s.Name != name && s.Addr == addr {
				return exitf(ExitUsage, "%s is the address of the server %s, which is in the config already", addr, s.Name)
			}
		}
		if err := cfg.taken(ctx, name, netip.MustParseAddrPort(addr).Addr().String()); err != nil {
			return err
		}
	}
	s := Server{Name: name, Addr: addr}
	if dest != "" {
		s.Shell = SSHShell(dest)
	}
	if old := cfg.Server(name); old != nil {
		if addr != "" && old.Addr != "" && old.Addr != addr || dest != "" && len(old.Shell) > 0 && !slices.Equal(old.Shell, s.Shell) {
			return exitf(ExitUsage, "%s is a server of this machine already, with another way in. To replace it: berth server remove %s --forget, then repeat this", name, name)
		}
		if (addr == "" || old.Addr != "") && (dest == "" || len(old.Shell) > 0) {
			note("%s is a server of this machine already, nothing changed", name)
			return nil
		}
		if old.Addr == "" {
			old.Addr = addr
		}
		if len(old.Shell) == 0 {
			old.Shell = s.Shell
		}
	} else {
		cfg.Servers = append(cfg.Servers, s)
	}
	cfg.Watched = slices.DeleteFunc(cfg.Watched, func(x Watched) bool { return x.Name == name })
	if err := cfg.Save(); err != nil {
		return err
	}
	if w != nil {
		_ = os.Remove(sightPath(name))
		note("%s was only watched and gets tasks from now on", name)
	} else {
		note("%s is remembered and gets tasks from now on", name)
	}
	note("nobody has asked the server: check with berth status. The name must be the one it was set up under. To undo: berth server remove %s --forget", name)
	return nil
}

// installedVersion asks which berth is on a server, if any. It only reads. The server has to
// say that there is none: an empty or broken answer is an error.
func installedVersion(shell []string) (version string, installed bool, err error) {
	const mark, none = "berth-installed", "berth-absent"
	var out bytes.Buffer
	if err := shellRun(shell, `if [ -e `+agent.BinPath+` ]; then echo "`+mark+` $(`+agent.BinPath+` version 2>/dev/null)"; else echo `+none+`; fi`, nil, &out); err != nil {
		return "", false, err
	}
	absent := false
	for l := range strings.Lines(out.String()) {
		l = strings.TrimSpace(l)
		if v, ok := strings.CutPrefix(l+" ", mark+" "); ok {
			version, installed = strings.TrimSpace(v), true
		}
		absent = absent || l == none
	}
	if installed == absent {
		return "", false, fmt.Errorf("nothing changed: the server did not say whether berth is there, only %q. Try again, or look there yourself", short(out.String(), 60))
	}
	return version, installed, nil
}

// otherVersion says why a server is left alone, and what to do.
func otherVersion(o AddOptions, there string, known bool) error {
	use := "To use it as it is: berth server remember " + o.Name
	if o.Shell[0] == "ssh" {
		use += " --ssh " + o.Shell[len(o.Shell)-1]
	}
	if known {
		use = "It can be used as it is"
	}
	return exitf(ExitUsage, "nothing changed: %s has berth %s, and this one is %s. %s. To replace it, also for all other machines that use it: repeat this with --update", o.Name, cmp.Or(short(there, 60), "of an unknown version"), api.Version, use)
}
