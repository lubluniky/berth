package client

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/dist"
)

// AddOptions are the wishes of `berth server add`.
type AddOptions struct {
	Name        string
	Shell       []string
	Setup       []string // flags passed on to `berth setup`
	NoTailscale bool
	AuthKeyFile string
	Update      bool // put our version there although another one is installed
}

func shellRun(shell []string, script string, stdin io.Reader, stdout io.Writer) error {
	cmd := exec.Command(shell[0], append(slices.Clone(shell[1:]), script)...)
	var errb bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, io.MultiWriter(os.Stderr, &limited{b: &errb})
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w", shell[0], err)
	}
	return nil
}

const asRoot = `as() { if [ "$(id -u)" = 0 ]; then "$@"; else sudo -n "$@"; fi; }; `

// lookAt returns the processor of a server on which we are, or can become, root.
func lookAt(shell []string) ([]string, error) {
	var out bytes.Buffer
	if err := shellRun(shell, asRoot+`uname -m; as true && echo ready`, nil, &out); err != nil {
		return nil, err
	}
	f := strings.Fields(out.String())
	if len(f) < 2 || f[1] != "ready" {
		return nil, errors.New("no root on the server: log in as root or allow sudo without a password")
	}
	return f, nil
}

// sendAgent puts this build's server binary into /tmp on the server.
func sendAgent(shell []string, machine string) (tmp string, cleanup func(), err error) {
	arch := map[string]string{"x86_64": "amd64", "aarch64": "arm64"}[machine]
	if arch == "" {
		return "", nil, fmt.Errorf("unsupported processor %s", machine)
	}
	bin, err := dist.Linux(arch)
	if err != nil {
		return "", nil, err
	}
	tmp = "/tmp/berth-setup-" + randID()
	cleanup = func() { _ = shellRun(shell, asRoot+"as rm -f "+tmp+" "+tmp+".key", nil, io.Discard) }
	note("sending the agent (%s)", human(int64(len(bin))))
	if err := shellRun(shell, "umask 077; cat > "+tmp+" && chmod 700 "+tmp, bytes.NewReader(bin), io.Discard); err != nil {
		cleanup()
		return "", nil, err
	}
	return tmp, cleanup, nil
}

// AddServer installs or updates the agent. Running it again is safe.
func AddServer(ctx context.Context, cfg *Config, o AddOptions) error {
	if !api.NameRe.MatchString(o.Name) {
		return exitf(ExitUsage, "server name %q: lowercase letters, digits and dashes", o.Name)
	}
	if cfg.watched(o.Name) != nil {
		return cfg.unknown(o.Name)
	}
	if len(o.Shell) == 0 {
		s := cfg.Server(o.Name)
		if s == nil || len(s.Shell) == 0 {
			return exitf(ExitUsage, "say how to get in the first time: --ssh root@host")
		}
		o.Shell = s.Shell
	}
	if w := cfg.watchedAt(ctx, o.Shell); w != nil {
		return cfg.unknown(w.Name)
	}
	// We know it only through ssh. It may have no network listener, or this machine never heard
	// of it: whatever is there stays, for the sake of the other machines.
	s := cfg.Server(o.Name)
	asIs := s != nil && s.Addr == "" && !o.NoTailscale && !slices.Contains(o.Setup, "--tailscale")
	args := append([]string{"--name", o.Name}, o.Setup...)
	if !asIs && !o.NoTailscale {
		p, err := SelfPeer(ctx, cfg.Client)
		if err != nil {
			return err
		}
		args = append(args, "--peer", p.Name+"="+p.Node+"="+p.Login)
	}
	f, err := lookAt(o.Shell)
	if err != nil {
		return err
	}
	there, installed, err := installedVersion(o.Shell)
	if err != nil {
		return err
	}
	if installed && there != api.Version && !o.Update {
		return otherVersion(o, there, s != nil)
	}
	if o.NoTailscale || asIs && !installed {
		args = append(args, "--no-tailscale")
	}
	var out bytes.Buffer
	tmp, cleanup, err := sendAgent(o.Shell, f[0])
	if err != nil {
		return err
	}
	defer cleanup()
	if o.AuthKeyFile != "" {
		key, err := os.ReadFile(o.AuthKeyFile)
		if err != nil {
			return err
		}
		if err := shellRun(o.Shell, "umask 077; cat > "+tmp+".key", bytes.NewReader(key), io.Discard); err != nil {
			return err
		}
		args = append(args, "--auth-key-file", tmp+".key")
	}
	line := asRoot + "as " + tmp + " setup"
	for _, a := range args {
		line += " " + quote(a)
	}
	out.Reset()
	if err := shellRun(o.Shell, line, nil, &out); err != nil {
		if cfg.Server(o.Name) == nil {
			note("repeat the command, or take off what is there already: berth server remove %s --ssh …", o.Name)
		}
		return err
	}
	var res agent.SetupResult
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &res); err != nil || !res.OK {
		return fmt.Errorf("unexpected answer from setup: %s", short(out.String(), 300))
	}
	srv := Server{Name: res.Name, Addr: res.Addr, Shell: o.Shell}
	if old := cfg.Server(o.Name); old != nil {
		srv.UseShell = old.UseShell || asIs && res.Addr != "" // its network may not let us in
	}
	if old := cfg.Server(o.Name); old != nil {
		*old = srv
	} else {
		cfg.Servers = append(cfg.Servers, srv)
	}
	if err := cfg.Save(); err != nil {
		return err
	}
	c := Dial(srv, cfg.Client)
	defer c.Close()
	if _, err := c.Status(ctx, 10*time.Second, ""); err != nil {
		if srv.Addr == "" || srv.UseShell {
			return fmt.Errorf("the agent works, but this machine did not reach it through ssh: %w. Repeat the command", err)
		}
		return fmt.Errorf("the agent works, but this machine cannot use it: %w (do the tailnet rules let this machine reach port %d of the server?)", err, api.DefaultPort)
	}
	state := "is ready"
	if !res.Changed {
		state = "was already set up, nothing changed"
	}
	note("%s %s: %d cores, %s memory and %d GB disk for tasks", res.Name, state, res.CPU, human(int64(res.MemMB)<<20), res.DiskGB)
	return nil
}

// RemoveServer undoes AddServer and forgets the server. shell is the way to one that this
// machine does not know, because its setup never came to an end.
func RemoveServer(ctx context.Context, cfg *Config, name string, shell []string, force, keepPackages, forget bool) error {
	s := cfg.Server(name)
	if s != nil && len(shell) > 0 && len(s.Shell) == 0 {
		return exitf(ExitUsage, "%s is a server of this machine already, without a saved way in: run `berth teardown` there as root, then berth server remove %s --forget", name, name)
	}
	if s != nil && len(shell) > 0 {
		return exitf(ExitUsage, "%s is a server of this machine already, and the way to it is known: leave out --ssh", name)
	}
	if w := cfg.watchedAt(ctx, shell); w != nil {
		return cfg.unknown(w.Name)
	}
	if s == nil && len(shell) > 0 && !forget && cfg.watched(name) == nil {
		s = &Server{Name: name, Shell: shell}
	}
	if s == nil {
		return cfg.unknown(name)
	}
	if !forget {
		if len(s.Shell) == 0 {
			return exitf(ExitUsage, "no way in is saved for %s: run `berth teardown` there as root, then berth server remove %s --forget", name, name)
		}
		flags := " --name " + quote(name)
		if force {
			flags += " --force"
		}
		if keepPackages {
			flags += " --keep-packages"
		}
		// Our own copy, not the installed one: a setup that broke off may have left none.
		f, err := lookAt(s.Shell)
		if err != nil {
			return err
		}
		tmp, cleanup, err := sendAgent(s.Shell, f[0])
		if err != nil {
			return err
		}
		defer cleanup()
		if err := shellRun(s.Shell, asRoot+"as "+tmp+" teardown"+flags, nil, os.Stdout); err != nil {
			return err
		}
	}
	cfg.Servers = slices.DeleteFunc(cfg.Servers, func(x Server) bool { return x.Name == name })
	if err := cfg.Save(); err != nil {
		return err
	}
	note("%s is removed", name)
	return nil
}

// Link chooses how this machine talks to a server.
func Link(ctx context.Context, cfg *Config, name, way string) error {
	s := cfg.Server(name)
	switch {
	case s == nil:
		return cfg.unknown(name)
	case way != "ssh" && way != "tailnet":
		return exitf(ExitUsage, "want ssh or tailnet")
	case way == "ssh" && len(s.Shell) == 0, way == "tailnet" && s.Addr == "":
		return exitf(ExitUsage, "%s has no way in through %s", name, way)
	}
	s.UseShell = way == "ssh"
	c := Dial(*s, cfg.Client)
	defer c.Close()
	if _, err := c.Status(ctx, 15*time.Second, ""); err != nil {
		return fmt.Errorf("nothing changed: %w", err)
	}
	if err := cfg.Save(); err != nil {
		return err
	}
	note("%s is now reached through %s", name, way)
	return nil
}

// ForgetMac takes a Mac off the list of every server. It is for a person: a silent machine
// must not vanish because an agent tidied up.
func ForgetMac(ctx context.Context, cfg *Config, name string) error {
	if !atTerminal() {
		return exitf(ExitUsage, "only a person at a terminal takes a machine off the list")
	}
	return cfg.forgetMac(ctx, name)
}

func (cfg *Config) forgetMac(ctx context.Context, name string) error {
	if !api.NameRe.MatchString(name) {
		return exitf(ExitUsage, "%q is not a machine name (berth status shows them)", name)
	}
	if cfg.Server(name) != nil || cfg.watched(name) != nil {
		return exitf(ExitUsage, "%s is a server: berth server remove or unwatch", name)
	}
	errs := make([]error, len(cfg.Servers))
	found := make([]bool, len(cfg.Servers))
	each(cfg.Servers, func(i int, s Server) {
		c := Dial(s, cfg.Client)
		defer c.Close()
		err := c.Call(ctx, 12*time.Second, "DELETE", "/v1/client/"+name, nil, nil)
		if found[i] = err == nil; !found[i] && api.CodeOf(err) != "not-found" {
			errs[i] = fmt.Errorf("%s: %w", s.Name, err)
		}
	})
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if !slices.Contains(found, true) {
		return exitf(ExitUsage, "no server knows a Mac named %s", name)
	}
	note("%s is off the list until berth runs there again", name)
	return nil
}

// Drain takes a server out of work or puts it back. The tasks of only, and of names that
// begin with it and a dash, are still taken.
func Drain(ctx context.Context, cfg *Config, name string, on bool, only string) error {
	s := cfg.Server(name)
	if s == nil {
		return cfg.unknown(name)
	}
	c := Dial(*s, cfg.Client)
	defer c.Close()
	v := "0"
	if on {
		v = "1"
	}
	if only != "" {
		// An older agent would take the server out of work for that one as well.
		if s, err := c.Status(ctx, 6*time.Second, ""); err != nil {
			return err
		} else if !slices.Contains(s.Features, api.OneAgent) {
			return exitf(ExitBerth, "the agent on %s is too old for --except: update it first", name)
		}
		v += "&except=" + url.QueryEscape(only)
	}
	return c.Call(ctx, 12*time.Second, "POST", "/v1/drain?on="+v, nil, nil)
}

// Front puts one task that waits before all others, on every server where it waits. It goes
// by the ID of its box, or by its name when only one of that name waits.
func Front(ctx context.Context, cfg *Config, what string) error {
	type found struct {
		srv Server
		id  string
		old bool
	}
	var mu sync.Mutex
	tasks, silent := map[string][]found{}, []string{}
	var wg sync.WaitGroup
	for _, srv := range cfg.Servers {
		wg.Go(func() {
			c := Dial(srv, cfg.Client)
			defer c.Close()
			st, err := c.Status(ctx, 8*time.Second, "")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				silent = append(silent, srv.Name)
				return
			}
			for _, w := range st.Queue {
				id := cmp.Or(w.Box, w.RequestID)
				if w.RequestID == what {
					id = what // one command of a box that has several
				} else if w.Box != what && w.Agent != what {
					continue
				}
				if f := (found{srv, id, !slices.Contains(st.Features, api.Front)}); !slices.ContainsFunc(tasks[id], func(o found) bool { return o.srv.Name == srv.Name }) {
					tasks[id] = append(tasks[id], f)
				}
			}
		})
	}
	wg.Wait()
	slices.Sort(silent)
	where := ""
	if len(silent) > 0 {
		where = " (no answer from " + strings.Join(silent, ", ") + ")"
	}
	switch ids := slices.Sorted(maps.Keys(tasks)); {
	case len(ids) == 0:
		return exitf(ExitUsage, "nothing waits under the name or ID %s%s", what, where)
	case len(ids) > 1:
		return exitf(ExitUsage, "%d tasks of %s wait, say which: %s", len(ids), what, strings.Join(ids, ", "))
	}
	var done, fails []string
	for _, l := range tasks {
		for _, f := range l {
			if f.old {
				fails = append(fails, f.srv.Name+": its agent is too old, update it first")
				continue
			}
			c := Dial(f.srv, cfg.Client)
			err := c.Call(ctx, 8*time.Second, "POST", "/v1/front/"+url.PathEscape(f.id), nil, nil)
			c.Close()
			if err != nil {
				fails = append(fails, f.srv.Name+": "+err.Error())
				continue
			}
			done = append(done, f.srv.Name)
		}
	}
	slices.Sort(done)
	if len(done) == 0 {
		return exitf(ExitBerth, "%s", strings.Join(fails, "; "))
	}
	note("%s is next on %s", what, strings.Join(done, ", "))
	for _, f := range fails {
		note("not on %s", f)
	}
	return nil
}

// Stop ends a task and removes its box. With a name in as it does so only if the task was started
// under that name.
func Stop(ctx context.Context, cfg *Config, id, as string) error {
	s, err := cfg.ServerOf(id)
	if err != nil {
		return err
	}
	id, _, _ = strings.Cut(id, ".")
	c := Dial(*s, cfg.Client)
	defer c.Close()
	if as != "" {
		// Not asked of the box itself: that would count as a sign of life from its owner.
		var st api.ServerStatus
		if err := c.Call(ctx, 14*time.Second, "GET", "/v1/status", nil, &st); err != nil {
			return err
		}
		i := slices.IndexFunc(st.Boxes, func(b api.Box) bool { return b.ID == id })
		if i < 0 {
			return api.Failf("not-found", "%s is not here: it finished, expired or never existed", id)
		}
		if who := st.Boxes[i].Agent; who != as {
			return api.Failf("denied", "%s was started as %s, not as %s: nothing was stopped", id, who, as)
		}
	}
	return c.Call(ctx, 14*time.Second, "DELETE", "/v1/box/"+id, nil, nil)
}
