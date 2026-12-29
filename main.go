// berth gives agents compute from a small fleet of servers.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/client"
	"github.com/lubluniky/berth/internal/house"
	"github.com/lubluniky/berth/internal/tree"
)

const usage = `berth: run builds and tests on the fleet instead of this Mac

  berth run [flags] -- 'pnpm i && pnpm test'   send the current tree, run, clean up
  berth status [--json] [--watch]              machines, tasks, queue, history
  berth ps ID [--json] [--watch]               processes of a task
  berth logs ID [--follow] [--tail N]          output of a task
  berth stop ID... [--as NAME]                 stop a task; with --as only one started under that name
  berth fetch ID [--out DIR]                   code, output and files of a run whose berth is gone
  berth record [--on SERVER] [--since 12h]     what the servers wrote down: load, queue, tasks; JSON lines

  berth up [flags]                             a box that stays for the whole job; prints its ID
  berth exec ID [flags] -- 'command'           run in it; --stdin passes the input on, also for berth run
  berth push ID [--clean]                      send the current tree again
  berth pull ID PATH... [--out DIR]            fetch files
  berth rm ID... [--as NAME]                   remove it

  berth gpu types [--all]                      GPU cards to rent now: memory, price, stock
  berth gpu up --type 'RTX 4090' --as NAME     rent a machine; prints the ssh command for it
  berth gpu list                               who holds what, how busy the cards are, until when, for how much
  berth gpu keep ID --for 2h --as NAME         do not delete it for want of work, 4h at most
  berth gpu rm ID --as NAME                    delete it with its disk
  berth gpu watch --install                    on the Mac with the key: keep the second layer running

  berth server add NAME --ssh root@host [--guest] [--tailscale]   set up a server
  berth server add NAME --update               put this version of berth there
  berth server remember NAME [--ssh host] [--addr 100.x.y.z:7733]   use a server that is set up already; does not go there
  berth server remove NAME                     take everything off it
  berth server watch NAME --ssh host           only show it: nothing is installed, it never gets tasks
  berth server unwatch NAME                    forget it
  berth server link NAME ssh|tailnet           go through ssh when Tailscale is down
  berth front ID|WHO                           this waiting task is next, before all others
  berth drain NAME [--except WHO] / undrain NAME   out of work, but for the tasks of WHO, and back
  berth label NAME [LABEL]                     how this Mac shows a machine; without LABEL: its name again
  berth forget NAME                            take a Mac that is gone for good off the list; for a person
  berth whoami                                 how servers recognise this machine
  berth export / import                        carry the server list to another Mac

Flags of a command: berth run --help, berth gpu up --help
`

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(s string) error { *l = append(*l, s); return nil }

// memFlag reads 8, 8g or 512m into MB.
type memFlag int

func (m *memFlag) String() string { return strconv.Itoa(int(*m)) + "m" }
func (m *memFlag) Set(s string) error {
	s = strings.TrimSuffix(strings.ToLower(s), "b")
	unit := 1024.0
	if t, ok := strings.CutSuffix(s, "m"); ok {
		s, unit = t, 1
	} else {
		s = strings.TrimSuffix(s, "g")
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v <= 0 || v > 1<<20 {
		return errors.New("want a size such as 8, 8g or 512m")
	}
	*m = memFlag(v * unit)
	return nil
}

func main() {
	args := os.Args[1:]
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(client.ExitUsage)
	}
	done, err := serverMain(args[0], args[1:])
	if !done {
		err = dispatch(untilTold(), args[0], args[1:])
		if cmd := args[0]; err != nil && !errors.As(err, new(*answered)) && slices.Contains([]string{"stop", "rm", "drain", "undrain"}, cmd) && slices.Contains(args, "--json") {
			err = asJSON(true, err)
		}
	}
	if err == nil {
		return
	}
	var x *client.ExitError
	if errors.As(err, &x) {
		if x.Err != nil && x.Err.Error() != "" {
			client.Complain(x.Err)
		}
		os.Exit(x.Code)
	}
	client.Complain(err)
	os.Exit(client.ExitBerth)
}

// each does something with every ID, whatever becomes of the others, and tells of all that
// went wrong.
func each(ids []string, do func(string) error) error {
	if len(ids) == 1 {
		return do(ids[0])
	}
	var errs []error
	for _, id := range ids {
		if err := do(id); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", id, err))
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return &client.ExitError{Code: client.ExitBerth, Err: errors.Join(errs...)}
}

// untilTold is a context that ends with the first signal and knows which one it was. A second
// Ctrl-C ends berth at once.
func untilTold() context.Context {
	ctx, cancel := context.WithCancelCause(context.Background())
	l := []os.Signal{os.Interrupt, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) { // nohup
		l = append(l, syscall.SIGHUP)
	}
	ch := make(chan os.Signal, 4)
	signal.Notify(ch, l...)
	go func() {
		first := <-ch
		cancel(client.Told{Signal: first})
		if first == os.Interrupt {
			// Whoever interrupts and then terminates still wants the command ended: a moment for that.
			for s := range ch {
				if s == os.Interrupt {
					os.Exit(130)
				}
				time.AfterFunc(5*time.Second, func() { os.Exit(130) })
			}
		}
		signal.Reset(l...)
	}()
	return ctx
}

func bad(format string, a ...any) error {
	return &client.ExitError{Code: client.ExitUsage, Err: fmt.Errorf(format, a...)}
}

// split separates flags and names from the command after --.
func split(args []string) (before []string, command string) {
	i := slices.Index(args, "--")
	if i < 0 {
		return args, ""
	}
	rest := args[i+1:]
	if len(rest) == 1 {
		return args[:i], rest[0]
	}
	q := make([]string, len(rest))
	for j, a := range rest {
		q[j] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	return args[:i], strings.Join(q, " ")
}

// parse allows flags before and after names.
func parse(f *flag.FlagSet, args []string) []string {
	names, _ := tryParse(f, args)
	return names
}

func tryParse(f *flag.FlagSet, args []string) (names []string, err error) {
	for {
		if err = f.Parse(args); err != nil {
			return names, err
		}
		args = f.Args()
		if len(args) == 0 {
			return names, nil
		}
		names = append(names, args[0])
		args = args[1:]
	}
}

// misread ends a command whose flags could not be read, after flag has said why. The file of
// --result must not keep an earlier run even then. What was wrong stays out of it: the message
// quotes the value, and that may be a secret.
func misread(ctx context.Context, f *flag.FlagSet, args []string, err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	r := client.ResultFile{Path: resultPath(f, args)}
	if _, err := r.Open(ctx); err == nil {
		_ = r.Close(bad("berth did not understand its flags, its error output says more"))
	}
	return &client.ExitError{Code: client.ExitUsage}
}

// resultPath finds --result among flags of which some are wrong.
func resultPath(f *flag.FlagSet, args []string) (path string) {
	for i := 0; i < len(args); i++ {
		name, value, has := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(args[i], "-"), "-"), "=")
		x := f.Lookup(name)
		if x == nil || !strings.HasPrefix(args[i], "-") {
			continue
		}
		if b, ok := x.Value.(interface{ IsBoolFlag() bool }); !has && !(ok && b.IsBoolFlag()) {
			if i++; i == len(args) {
				break
			}
			value = args[i]
		}
		if name == "result" {
			path = value
		}
	}
	return path
}

func runFlags(f *flag.FlagSet, o *client.RunOptions) *client.RunOptions {
	o.MemMB = 4096
	o.Env = map[string]string{}
	f.StringVar(&o.As, "as", cmp.Or(os.Getenv("BERTH_AS"), "agent"), "who asks: project-task")
	f.IntVar(&o.CPU, "cpu", 2, "cores")
	f.Var((*memFlag)(&o.MemMB), "mem", "memory: 8, 8g or 512m; going over it kills the task")
	f.IntVar(&o.DiskGB, "disk", 10, "room for files in GB")
	f.StringVar(&o.Files, "files", "auto", "where /work, home and /tmp are: memory (fast), disk (for very big tasks) or auto: memory while there is some")
	f.StringVar(&o.Image, "image", "base", "container image: base has node, pnpm, bun, go, python, uv and a C compiler")
	f.DurationVar(&o.Timeout, "timeout", 30*time.Minute, "time limit of the command")
	f.DurationVar(&o.Wait, "wait", 5*time.Minute, "how long to queue when the fleet is full")
	f.StringVar(&o.Boat, "boat", cmp.Or(os.Getenv("BERTH_BOAT"), house.Boat), "machines of boat.dev when the servers are full: auto, never, only")
	f.Var((*listFlag)(&o.Prefer), "on", "prefer this server for 30s (repeatable); strict with --own-cores, --hold-cores or BERTH_STRICT_ON=1")
	f.Var((*listFlag)(&o.Only), "only", "restrict the fleet to this server (repeatable); required for a long-lived box on a spare server")
	f.Func("e", "variable KEY=VALUE for the command (repeatable; credentials are refused)", func(s string) error {
		k, v, ok := strings.Cut(s, "=")
		if !ok {
			return errors.New("want KEY=VALUE")
		}
		o.Env[k] = v
		return nil
	})
	f.Var((*listFlag)(&o.Exclude), "exclude", "leave out this file or directory (repeatable)")
	f.Var((*listFlag)(&o.Allow), "allow", "send this committed file although it looks like a key (repeatable)")
	f.BoolVar(&o.Remember, "remember", false, "keep --exclude and --allow for this project on this machine")
	f.Var((*listFlag)(&o.Collect), "collect", "fetch this path or glob afterwards (repeatable)")
	f.StringVar(&o.Out, "out", "", "where collected files go (default berth-out/ID)")
	f.Int64Var(&o.MaxTree, "max-tree", 500, "largest tree to send, MB")
	f.StringVar(&o.Clone, "clone", "", "clone this public https repository in the box instead of sending the tree; URL#branch")
	f.BoolVar(&o.NoTree, "no-tree", false, "start with an empty directory")
	f.BoolVar(&o.NoCache, "no-cache", false, "do not share the project's package cache: use it for code you do not trust")
	f.BoolVar(&o.Fresh, "fresh-cache", false, "throw the project's package cache away first")
	f.Int64Var(&o.MaxPull, "max-collect", client.DefaultPull>>20, "most to fetch with --collect, MB")
	f.BoolVar(&o.NoRetry, "no-retry", false, "do not start over when a server is lost")
	f.BoolVar(&o.GitInit, "git", false, "make the tree a git repository with one commit")
	f.BoolVar(&o.Root, "root", false, "run as root of the container, for apt-get")
	f.BoolVar(&o.Quiet, "quiet", false, "only the command's output")
	f.DurationVar(&o.Hold, "hold", 30*time.Minute, "how long a kept box may stand idle")
	f.BoolVar(&o.Cores, "hold-cores", false, "a kept box keeps its cores between commands: for what runs on in the background")
	f.BoolVar(&o.Own, "own-cores", false, "nobody else runs on the cores of the task: for what measures time")
	f.BoolVar(&o.Urgent, "urgent", false, "go in front of tasks that came up to five minutes earlier: only for the check of a merge")
	return o
}

func asJSON(on bool, err error) error {
	if !on {
		return err
	}
	r := map[string]any{"ok": err == nil}
	if err != nil {
		r["error"] = err.Error()
	}
	_ = json.NewEncoder(os.Stdout).Encode(r)
	if err != nil {
		return &client.ExitError{Code: client.ExitBerth, Err: &answered{}}
	}
	return nil
}

// answered marks an error that was already printed as JSON.
type answered struct{}

func (*answered) Error() string { return "" }

func dispatch(ctx context.Context, cmd string, args []string) (end error) {
	switch cmd {
	case "help", "-h", "--help":
		fmt.Print(usage)
		return nil
	case "version", "--version":
		fmt.Println(api.Version)
		return nil
	}
	cfg, broken := client.Load()
	f := flag.NewFlagSet("berth "+cmd, flag.ExitOnError)
	if cmd == "run" || cmd == "up" || cmd == "exec" || cmd == "fetch" { // these have --result to write first
		f.Init(f.Name(), flag.ContinueOnError)
	} else if broken != nil {
		return broken
	}
	one := func(names []string, what string) (string, error) {
		if len(names) != 1 {
			return "", bad("berth %s wants one %s", cmd, what)
		}
		return names[0], nil
	}
	// box opens a connection to the server of a box and keeps the box alive.
	open := func(id string) (*client.Conn, error) {
		s, err := cfg.ServerOf(id)
		if err != nil {
			return nil, err
		}
		return client.Dial(*s, cfg.Client), nil
	}
	switch cmd {
	case "run", "up":
		o, stdin := runFlags(f, &client.RunOptions{}), false
		var result client.ResultFile
		if cmd == "run" {
			f.StringVar(&result.Path, "result", "", resultHelp)
			f.BoolVar(&o.Keep, "keep", false, "leave the box for more commands (berth exec, berth rm)")
			f.BoolVar(&stdin, "stdin", false, stdinHelp)
		}
		before, command := split(args)
		names, err := tryParse(f, before)
		if err != nil {
			return misread(ctx, f, before, err)
		}
		if ctx, err = result.Open(ctx); err != nil {
			return err
		}
		defer func() { end = result.Close(end) }()
		if broken != nil {
			return broken
		}
		if cmd == "up" {
			if len(names) > 0 || command != "" {
				return bad("berth up takes no command: use berth exec afterwards")
			}
			o.Keep, o.NoExec = true, true
		} else if command == "" && len(names) == 1 {
			command = names[0]
		} else if len(names) > 0 || command == "" {
			return bad("put the command after --: berth run --cpu 4 --mem 8 -- 'pnpm i && pnpm test'")
		}
		if len(o.Prefer) > 0 && len(o.Only) > 0 {
			return bad("--on and --only cannot be used together")
		}
		if len(o.Prefer) > 0 && os.Getenv("BERTH_STRICT_ON") == "1" {
			o.Only, o.Prefer = o.Prefer, nil
		}
		if o.CPU < 1 || o.DiskGB < 1 || o.Timeout < time.Second || o.MaxPull < 1 {
			return bad("--cpu, --disk, --timeout and --max-collect must be positive")
		}
		if o.Files != api.FilesAuto && o.Files != api.FilesMemory && o.Files != api.FilesDisk {
			return bad("--files takes auto, memory or disk")
		}
		if o.MemMB < 256 {
			return bad("--mem must be at least 256m")
		}
		o.MaxPull <<= 20
		if o.Boat != "auto" && o.Boat != "never" && o.Boat != "only" {
			return bad("--boat takes auto, never or only")
		}
		o.Command, o.MaxTree = command, o.MaxTree<<20
		o.OnBox = func(id string) {
			if cmd == "up" {
				fmt.Println(id)
			}
		}
		if cmd == "up" { // no command, so nobody expects input to arrive
			return client.Run(ctx, cfg, o)
		}
		if o.Stdin, err = client.TakeStdin(ctx, os.Stdin, stdin); err != nil {
			return err
		}
		return client.WarnUnread(os.Stdin, o.Stdin, client.Run(ctx, cfg, o))
	case "exec":
		q := api.ExecRequest{Env: map[string]string{}}
		var timeout, wait time.Duration
		f.DurationVar(&timeout, "timeout", 30*time.Minute, "time limit")
		f.DurationVar(&wait, "wait", 30*time.Minute, "how long to queue for cores, and for the command before this one")
		f.StringVar(&q.Cwd, "cwd", "", "directory inside the tree")
		f.BoolVar(&q.Root, "root", false, "run as root of the container")
		stdin := f.Bool("stdin", false, stdinHelp)
		var secret error
		f.Func("e", "variable KEY=VALUE", func(s string) error {
			k, v, _ := strings.Cut(s, "=")
			if what, refuse := tree.EnvFinding(k, v); refuse && secret == nil {
				secret = &client.ExitError{Code: client.ExitSecrets, Err: fmt.Errorf("refusing to send variable %s: %s. Tasks get no credentials; use test values", k, what)}
			}
			q.Env[k] = v
			return nil
		})
		var result client.ResultFile
		f.StringVar(&result.Path, "result", "", resultHelp)
		before, command := split(args)
		names, err := tryParse(f, before)
		if err != nil {
			return misread(ctx, f, before, err)
		}
		if ctx, err = result.Open(ctx); err != nil {
			return err
		}
		defer func() { end = result.Close(end) }()
		if broken != nil {
			return broken
		}
		id, err := one(names, "box ID")
		if err != nil || command == "" {
			return bad("usage: berth exec ID -- 'command'")
		}
		if secret != nil {
			return secret
		}
		if what, _, refuse := tree.ScanContent([]byte(command + "\n")); refuse {
			return &client.ExitError{Code: client.ExitSecrets, Err: fmt.Errorf("refusing to send the command: it contains a %s", what)}
		}
		q.Command, q.TimeoutS, q.Queue, q.WaitS = command, int(timeout/time.Second), true, int(wait/time.Second)
		c, err := open(id)
		if err != nil {
			return err
		}
		defer c.Close()
		in, err := client.TakeStdin(ctx, os.Stdin, *stdin)
		if err != nil {
			return err
		}
		return client.WarnUnread(os.Stdin, in, client.ExecKept(ctx, c, id, q, in))
	case "push":
		o := &client.RunOptions{Env: map[string]string{}, Image: "base"}
		f.Var((*listFlag)(&o.Exclude), "exclude", "leave out")
		f.Var((*listFlag)(&o.Allow), "allow", "send this committed file although it looks like a key")
		f.Int64Var(&o.MaxTree, "max-tree", 500, "MB")
		clean := f.Bool("clean", false, "empty the box's work directory first, node_modules included")
		id, err := one(parse(f, args), "box ID")
		if err != nil {
			return err
		}
		o.MaxTree <<= 20
		c, err := open(id)
		if err != nil {
			return err
		}
		defer c.Close()
		return client.Push(ctx, cfg, c, id, o, *clean)
	case "pull":
		out := f.String("out", "", "directory (default berth-out/ID)")
		most := f.Int64("max-collect", client.DefaultPull>>20, "most to fetch, MB")
		names := parse(f, args)
		if len(names) < 2 {
			return bad("usage: berth pull ID PATH...")
		}
		c, err := open(names[0])
		if err != nil {
			return err
		}
		defer c.Close()
		return client.Pull(ctx, c, names[0], names[1:], *out, *most<<20)
	case "fetch":
		out := f.String("out", "", "directory for its --collect files (default berth-out/ID)")
		most := f.Int64("max-collect", client.DefaultPull>>20, "most to fetch, MB")
		var result client.ResultFile
		f.StringVar(&result.Path, "result", "", resultHelp)
		names, err := tryParse(f, args)
		if err != nil {
			return misread(ctx, f, args, err)
		}
		if ctx, err = result.Open(ctx); err != nil {
			return err
		}
		defer func() { end = result.Close(end) }()
		if broken != nil {
			return broken
		}
		id, err := one(names, "task ID")
		if err != nil {
			return err
		}
		c, err := open(id)
		if err != nil {
			return err
		}
		defer c.Close()
		return client.Fetch(ctx, c, id, *out, *most<<20)
	case "status", "ps", "ls":
		js := f.Bool("json", false, "machine-readable")
		watch := f.Bool("watch", false, "repeat until stopped")
		every := f.Float64("interval", 2, "seconds between snapshots")
		hist := f.Int("history", 10, "how many finished tasks to show")
		names := parse(f, args)
		d := time.Duration(max(1, *every) * float64(time.Second))
		if cmd == "ps" && len(names) > 0 { // without an ID it is berth status
			id, err := one(names, "task ID")
			if err != nil {
				return err
			}
			c, err := open(id)
			if err != nil {
				return err
			}
			defer c.Close()
			if *js {
				signal.Reset(syscall.SIGPIPE)
			}
			if !*watch {
				d = 0
			}
			return client.Ps(ctx, c, id, *js, d, os.Stdout)
		}
		if *watch && *js {
			signal.Reset(syscall.SIGPIPE)
			return client.Watch(ctx, cfg, os.Stdout, d)
		}
		for {
			s := client.Snapshot(ctx, cfg)
			if *js {
				return json.NewEncoder(os.Stdout).Encode(s)
			}
			if *watch {
				fmt.Print("\x1b[H\x1b[2J")
			}
			client.Print(os.Stdout, s, *hist)
			if !*watch {
				return nil
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(d):
			}
		}
	case "record":
		var only []string
		f.Var((*listFlag)(&only), "on", "only this server (repeatable)")
		since := f.Duration("since", 24*time.Hour, "how far back; 0: all there is, two weeks at most")
		if len(parse(f, args)) > 0 || *since < 0 {
			return bad("usage: berth record [--on SERVER] [--since 12h] > file")
		}
		from := time.UnixMilli(0)
		if *since > 0 {
			from = time.Now().Add(-*since)
		}
		return client.Records(ctx, cfg, only, from, os.Stdout)
	case "logs":
		follow := f.Bool("follow", false, "stay until the command ends")
		lines := f.Int("tail", 0, "only the last N lines")
		plain := f.Bool("plain", false, "drop colours too (always on when not in a terminal)")
		id, err := one(parse(f, args), "task ID")
		if err != nil {
			return err
		}
		c, err := open(id)
		if err != nil {
			return err
		}
		defer c.Close()
		return client.Logs(ctx, c, id, *lines, *follow, *plain, os.Stdout)
	case "stop", "rm":
		js := f.Bool("json", false, "machine-readable")
		as := ""
		f.Func("as", "only if the task was started under this `name`", func(s string) error {
			if s == "" || s[0] == '-' || as != "" && as != s {
				return errors.New("--as wants one name")
			}
			as = s
			return nil
		})
		ids := parse(f, args)
		if *js || len(ids) == 0 {
			id, err := one(ids, "task ID")
			if err != nil {
				return asJSON(*js, err)
			}
			return asJSON(*js, client.Stop(ctx, cfg, id, as))
		}
		return each(ids, func(id string) error { return client.Stop(ctx, cfg, id, as) })
	case "front":
		what, err := one(parse(f, args), "task ID or name")
		if err != nil {
			return err
		}
		return client.Front(ctx, cfg, what)
	case "drain", "undrain":
		js := f.Bool("json", false, "machine-readable")
		only := ""
		if cmd == "drain" {
			f.StringVar(&only, "except", "", "still take the tasks of this name (--as), and of names that begin with it and a dash")
		}
		name, err := one(parse(f, args), "server name")
		if err != nil {
			return asJSON(*js, err)
		}
		return asJSON(*js, client.Drain(ctx, cfg, name, cmd == "drain", only))
	case "label":
		names := parse(f, args)
		if len(names) < 1 || len(names) > 2 {
			return bad("usage: berth label NAME [LABEL], a label of several words in quotes")
		}
		return client.SetLabel(ctx, cfg, names[0], strings.Join(names[1:], ""))
	case "forget":
		name, err := one(parse(f, args), "name of a Mac")
		if err != nil {
			return err
		}
		return client.ForgetMac(ctx, cfg, name)
	case "whoami":
		p, err := client.SelfPeer(ctx, cfg.Client)
		if err != nil {
			return err
		}
		fmt.Printf("%s=%s=%s\n", p.Name, p.Node, p.Login)
		return nil
	case "export":
		e := json.NewEncoder(os.Stdout)
		e.SetIndent("", "  ")
		return e.Encode(map[string]any{"servers": cfg.Servers})
	case "import":
		b, err := io.ReadAll(io.LimitReader(os.Stdin, 1<<20))
		if err != nil {
			return err
		}
		return cfg.Import(b)
	case "server":
		return server(ctx, cfg, args)
	case "gpu":
		return gpu(ctx, cfg, args)
	}
	return bad("unknown command %q (berth help)", cmd)
}

func gpu(ctx context.Context, cfg *client.Config, args []string) error {
	const which = "berth gpu types, up, list, keep, rm, via or watch"
	if len(args) == 0 {
		return bad(which)
	}
	// Nobody listening any more must not end berth between renting and deleting.
	signal.Ignore(syscall.SIGPIPE)
	f := flag.NewFlagSet("berth gpu "+args[0], flag.ExitOnError)
	js, human := new(bool), new(bool)
	var as string
	who := func() { f.StringVar(&as, "as", os.Getenv("BERTH_AS"), "who asks: project-task") }
	names := func(n int, usage string) ([]string, error) {
		l := parse(f, args[1:])
		if len(l) != n {
			return nil, bad("usage: berth gpu %s", usage)
		}
		return l, nil
	}
	switch args[0] {
	case "types":
		f.BoolVar(js, "json", false, "machine-readable")
		all := f.Bool("all", false, "also those that are sold out")
		count := f.Int("count", 1, "cards in one machine")
		if _, err := names(0, "types [--count N] [--all] [--json]"); err != nil {
			return err
		}
		return client.GPUTypes(ctx, cfg, *count, *all, *js, os.Stdout)
	case "up":
		var o client.GPUOptions
		f.StringVar(&o.Type, "type", "", "card, as in berth gpu types")
		f.IntVar(&o.Count, "count", 1, "cards")
		f.IntVar(&o.DiskGB, "disk", 50, "disk in GB")
		f.StringVar(&o.Image, "image", "", "public container image with a shell and root (default: PyTorch 2.8, CUDA 12.8, Ubuntu 24.04)")
		f.StringVar(&o.Cloud, "cloud", "auto", "secure, community (cheaper, private hosts) or auto: secure first")
		f.DurationVar(&o.Idle, "idle", 30*time.Minute, "delete it after this long without work, 30m at most")
		f.DurationVar(&o.Wait, "wait", 15*time.Minute, "give up and delete it when it is not ready by then")
		who()
		if _, err := names(0, "up --type 'RTX 4090' --as project-task"); err != nil {
			return err
		}
		o.As = as
		return client.GPUUp(ctx, cfg, o, os.Stdout)
	case "list", "ls":
		f.BoolVar(js, "json", false, "machine-readable")
		if _, err := names(0, "list [--json]"); err != nil {
			return err
		}
		return client.GPUList(ctx, cfg, *js, os.Stdout)
	case "keep":
		d := f.Duration("for", 0, "how long from now, 4h at most; 0 ends it")
		f.BoolVar(human, "human", false, "a person decides about somebody else's machine")
		who()
		l, err := names(1, "keep ID --for 2h --as project-task")
		if err != nil {
			return err
		}
		if !given(f, "for") {
			return bad("say how long: --for 2h")
		}
		return client.GPUKeep(ctx, cfg, l[0], as, *human, *d)
	case "rm":
		f.BoolVar(js, "json", false, "machine-readable")
		f.BoolVar(human, "human", false, "a person decides about somebody else's machine")
		who()
		l, err := names(1, "rm ID --as project-task")
		if err != nil {
			return err
		}
		return asJSON(*js, client.GPURemove(ctx, cfg, l[0], as, *human))
	case "via":
		l, err := names(1, "via MAC (the one with the key)")
		if err != nil {
			return err
		}
		return client.GPUVia(cfg, l[0])
	case "watch":
		install := f.Bool("install", false, "let launchd keep it running on this Mac, also after a restart")
		uninstall := f.Bool("uninstall", false, "end that")
		if _, err := names(0, "watch [--install | --uninstall]"); err != nil {
			return err
		}
		if *install || *uninstall {
			return client.GPULaunchd(ctx, *install)
		}
		return client.GPUWatch(ctx)
	case "broker":
		return client.GPUBroker(ctx, client.BrokerCaller(cfg), os.Stdin, os.Stdout)
	}
	return bad(which)
}

const resultHelp = "write how it ended to this file as JSON: result, exit_code, reason, crash and more; also when there was no room"

func given(f *flag.FlagSet, name string) (yes bool) {
	f.Visit(func(x *flag.Flag) { yes = yes || x.Name == name })
	return yes
}

const stdinHelp = "pass all of stdin on to the command, 64 MB at most; it is checked for secrets like the tree"

func server(ctx context.Context, cfg *client.Config, args []string) error {
	if len(args) == 0 {
		return bad("berth server add, remember, remove, watch, unwatch or link")
	}
	f := flag.NewFlagSet("berth server "+args[0], flag.ExitOnError)
	switch args[0] {
	case "add":
		var o client.AddOptions
		ssh := f.String("ssh", "", "user@host or a name from ~/.ssh/config; needed the first time")
		via := f.String("via", "", "another command that runs its last argument in a shell on the server")
		guest := f.Bool("guest", false, "a spare server with services of its own: the last choice, tasks leave when the services suffer")
		pass := func(name, help string) {
			f.Func(name, help, func(s string) error { o.Setup = append(o.Setup, "--"+name, s); return nil })
		}
		pass("cpu", "cores for tasks (default: nearly all, a quarter for a guest)")
		pass("mem", "memory for tasks")
		pass("disk", "GB for everything berth stores, 20 at least (default: all but 15% of the disk, a fifth of the free space for a guest; it can grow later)")
		pass("port", "port on the Tailscale address (default 7733)")
		pass("image", "also allow images with this prefix (repeatable); trust whoever publishes there like root on this server")
		pass("peer", "also let in another machine: the line berth whoami prints there")
		pass("login-server", "coordination server other than Tailscale's own")
		ts := f.Bool("tailscale", false, "install Tailscale if missing and join the tailnet as tag:berth")
		f.StringVar(&o.AuthKeyFile, "auth-key-file", "", "Tailscale auth key; without it a login link is printed")
		f.BoolVar(&o.NoTailscale, "no-tailscale", false, "do not listen on any network: only through --ssh or --via")
		force := f.Bool("force", false, "update even while tasks are running")
		f.BoolVar(&o.Update, "update", false, "put this version of berth there although the server has another one")
		names := parse(f, args[1:])
		if len(names) != 1 {
			return bad("usage: berth server add NAME --ssh root@host")
		}
		o.Name = names[0]
		if *ssh != "" {
			if strings.HasPrefix(*ssh, "-") {
				return bad("bad --ssh")
			}
			o.Shell = client.SSHShell(*ssh)
		}
		if *via != "" {
			o.Shell = strings.Fields(*via)
		}
		if *guest {
			o.Setup = append(o.Setup, "--class", "guest")
		}
		if *ts {
			o.Setup = append(o.Setup, "--tailscale")
		}
		if *force {
			o.Setup = append(o.Setup, "--force")
		}
		return client.AddServer(ctx, cfg, o)
	case "remember":
		ssh := f.String("ssh", "", "user@host or a name from ~/.ssh/config; a watched machine keeps the one it has")
		addr := f.String("addr", "", "tailnet address of the agent, 100.x.y.z or 100.x.y.z:7733")
		names := parse(f, args[1:])
		if len(names) != 1 {
			return bad("usage: berth server remember NAME --ssh host")
		}
		return client.Remember(ctx, cfg, names[0], *ssh, *addr)
	case "watch":
		ssh := f.String("ssh", "", "user@host or a name from ~/.ssh/config (default: NAME)")
		names := parse(f, args[1:])
		if len(names) != 1 {
			return bad("usage: berth server watch NAME [--ssh host]")
		}
		return client.AddWatched(ctx, cfg, names[0], cmp.Or(*ssh, names[0]))
	case "unwatch":
		names := parse(f, args[1:])
		if len(names) != 1 {
			return bad("usage: berth server unwatch NAME")
		}
		return client.Unwatch(cfg, names[0])
	case "link":
		names := parse(f, args[1:])
		if len(names) != 2 {
			return bad("usage: berth server link NAME ssh|tailnet")
		}
		return client.Link(ctx, cfg, names[0], names[1])
	case "remove":
		force := f.Bool("force", false, "stop running tasks")
		keep := f.Bool("keep-packages", false, "leave podman and the rest installed")
		forget := f.Bool("forget", false, "only forget it on this machine")
		ssh := f.String("ssh", "", "user@host, for a server whose first setup was cut short")
		names := parse(f, args[1:])
		if len(names) != 1 || strings.HasPrefix(*ssh, "-") {
			return bad("usage: berth server remove NAME")
		}
		var shell []string
		if *ssh != "" {
			shell = client.SSHShell(*ssh)
		}
		return client.RemoveServer(ctx, cfg, names[0], shell, *force, *keep, *forget)
	}
	return bad("berth server add, remember, remove, watch, unwatch or link")
}
