package client

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/house"
)

// GPUOptions are the wishes of `berth gpu up`.
type GPUOptions struct {
	Type, Cloud, Image, As string
	Count, DiskGB          int
	Idle, Wait             time.Duration
}

// reachMac is a variable for the tests.
var reachMac = house.ReachMac

// gpuLine is an open request to the broker.
type gpuLine struct {
	in      io.WriteCloser
	replies chan gpuReply
	wait    func() error
}

func (c *Config) gpuKnown() bool { return gpuHome() || c.GPUVia != "" && reachMac != "" }

// localBroker is this very program. The caller is this Mac, whoever started the shell.
var localBroker = func() (*exec.Cmd, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(self, "gpu", "broker")
	cmd.Env = slices.DeleteFunc(os.Environ(), func(s string) bool { return strings.HasPrefix(s, house.CallerEnv+"=") })
	return cmd, nil
}

// askBroker sends one request. Closing in means that the caller has given up.
func (c *Config) askBroker(ctx context.Context, q gpuRequest) (*gpuLine, error) {
	l := &gpuLine{replies: make(chan gpuReply, 16)}
	var out io.Reader
	var cmd *exec.Cmd
	where := "this machine"
	switch {
	case gpuHome():
		var err error
		if cmd, err = localBroker(); err != nil {
			return nil, err
		}
	case c.GPUVia != "" && reachMac != "":
		cmd, where = exec.Command(reachMac, "exec", c.GPUVia, "--stdin", "--", "berth", "gpu", "broker"), c.GPUVia
	case reachMac == "":
		return nil, exitf(ExitUsage, "renting GPU machines needs the key of a Runpod account in ~/.config/runpod/key on this machine (mode 600). Everything else works without it")
	default:
		return nil, exitf(ExitUsage, "the key of the Runpod account is not on this machine: name the Mac that has it once, berth gpu via MAC")
	}
	// A session of its own: neither Ctrl-C nor the end of this process may stop the cleaning up.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	errb := &bytes.Buffer{}
	cmd.Stderr = &limited{b: errb}
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	if out, err = cmd.StdoutPipe(); err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("cannot reach berth on %s: %w", where, err)
	}
	l.in, l.wait = in, func() error {
		t := time.AfterFunc(3*time.Second, func() { _ = cmd.Process.Kill() })
		defer t.Stop()
		if err := cmd.Wait(); err != nil {
			return fmt.Errorf("no answer from berth on %s: %s", where, cmp.Or(short(strings.TrimSpace(errb.String()), 300), err.Error()))
		}
		return nil
	}
	go func() {
		defer close(l.replies)
		s := bufio.NewScanner(out)
		s.Buffer(nil, 4<<20)
		for s.Scan() {
			var r gpuReply
			if json.Unmarshal(s.Bytes(), &r) == nil {
				l.replies <- r
			}
		}
	}()
	b, _ := json.Marshal(q)
	go func() { _, _ = l.in.Write(append(b, '\n')) }()
	return l, nil
}

// gpuAsk is a request with one answer. onReady is called for a new machine.
func (c *Config) gpuAsk(ctx context.Context, q gpuRequest, onReady func(*gpuDoor) error) (*gpuReply, error) {
	l, err := c.askBroker(ctx, q)
	if err != nil {
		return nil, err
	}
	defer l.in.Close()
	stop := ctx.Done()
	var mine error
	var late <-chan time.Time
	giveUp := func(err error) { mine, stop, late = err, nil, time.After(3*time.Minute); l.in.Close() }
	for {
		select {
		case r, open := <-l.replies:
			switch {
			case !open:
				err := l.wait()
				return nil, cmp.Or(mine, err, errors.New("the broker ended without an answer"))
			case r.Ready != nil:
				if onReady == nil || mine != nil {
					continue
				}
				if err := onReady(r.Ready); err != nil {
					giveUp(err)
				} else if _, err := io.WriteString(l.in, "ok\n"); err != nil {
					giveUp(err)
				}
			case r.Done:
				l.in.Close()
				if mine != nil {
					return nil, mine
				}
				if r.Error != "" {
					return nil, &ExitError{Code: cmp.Or(r.Code, ExitBerth), Err: errors.New(r.Error)}
				}
				return &r, nil
			case r.Note != "":
				note("%s", r.Note)
			}
		case <-stop:
			giveUp(exitf(130, "interrupted"))
		case <-late:
			return nil, mine
		}
	}
}

// ---- files of a machine on this Mac: its own key, its ssh settings, its host key ----

func gpuFile(id, kind string) string { return filepath.Join(gpuDir(), id+"."+kind) }

func forgetGPU(id string) {
	for _, k := range []string{"key", "key.pub", "conf", "hosts"} {
		_ = os.Remove(gpuFile(id, k))
	}
}

// gpuKeygen makes a key pair for one machine. The private half never leaves this Mac.
func gpuKeygen(ctx context.Context, id string) (string, error) {
	if err := makeGPUDir(); err != nil {
		return "", err
	}
	p := gpuFile(id, "key")
	if out, err := exec.CommandContext(ctx, "ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "", "-f", p).CombinedOutput(); err != nil {
		return "", fmt.Errorf("ssh-keygen: %s", short(string(out), 200))
	}
	b, err := os.ReadFile(p + ".pub")
	f := strings.Fields(string(b))
	if err != nil || len(f) < 2 {
		return "", errors.New("ssh-keygen made no key")
	}
	return f[0] + " " + f[1], os.Chmod(p, 0o600)
}

func writeDoor(id string, d *gpuDoor) error {
	if !gpuHostRe.MatchString(d.Host) || !gpuPubkeyRe.MatchString(d.HostKey) || d.Port < 1 || d.Port > 65535 {
		return errors.New("the broker gave a bad address")
	}
	if _, err := agent.WriteFileAtomic(gpuFile(id, "hosts"), []byte(id+" "+d.HostKey+"\n"), 0o600); err != nil {
		return err
	}
	conf := fmt.Sprintf(`# a GPU machine of berth: ssh -F THIS %[1]s; scp and rsync -e take -F too
Host %[1]s
	HostName %[2]s
	Port %[3]d
	User root
	IdentityFile "%[4]s"
	IdentitiesOnly yes
	IdentityAgent none
	HostKeyAlias %[1]s
	UserKnownHostsFile "%[5]s"
	StrictHostKeyChecking yes
	PasswordAuthentication no
	ForwardAgent no
	ConnectTimeout 15
	ServerAliveInterval 30
`, id, d.Host, d.Port, gpuFile(id, "key"), gpuFile(id, "hosts"))
	_, err := agent.WriteFileAtomic(gpuFile(id, "conf"), []byte(conf), 0o600)
	return err
}

// checkGPU logs in the way the agent will and counts the cards.
func checkGPU(ctx context.Context, id string, d *gpuDoor, count int) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	look := "nvidia-smi -L"
	if !d.Nvidia {
		look = "ls -d /sys/class/kfd/kfd/topology/nodes/*/mem_banks/0 /dev/kfd >&2; echo GPU"
	}
	for {
		cmd := exec.CommandContext(ctx, sshBin, "-F", gpuFile(id, "conf"), "-o", "BatchMode=yes", "--", id, look)
		var errb bytes.Buffer
		cmd.Stderr = &limited{b: &errb}
		cmd.WaitDelay = time.Second
		out, err := cmd.Output()
		n := 0
		for l := range strings.Lines(string(out)) {
			if strings.HasPrefix(l, "GPU") {
				n++
			}
		}
		if err == nil && (n == count || !d.Nvidia) {
			return nil
		}
		why := fmt.Sprintf("%d of %d cards are there", n, count)
		if err != nil {
			why = cmp.Or(short(strings.TrimSpace(errb.String()), 200), err.Error())
		}
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return exitf(130, "interrupted")
			}
			return fmt.Errorf("the machine runs, but it is of no use: %s", why)
		case <-time.After(gpuPause):
		}
	}
}

// ---- commands ----

func gpuWarn(r *gpuReply) {
	for _, w := range r.Warnings {
		note("WARNING: %s", w.Text)
	}
}

// GPUUp rents a machine and prints the ssh command for it on stdout, and nothing else there.
func GPUUp(ctx context.Context, cfg *Config, o GPUOptions, stdout io.Writer) error {
	q := gpuRequest{Op: "up", ID: "gpu-" + randID()[:6], Agent: o.As, Type: o.Type, Cloud: o.Cloud, Count: o.Count, DiskGB: o.DiskGB,
		Image: cmp.Or(o.Image, gpuImage), IdleS: int64(o.Idle / time.Second), WaitS: int64(o.Wait / time.Second)}
	pub, err := gpuKeygen(ctx, q.ID)
	if err != nil {
		forgetGPU(q.ID)
		return err
	}
	q.Pubkey = pub
	r, err := cfg.gpuAsk(ctx, q, func(d *gpuDoor) error {
		if err := writeDoor(q.ID, d); err != nil {
			return err
		}
		return checkGPU(ctx, q.ID, d, o.Count)
	})
	if err != nil {
		forgetGPU(q.ID)
		return err
	}
	fmt.Fprintf(stdout, "ssh -F %s %s\n", quote(gpuFile(q.ID, "conf")), q.ID)
	for _, g := range r.GPUs {
		note("%s is ready: %d × %s, $%.2f an hour. You are root there", g.ID, g.Count, g.Type, g.CostPerHour)
		note("without work it deletes itself with its disk, now at %s; work moves that on. Longer: berth gpu keep %s --for 2h --as %s", time.UnixMilli(g.ExpiresMS).Format("15:04"), g.ID, g.Agent)
		note("fetch the results first (scp -F %s %s:FILE .), then: berth gpu rm %s --as %s", quote(gpuFile(q.ID, "conf")), g.ID, g.ID, g.Agent)
	}
	gpuWarn(r)
	return nil
}

// atTerminal says whether a person can have typed the command: programs and agents have no
// terminal. That stops mistakes, not malice.
var atTerminal = func() bool {
	t, err := os.Open("/dev/tty")
	if err != nil {
		return false
	}
	t.Close()
	return isTerminal(os.Stdin)
}

func checkHuman(human bool) error {
	if human && !atTerminal() {
		return exitf(ExitUsage, "--human is for a person at a terminal; an agent says who it is: --as project-task")
	}
	return nil
}

func GPUKeep(ctx context.Context, cfg *Config, id, as string, human bool, d time.Duration) error {
	if err := checkHuman(human); err != nil {
		return err
	}
	r, err := cfg.gpuAsk(ctx, gpuRequest{Op: "keep", ID: id, Agent: as, Human: human, ForS: int64(d / time.Second)}, nil)
	if err == nil {
		gpuWarn(r)
	}
	return err
}

func GPURemove(ctx context.Context, cfg *Config, id, as string, human bool) error {
	if err := checkHuman(human); err != nil {
		return err
	}
	_, err := cfg.gpuAsk(ctx, gpuRequest{Op: "rm", ID: id, Agent: as, Human: human}, nil)
	if err == nil {
		forgetGPU(id)
	}
	return err
}

func GPUTypes(ctx context.Context, cfg *Config, count int, all, js bool, w io.Writer) error {
	r, err := cfg.gpuAsk(ctx, gpuRequest{Op: "types", Count: count}, nil)
	if err != nil {
		return err
	}
	best := func(t GPUType) float64 { // the cheapest way to get one now
		p := 1e9
		for _, d := range []GPUDeal{t.Secure, t.Community} {
			if d.Stock != "NONE" {
				p = min(p, d.Price)
			}
		}
		return p
	}
	types := slices.DeleteFunc(r.Types, func(t GPUType) bool { return !all && best(t) == 1e9 })
	slices.SortStableFunc(types, func(a, b GPUType) int { return cmp.Compare(best(a), best(b)) })
	if js {
		return json.NewEncoder(w).Encode(append([]GPUType{}, types...))
	}
	deal := func(d GPUDeal) string {
		if d.Max == 0 {
			return "-\t-\t"
		}
		return fmt.Sprintf("$%.2f\t%s, up to %d\t", d.Price, clean(strings.ToLower(d.Stock)), d.Max)
	}
	t := tabwriter.NewWriter(w, 2, 4, 2, ' ', 0)
	fmt.Fprintln(t, "TYPE\tMEMORY\tSECURE\tSTOCK\tCOMMUNITY\tSTOCK\t")
	for _, g := range types {
		fmt.Fprintf(t, "%s\t%d GB\t%s%s\n", clean(g.Name), g.MemoryGB, deal(g.Secure), deal(g.Community))
	}
	_ = t.Flush()
	fmt.Fprintln(w, "\nPrices are for one card and an hour. Community machines belong to private hosts: nothing confidential there.")
	return nil
}

func GPUList(ctx context.Context, cfg *Config, js bool, w io.Writer) error {
	r, err := cfg.gpuAsk(ctx, gpuRequest{Op: "list", Fresh: true}, nil)
	if err != nil {
		return err
	}
	tidyGPUs(r.GPUs)
	defer gpuWarn(r)
	if js {
		return json.NewEncoder(w).Encode(append([]api.GPU{}, r.GPUs...))
	}
	printGPUs(w, r.GPUs, time.Now())
	if len(r.GPUs) == 0 {
		fmt.Fprintln(w, "no GPU machines")
	}
	return nil
}

func printGPUs(w io.Writer, l []api.GPU, now time.Time) {
	if len(l) == 0 {
		return
	}
	t := tabwriter.NewWriter(w, 2, 4, 2, ' ', 0)
	fmt.Fprintln(t, "GPU\tTYPE\tWHO\tSTATE\tLOAD\tDELETED IN\tAN HOUR\tSPENT\t")
	for _, g := range l {
		left := max(0, time.UnixMilli(g.ExpiresMS).Sub(now)).Round(time.Minute).String()
		if g.Keep {
			left += " (kept)"
		}
		fmt.Fprintf(t, "%s\t%d × %s\t%s@%s\t%s\t%s\t%s\t$%.2f\t$%.2f\t\n", clean(g.ID), g.Count, clean(g.Type), clean(g.Agent), clean(g.Client), clean(g.State), loadText(g), strings.Replace(left, "m0s", "m", 1), g.CostPerHour, g.Spent)
	}
	_ = t.Flush()
}

// tidyGPUs drops the keys of machines that are gone. A machine that is just being made is
// not in the list yet, so young files stay.
func tidyGPUs(live []api.GPU) {
	files, _ := filepath.Glob(filepath.Join(gpuDir(), "gpu-*.key"))
	for _, f := range files {
		id := strings.TrimSuffix(filepath.Base(f), ".key")
		st, err := os.Stat(f)
		if err == nil && time.Since(st.ModTime()) > time.Hour && !slices.ContainsFunc(live, func(g api.GPU) bool { return g.ID == id }) {
			forgetGPU(id)
		}
	}
}

// GPUVia names the Mac with the key.
func GPUVia(cfg *Config, name string) error {
	if reachMac == "" {
		return exitf(ExitUsage, "this build of berth has no way to the key on another Mac: put one into ~/.config/runpod/key here")
	}
	if !api.NameRe.MatchString(name) {
		return exitf(ExitUsage, "want the name of a Mac as %s knows it, such as desk", reachMac)
	}
	if gpuHome() {
		return exitf(ExitUsage, "the key of the Runpod account is on this very machine")
	}
	cfg.GPUVia = name
	return cfg.Save()
}

// ---- for berth status ----

// gpuEvery is how often a Mac without the key asks the one that has it: every time costs an
// ssh login there.
const gpuEvery = time.Minute

type gpuSight struct {
	TriedMS  int64            `json:"tried_ms"`
	GotMS    int64            `json:"got_ms"`
	GPUs     []api.GPU        `json:"gpus"`
	Warnings []api.GPUWarning `json:"warnings"`
}

// gpuGlance returns the machines for a snapshot. It asks nobody when the last picture,
// whoever took it, is young enough, and returns the old one when no answer comes in time.
func gpuGlance(ctx context.Context, cfg *Config, limit time.Duration) ([]api.GPU, []api.GPUWarning) {
	if !cfg.gpuKnown() {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if gpuHome() { // the book is here
		if r, err := openRunpod(); err == nil {
			_ = r.look(ctx, gpuLook)
		}
		b, err := readBook()
		if err != nil {
			return nil, []api.GPUWarning{bookWarning(err)}
		}
		return withCards(b.views()), b.warnings()
	}
	_ = makeGPUDir()
	path := filepath.Join(gpuDir(), "seen.json")
	var s gpuSight
	b, _ := os.ReadFile(path)
	_ = json.Unmarshal(b, &s)
	if age := time.Since(time.UnixMilli(s.TriedMS)); age >= 0 && age < gpuEvery-time.Second {
		return s.GPUs, s.Warnings
	}
	s.TriedMS = time.Now().UnixMilli()
	save := func() {
		b, _ := json.Marshal(s)
		_, _ = agent.WriteFileAtomic(path, b, 0o600)
	}
	save() // nobody else needs to ask meanwhile
	got := make(chan *gpuReply, 1)
	go func() {
		r, _ := cfg.gpuQuiet(ctx)
		got <- r
	}()
	select {
	case r := <-got:
		if r != nil {
			s.GPUs, s.Warnings, s.GotMS = r.GPUs, r.Warnings, time.Now().UnixMilli()
			save()
		}
	case <-ctx.Done():
	}
	if got := time.UnixMilli(s.GotMS); len(s.GPUs) > 0 && time.Since(got) > 5*time.Minute {
		s.Warnings = append(s.Warnings, api.GPUWarning{Code: "trouble", Text: fmt.Sprintf("no news about the GPU machines from %s since %s", cfg.GPUVia, clock(s.GotMS))})
	}
	return s.GPUs, s.Warnings
}

// gpuQuiet asks for the list and gives up with ctx at once: there is nothing to clean up.
func (c *Config) gpuQuiet(ctx context.Context) (*gpuReply, error) {
	l, err := c.askBroker(ctx, gpuRequest{Op: "list"})
	if err != nil {
		return nil, err
	}
	defer func() {
		l.in.Close()
		go func() {
			for range l.replies {
			}
			_ = l.wait()
		}()
	}()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case r, open := <-l.replies:
			if !open || r.Error != "" {
				return nil, errors.New("no answer")
			}
			if r.Done {
				return &r, nil
			}
		}
	}
}
