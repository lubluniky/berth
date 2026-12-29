package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/house"
	"github.com/lubluniky/berth/internal/tree"
)

// Boat machines: https://docs.boat.dev. The largest one the account can start.
var boatTypes = []struct {
	name    string
	cpu, mb int
}{{"small", 2, 4096}, {"default", 4, 8192}, {"large", 8, 16384}}

func boatBin() (string, error) {
	h, _ := os.UserHomeDir()
	p := filepath.Join(h, ".local", "bin", "boat")
	if _, err := os.Stat(p); err == nil {
		return p, nil
	}
	return exec.LookPath("boat")
}

// runOnBoat is the way out when the fleet is full. It never runs anything on this
// machine: if Boat refuses, the task fails.
func runOnBoat(ctx context.Context, o *RunOptions) error {
	if o.Image != "base" {
		return exitf(ExitNoRoom, "no room in the fleet, and Boat cannot run the image %s", o.Image)
	}
	if o.Stdin != nil {
		return exitf(ExitNoRoom, "no room in the fleet, and Boat cannot pass on --stdin")
	}
	if o.NoExec || o.Keep {
		return exitf(ExitNoRoom, "no room in the fleet for a long-lived box; for one on Boat use its skill")
	}
	typ := ""
	for _, t := range boatTypes {
		if t.cpu >= o.CPU && t.mb >= o.MemMB {
			typ = t.name
			break
		}
	}
	if typ == "" {
		return exitf(ExitNoRoom, "no room in the fleet, and Boat has no machine with %d cores and %d MB", o.CPU, o.MemMB)
	}
	bin, err := boatBin()
	if err != nil {
		return exitf(ExitNoRoom, "no room in the fleet, and Boat is not installed here")
	}
	cache, err := cacheDir()
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(cache, fmt.Sprintf("tree-boat-%d-*", os.Getpid()))
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	work := filepath.Join(dir, "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		return err
	}
	if o.snapshot != nil {
		// Boat gets the very archive that was checked, not another look at the disk.
		err = tree.Unpack(io.NewSectionReader(o.snapshot, 0, 1<<62), work, tree.UnpackOptions{Symlinks: true, LocalLinks: true,
			Skipped: func(n, why string) { note("left out %s: %s", n, why) }})
		if err != nil {
			return err
		}
	}
	if err := boatSlot(ctx, bin); err != nil {
		if ctx.Err() != nil {
			return exitf(130, "interrupted")
		}
		return exitf(ExitNoRoom, "no room in the fleet, and Boat: %v", err)
	}
	var sh strings.Builder
	sh.WriteString("set -e; export CI=true; ")
	if o.Clone != "" {
		u, ref, _ := strings.Cut(o.Clone, "#")
		sh.WriteString("git clone -q --depth 1 --recurse-submodules ")
		if ref != "" {
			sh.WriteString("--branch " + quote(ref) + " ")
		}
		sh.WriteString("-- " + quote(u) + " .; ")
	}
	if o.GitInit && o.snapshot != nil {
		sh.WriteString("git init -q . && git add -A && git -c user.name=berth -c user.email=berth@localhost commit -q -m tree; ")
	}
	if o.Cwd != "" && o.snapshot != nil {
		sh.WriteString("cd " + quote(o.Cwd) + "; ")
	}
	sh.WriteString("set +e; ")
	if o.Root {
		sh.WriteString("exec sudo -E bash -c " + quote(o.Command))
	} else {
		sh.WriteString("exec bash -c " + quote(o.Command))
	}
	args := []string{"run", "--no-update", "--no-env", "--type", typ, "--push", work, "--timeout", strconv.Itoa(int(o.Timeout / time.Second))}
	for k, v := range o.Env {
		args = append(args, "--env", k+"="+v)
	}
	args = append(args, "--", "bash", "-c", sh.String())
	if len(o.Collect) > 0 {
		note("Boat runs the task, but --collect does not work there")
	}
	note("running on Boat, machine type %s", typ)
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdout, cmd.Stderr = stdout(), stderr()
	// Let boat delete its machine itself before it is killed.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 45 * time.Second
	from := time.Now()
	err = cmd.Run()
	if err != nil && ctx.Err() != nil {
		return exitf(130, "interrupted")
	}
	if cmd.ProcessState != nil {
		ended(ctx, boatDone(from, cmd.ProcessState.ExitCode()))
	}
	var x *exec.ExitError
	if errors.As(err, &x) {
		return &ExitError{Code: max(1, x.ExitCode())}
	}
	return err
}

// boatSlot respects the account limits and shares a lock with whatever else
// starts machines there, so that all starts are spaced together. It never accepts a paid start.
func boatSlot(ctx context.Context, bin string) error {
	h, _ := os.UserHomeDir()
	dir := filepath.Join(h, ".cache", house.BoatLock)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "start.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	b := make([]byte, 64)
	n, _ := f.ReadAt(b, 0)
	last, _ := strconv.ParseFloat(strings.TrimSpace(string(b[:n])), 64)
	if d := last + 6 - float64(time.Now().UnixMilli())/1000; d > 0 {
		time.Sleep(time.Duration(min(d, 6) * float64(time.Second)))
	}
	for try := 0; ; try++ {
		c, cancel := context.WithTimeout(ctx, 20*time.Second)
		out, err := exec.CommandContext(c, bin, "limits", "--all", "--json", "--no-update").Output()
		cancel()
		if err != nil {
			return fmt.Errorf("cannot read the limits: %w", err)
		}
		var l struct {
			CanStart         bool     `json:"canStart"`
			NextStartDollars *float64 `json:"nextStartDollars"`
			Starts           struct {
				Minute struct {
					Remaining *int `json:"remaining"`
				} `json:"minute"`
			} `json:"starts"`
		}
		if err := json.Unmarshal(out, &l); err != nil {
			return err
		}
		if l.CanStart && l.NextStartDollars != nil && *l.NextStartDollars == 0 {
			_ = f.Truncate(0)
			_, err := f.WriteAt([]byte(strconv.FormatFloat(float64(time.Now().UnixMilli())/1000, 'f', 3, 64)), 0)
			return err
		}
		if m := l.Starts.Minute.Remaining; try > 0 || m == nil || *m != 0 {
			return errors.New("no free start left, or it would cost extra")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(61 * time.Second):
		}
	}
}
