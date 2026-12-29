package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"time"
	"unsafe"
)

const (
	// lateOutput caps how long an un-canceled command's left-over child may keep draining output.
	lateOutput = 5 * time.Second
	// drainIdle is how long both pipes must remain continuously silent (no new bytes copied
	// and no unread bytes queued in either pipe) after the child exits before stopping copy
	// goroutines held open by a background descendant (e.g. "sleep 30 & echo hi").
	drainIdle = time.Second
	// drainCancelCap caps draining after ctx cancellation so KillAll runs promptly even when
	// the stopped task keeps writing to stdout/stderr.
	drainCancelCap = 150 * time.Millisecond
	// drainMaxBytes caps extra bytes copied after the main process exits. It is strictly above
	// Linux's 1 MiB default pipe-max-size so a full pipe from an exited command on a slow disk
	// is never truncated, while a noisy background descendant ("yes &") stops promptly.
	drainMaxBytes = 4 << 20
	drainPoll     = 10 * time.Millisecond
)

// begin starts cmd with pipes of its own instead of those of os/exec, which end with us.
func begin(cmd *exec.Cmd, e ExecSpec) (*Child, error) {
	out, outw, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	errs, errw, err := os.Pipe()
	if err != nil {
		return nil, errors.Join(err, out.Close(), outw.Close())
	}
	// Match conmon: allow non-root processes inside the container to reopen /dev/stdout and /dev/stderr.
	if err := errors.Join(outw.Chmod(0o777), errw.Chmod(0o777)); err != nil {
		return nil, errors.Join(err, out.Close(), outw.Close(), errs.Close(), errw.Close())
	}
	cmd.Stdout, cmd.Stderr = outw, errw
	err = cmd.Start()
	_, _ = outw.Close(), errw.Close()
	c := &Child{Out: out, Err: errs, to: [2]io.Writer{e.Stdout, e.Stderr}}
	if err != nil {
		c.close()
		return nil, err
	}
	c.PID = cmd.Process.Pid
	_ = cmd.Process.Release() // from here on it is known by its number, which stays its own until it is reaped
	return c, nil
}

// wait hears the child out and says how it ended. When useDrain is false (podman exec /
// crun-exec-off), it keeps the legacy 5s halt(lateOutput) behavior unchanged.
func (c *Child) wait(ctx context.Context, e ExecSpec, useDrain bool) (int, error) {
	defer c.close()
	over := make(chan error, 1)
	go func() { over <- ended(c.PID) }()
	var err error
	canceled := false
	select {
	case err = <-over:
	case <-ctx.Done():
		canceled = true
		_ = syscall.Kill(c.PID, syscall.SIGKILL)
		err = <-over
	}
	if e.Ended != nil {
		e.Ended() // its code is still with the kernel: if another agent comes first, that one gets it
	}
	if useDrain {
		c.drain(ctx, canceled || ctx.Err() != nil)
	} else {
		c.halt(lateOutput)
	}
	if err != nil {
		return -1, fmt.Errorf("podman exec: %w", err)
	}
	st, err := reap(c.PID)
	switch {
	case err != nil:
		return -1, fmt.Errorf("podman exec: %w", err)
	case st.Exited():
		return st.ExitStatus(), nil // whatever ctx says: podman was not cut off
	case ctx.Err() != nil:
		return -1, ctx.Err()
	}
	return -1, fmt.Errorf("podman exec: signal: %v", st.Signal())
}

// drain lets copy goroutines finish everything already buffered in the pipes after the child
// exits, waiting for drainIdle of continuous silence (resetting on any copied bytes or unread
// bytes queued in either pipe), while capping unbounded post-exit output at drainMaxBytes and
// switching to drainCancelCap on ctx cancellation.
func (c *Child) drain(ctx context.Context, canceled bool) {
	lastCopied := c.copied.Load()
	capAt := lastCopied + drainMaxBytes
	c.capAt.Store(capAt)

	done := make(chan struct{})
	go func() {
		c.copying.Wait()
		close(done)
	}()
	stop := func() {
		at := time.Now()
		_, _ = c.Out.SetReadDeadline(at), c.Err.SetReadDeadline(at)
		<-done
	}
	maxWait := lateOutput
	if canceled {
		maxWait = drainCancelCap
	}
	hard := time.NewTimer(maxWait)
	defer hard.Stop()
	tick := time.NewTicker(drainPoll)
	defer tick.Stop()

	var cancelCh <-chan struct{}
	if !canceled && ctx != nil {
		cancelCh = ctx.Done()
	}

	idleSince := time.Now()
	for {
		select {
		case <-done:
			return
		case <-cancelCh:
			cancelCh = nil
			canceled = true
			if !hard.Stop() {
				select {
				case <-hard.C:
				default:
				}
			}
			hard.Reset(drainCancelCap)
		case <-hard.C:
			stop()
			return
		case now := <-tick.C:
			cur := c.copied.Load()
			if cur >= capAt {
				stop()
				return
			}
			if cur != lastCopied || pipeQueued(c.Out) > 0 || pipeQueued(c.Err) > 0 {
				lastCopied = cur
				idleSince = now
				continue
			}
			if now.Sub(idleSince) >= drainIdle {
				stop()
				return
			}
		}
	}
}

// pipeQueued reports how many unread bytes are currently buffered in a kernel pipe.
func pipeQueued(f *os.File) int {
	rc, err := f.SyscallConn()
	if err != nil {
		return 0
	}
	var n int32
	var serr error
	if err := rc.Control(func(fd uintptr) {
		const fionread = 0x541b // FIONREAD on Linux (amd64 and arm64)
		_, _, e := syscall.Syscall(syscall.SYS_IOCTL, fd, fionread, uintptr(unsafe.Pointer(&n)))
		if e != 0 {
			serr = e
		}
	}); err != nil || serr != nil || n < 0 {
		return 0
	}
	return int(n)
}

// ended waits for the end of a child and leaves it there to be reaped.
func ended(pid int) error {
	const byPID = 1 // P_PID
	var info [128]byte
	for {
		_, _, e := syscall.Syscall6(syscall.SYS_WAITID, byPID, uintptr(pid), uintptr(unsafe.Pointer(&info)), syscall.WEXITED|syscall.WNOWAIT, 0, 0)
		runtime.KeepAlive(&info)
		if e == 0 {
			return nil
		}
		if e != syscall.EINTR {
			return os.NewSyscallError("waitid", e)
		}
	}
}

func reap(pid int) (st syscall.WaitStatus, err error) {
	for {
		_, err = syscall.Wait4(pid, &st, 0, nil)
		if err != syscall.EINTR {
			return st, os.NewSyscallError("wait4", err)
		}
	}
}
