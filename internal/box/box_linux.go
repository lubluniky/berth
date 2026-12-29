// Package box is the part of berth that runs inside a task's container. The agent
// bind-mounts its own binary read-only at /.berth/init and calls it for everything
// that touches untrusted files, so that no host process ever unpacks or packs them.
package box

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

const (
	UID   = 1000
	Home  = "/home/berth"
	Work  = "/work"
	Cache = "/cache"
)

// Main runs one helper. It never returns on success of box-exec.
func Main(args []string) int {
	var err error
	switch args[0] {
	case "box-init":
		initLoop()
	case "box-setup":
		err = setup()
	case "box-exec":
		err = execCommand(args[1:])
	case "box-untar":
		err = tree.Unpack(os.Stdin, args[1], tree.UnpackOptions{Symlinks: true})
	case "box-have":
		err = tree.Have(os.Stdin, os.Stdout, Cache) // args[1] is the key for box-killpack
	case "box-lay":
		err = tree.Lay(os.Stdin, args[1], Cache)
	case "box-tar":
		err = tree.Pack(os.Stdout, args[2], args[3:]) // args[1] is the key for box-killpack
	case "box-clean":
		err = clean(args[1])
	case "box-probe":
		err = probe(args[1:])
	case "box-probe-32":
		// Ends well only if the kernel took a 32-bit call. The filter kills the calling
		// thread, which leaves the rest of the program hanging: run it under timeout.
		const getpid32 = 20
		if r := call32(getpid32); r <= 0 {
			err = fmt.Errorf("refused: %d", r)
		}
	case "box-probe-calls":
		err = probeCalls()
	case "box-killall":
		// From inside the pid namespace: everything except pid 1 and this process.
		if e := syscall.Kill(-1, syscall.SIGKILL); e != nil && e != syscall.ESRCH {
			err = e
		}
	case "box-killpack":
		err = killPack(args[1])
	default:
		err = errors.New("unknown helper " + args[0])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "berth:", err)
		return 125
	}
	return 0
}

// killPack ends the box-tar or box-have with this key. The death of "podman exec" does not reach it.
func killPack(key string) error {
	all, err := filepath.Glob("/proc/[0-9]*/cmdline")
	if err != nil {
		return err
	}
	for _, f := range all {
		b, _ := os.ReadFile(f)
		if a := strings.Split(string(b), "\x00"); len(a) > 2 && (a[1] == "box-tar" || a[1] == "box-have") && a[2] == key {
			if pid, _ := strconv.Atoi(filepath.Base(filepath.Dir(f))); pid > 1 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	}
	return nil
}

// initLoop is pid 1: it reaps orphans and otherwise sleeps.
func initLoop() {
	ch := make(chan os.Signal, 16)
	signal.Notify(ch, syscall.SIGCHLD, syscall.SIGTERM)
	for s := range ch {
		if s == syscall.SIGTERM {
			return
		}
		for {
			var ws syscall.WaitStatus
			pid, err := syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
			if pid <= 0 || err != nil {
				break
			}
		}
	}
}

// hostMemory returns a writable mount that lies on the agent's own small tmpfs: a task
// could fill it, and with it break every other task on the server.
func hostMemory() string {
	b, _ := os.ReadFile("/proc/self/mountinfo")
	for l := range strings.Lines(string(b)) {
		f := strings.Fields(l)
		i := slices.Index(f, "-")
		if i < 6 || len(f) < i+3 || f[i+1] != "tmpfs" || f[i+2] != "berth" {
			continue
		}
		if !slices.Contains(strings.Split(f[5], ","), "ro") {
			return f[4]
		}
	}
	return ""
}

func setup() error {
	if m := hostMemory(); m != "" {
		return fmt.Errorf("%s is writable and lies in the server's memory", m)
	}
	// An earlier task may have left something here that this one cannot use.
	ents, _ := os.ReadDir("/cache")
	for _, e := range ents {
		fi, err := e.Info()
		if err != nil {
			continue
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); !ok || !fi.IsDir() || st.Uid != UID || fi.Mode().Perm()&0o700 != 0o700 {
			if err := os.RemoveAll("/cache/" + e.Name()); err != nil {
				return err
			}
		}
	}
	if err := tree.MendStore(Cache, UID); err != nil {
		return err
	}
	for _, d := range []string{Work, Home, "/cache"} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
		if err := os.Chown(d, UID, UID); err != nil {
			return err
		}
	}
	if b, err := os.ReadFile("/etc/passwd"); err == nil && !strings.Contains(string(b), fmt.Sprintf(":x:%d:", UID)) {
		f, err := os.OpenFile("/etc/passwd", os.O_APPEND|os.O_WRONLY, 0)
		if err == nil {
			if len(b) > 0 && b[len(b)-1] != '\n' {
				fmt.Fprintln(f)
			}
			fmt.Fprintf(f, "berth:x:%d:%d::%s:/bin/sh\n", UID, UID, Home)
			f.Close()
		}
	}
	return nil
}

// probe fails if any of the addresses answers, even with a refusal.
// probeCalls proves that the system calls a task has no business with are closed, also
// when the unused upper half of an argument is filled.
func probeCalls() error {
	const high, afVsock = 1 << 32, 40
	for _, family := range []uintptr{afVsock, syscall.AF_ALG, high | afVsock} {
		if fd, _, e := syscall.RawSyscall(syscall.SYS_SOCKET, family, syscall.SOCK_STREAM, 0); e == 0 {
			_ = syscall.Close(int(fd))
			return fmt.Errorf("a task can open sockets of family %d", uint32(family))
		}
	}
	for _, res := range []uintptr{syscall.RLIMIT_CORE, high | syscall.RLIMIT_CORE} {
		var none, now syscall.Rlimit
		_, _, _ = syscall.RawSyscall6(syscall.SYS_PRLIMIT64, 0, res, uintptr(unsafe.Pointer(&none)), 0, 0, 0)
		if err := syscall.Getrlimit(syscall.RLIMIT_CORE, &now); err != nil || now.Cur != 1 || now.Max != 1 {
			return fmt.Errorf("a task can change its core limit (%v, %v)", now, err)
		}
	}
	return nil
}

func probe(addrs []string) error {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var open []string
	for _, a := range addrs {
		wg.Go(func() {
			c, err := net.DialTimeout("tcp", a, 2*time.Second)
			if err == nil {
				c.Close()
			}
			if err == nil || errors.Is(err, syscall.ECONNREFUSED) {
				mu.Lock()
				open = append(open, a)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(open) > 0 {
		return fmt.Errorf("reachable from a task: %s", strings.Join(open, " "))
	}
	return nil
}

func clean(dir string) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if api.IsStdin(e.Name()) {
			continue // its command still waits; it removes the file, or the agent does
		}
		if err := os.RemoveAll(dir + "/" + e.Name()); err != nil {
			return err
		}
	}
	return nil
}

// execCommand drops the ability to gain privileges and becomes the user's command.
// podman's own no-new-privileges flag cannot be used: with it the AppArmor transition
// of `podman exec` fails on Ubuntu 24.04 and the process loses the network.
func execCommand(args []string) error {
	if len(args) != 1 {
		return errors.New("box-exec wants one command string")
	}
	runtime.LockOSThread() // no_new_privs is per thread, and execve uses the caller's
	const prSetNoNewPrivs = 38
	if _, _, e := syscall.RawSyscall6(syscall.SYS_PRCTL, prSetNoNewPrivs, 1, 0, 0, 0, 0); e != 0 {
		return fmt.Errorf("no_new_privs: %w", e)
	}
	sh := "/bin/bash"
	if _, err := os.Stat(sh); err != nil {
		sh = "/bin/sh"
	}
	sayBegun()
	return syscall.Exec(sh, []string{sh, "-c", args[0]}, os.Environ())
}

// sayBegun tells the agent, over the pipe it may have passed on, that from here on it is the
// command that runs and ends, and not podman. The command does not get the pipe.
func sayBegun() {
	var st syscall.Stat_t
	if syscall.Fstat(3, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		return
	}
	syscall.CloseOnExec(3)
	_, _ = syscall.Write(3, []byte{1})
}
