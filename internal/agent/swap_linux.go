package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const (
	handoverEnv = "BERTH_HANDOVER" // the descriptor with the state
	// TakeCommand reads a state from descriptor 3 and says takesIt if it could go on from there.
	TakeCommand = "handover-check"
	takesIt     = "berth takes it"
)

// memFile is a file that is nowhere but in memory.
func memFile(b []byte) (*os.File, error) {
	nr := map[string]uintptr{"amd64": 319, "arm64": 279}[runtime.GOARCH] // memfd_create
	if nr == 0 {
		return nil, errors.New("unknown processor")
	}
	name := append([]byte("berth"), 0)
	const cloexec = 1
	fd, _, e := syscall.Syscall(nr, uintptr(unsafe.Pointer(&name[0])), cloexec, 0)
	if e != 0 {
		return nil, os.NewSyscallError("memfd_create", e)
	}
	f := os.NewFile(fd, "handover")
	if _, err := f.WriteAt(b, 0); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func tryHandover(bin string, b []byte) error {
	f, err := memFile(b)
	if err != nil {
		return err
	}
	defer f.Close()
	return tryFile(bin, f, 10*time.Second)
}

// tryFile lets the next program read the state while there is still a way back.
func tryFile(bin string, f *os.File, limit time.Duration) error {
	if !filepath.IsAbs(bin) {
		return errors.New("name the program by its full path")
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, TakeCommand)
	cmd.ExtraFiles = []*os.File{f}
	cmd.WaitDelay = 100 * time.Millisecond // whatever it may have started
	out, err := run(cmd)
	if ctx.Err() != nil {
		return errSlow
	}
	if err != nil {
		return fmt.Errorf("that version cannot go on from here: %w", err)
	}
	if out != takesIt {
		return errors.New("that version cannot go on from here")
	}
	return nil
}

// CheckHandover is TakeCommand.
func CheckHandover() error {
	b, err := readFile(os.NewFile(3, "handover"))
	if err != nil {
		return err
	}
	if _, err := readHandover(b); err != nil {
		return err
	}
	fmt.Println(takesIt)
	return nil
}

func readFile(f *os.File) ([]byte, error) { return io.ReadAll(io.NewSectionReader(f, 0, 1<<32)) }

// listeners are what the agent listens on, for the next one: whoever connects between the two
// is only answered a moment later.
type listeners struct {
	mu              sync.Mutex
	socket, tailnet net.Listener
	address         string
}

var listening listeners

func (l *listeners) set(tailnet net.Listener, address string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tailnet, l.address = tailnet, address
}

// double makes a second descriptor of the same file for the next program. Whoever closes the
// first one meanwhile does it no harm. No child of ours gets it, for it ends with an exec.
func double(c syscall.Conn) (n int, err error) {
	r, err := c.SyscallConn()
	if err != nil {
		return 0, err
	}
	const dupCloexec = 1030 // F_DUPFD_CLOEXEC
	e := r.Control(func(fd uintptr) {
		v, _, e := syscall.Syscall(syscall.SYS_FCNTL, fd, dupCloexec, 3)
		if n = int(v); e != 0 {
			n, err = 0, os.NewSyscallError("fcntl", e)
		}
	})
	return n, errors.Join(e, err)
}

func closeOnExec(fd int, on bool) error {
	v := uintptr(0)
	if on {
		v = syscall.FD_CLOEXEC
	}
	if _, _, e := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_SETFD, v); e != 0 {
		return os.NewSyscallError("fcntl", e)
	}
	return nil
}

// replace becomes the other program. It is called with the agent's lock held and nothing
// under way, and returns only if it has failed.
func (a *Agent) replace(bin string) error {
	var passed []int
	defer func() {
		for _, n := range passed {
			_ = syscall.Close(n)
		}
	}()
	pass := func(c syscall.Conn) (int, error) {
		n, err := double(c)
		if err == nil {
			passed = append(passed, n)
		}
		return n, err
	}
	h, err := a.stateLocked(func(f *os.File) (int, error) { return pass(f) })
	if err != nil {
		return err
	}
	listening.mu.Lock()
	socket, tailnet, address := listening.socket, listening.tailnet, listening.address
	listening.mu.Unlock()
	if c, ok := socket.(syscall.Conn); ok {
		if h.Socket, err = pass(c); err != nil {
			return err
		}
	}
	if c, ok := tailnet.(syscall.Conn); ok {
		if h.Tailnet, err = pass(c); err != nil {
			h.Tailnet = 0 // just closed, for the address has changed: the next one looks for itself
		} else {
			h.Address = address
		}
	}
	b, err := json.Marshal(h)
	if err != nil {
		return err
	}
	f, err := memFile(b)
	if err != nil {
		return err
	}
	defer f.Close()
	// The very state, read by the program itself. After the exec there is no way back.
	if err := tryFile(bin, f, checkLimit); err != nil {
		return err
	}
	fd, err := pass(f)
	if err != nil {
		return err
	}
	env := []string{handoverEnv + "=" + strconv.Itoa(fd)}
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, handoverEnv+"=") {
			env = append(env, v)
		}
	}
	syscall.ForkLock.Lock() // no other child may get these
	defer syscall.ForkLock.Unlock()
	for _, n := range passed {
		if err := closeOnExec(n, false); err != nil {
			return err
		}
	}
	err = syscall.Exec(bin, append([]string{bin}, os.Args[1:]...), env)
	for _, n := range passed {
		_ = closeOnExec(n, true)
	}
	return os.NewSyscallError("execve", err)
}

// inherited is what the agent before has left us, or nil. First of all it sees to it that no
// child of ours gets what is only for us: a pipe would then never end.
func inherited() (*handover, error) {
	s, ok := os.LookupEnv(handoverEnv)
	if !ok {
		return nil, nil
	}
	os.Unsetenv(handoverEnv)
	fd, err := strconv.Atoi(s)
	if err != nil {
		return nil, err
	}
	if err := closeOnExec(fd, true); err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "handover")
	defer f.Close()
	b, err := readFile(f)
	if err != nil {
		return nil, err
	}
	h, err := readHandover(b)
	if err != nil {
		return nil, err
	}
	for _, n := range h.files() {
		if err := closeOnExec(n, true); err != nil {
			return nil, err
		}
	}
	return h, nil
}

// listener takes up a descriptor that another agent listened on.
func listener(fd int, name string) net.Listener {
	if fd == 0 {
		return nil
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close() // the listener has one of its own
	l, err := net.FileListener(f)
	if err != nil {
		log.Printf("%s: %v", name, err)
		return nil
	}
	return l
}

// reapOthers takes note of the end of children that nobody waits for: helpers of the agent
// before, which it had begun beside its steps.
func reapOthers(h *handover) {
	ours := map[int]bool{}
	for _, b := range h.Boxes {
		for _, x := range b.Commands {
			ours[x.PID] = true
		}
	}
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || ours[pid] {
			continue
		}
		b := string(readKernel(filepath.Join("/proc", e.Name(), "stat")))
		f := strings.Fields(b[strings.LastIndexByte(b, ')')+1:])
		if len(f) > 1 && f[1] == strconv.Itoa(os.Getpid()) {
			go func() { _, _ = reap(pid) }()
		}
	}
}
