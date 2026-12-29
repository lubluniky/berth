package agent

import (
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

type hostDevice struct {
	name   string
	number uint64
}

// All these major and minor numbers fit in the low eight bits each.
var hostDevices = []hostDevice{
	{"null", 0x103}, {"zero", 0x105}, {"full", 0x107},
	{"random", 0x108}, {"urandom", 0x109}, {"tty", 0x500}, {"ptmx", 0x502},
}

func taskUID(uid uint32) bool {
	return uid >= uidFirst && uid < uidFirst+(maxProjects+tempRanges)*uidRange
}

func (d hostDevice) check(path string) error {
	var st syscall.Stat_t
	if err := syscall.Lstat(path, &st); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if d.name == "ptmx" && st.Mode&syscall.S_IFMT == syscall.S_IFLNK && st.Uid == 0 {
		// Some systems use the multiplexor of the host devpts instance.
		dest, err := os.Readlink(path)
		if err != nil || (dest != "pts/ptmx" && dest != "/dev/pts/ptmx") {
			return fmt.Errorf("%s: unexpected link", path)
		}
		if err := syscall.Stat(path, &st); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	if d.name == "null" && nullToRestore(&st) {
		if err := restoreNull(path); err != nil {
			return fmt.Errorf("restore %s: %w", path, err)
		}
		if err := syscall.Lstat(path, &st); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	// Debian and Ubuntu use root:tty (gid 5) or root:root for terminals.
	groupOK := st.Gid == 0 || (d.name == "tty" || d.name == "ptmx") && st.Gid == 5
	if st.Mode != syscall.S_IFCHR|0666 || st.Rdev != d.number || st.Uid != 0 || !groupOK {
		return fmt.Errorf("%s: got uid:gid %d:%d mode %#o device %#x, want root-owned character device %#x mode 0666", path, st.Uid, st.Gid, st.Mode, st.Rdev, d.number)
	}
	return nil
}

// nullToRestore says whether st is the real null device and may be given back to root.
// A task that got hold of it may have changed the mode too. Anybody else may only have changed whose
// it is: nginx with "error_log /dev/null" does so whenever it opens its logs again, every night with
// logrotate. Any other change by them is not ours to undo, and the server takes no tasks.
func nullToRestore(st *syscall.Stat_t) bool {
	if st.Mode&syscall.S_IFMT != syscall.S_IFCHR || st.Rdev != 0x103 {
		return false
	}
	return taskUID(st.Uid) || (st.Uid != 0 || st.Gid != 0) && st.Mode == syscall.S_IFCHR|0666
}

// A box that predates an in-place upgrade can still have the host node.
// Pin and recheck it before touching either attribute. O_PATH does not open
// a substituted device for I/O and works even when all access was removed.
func restoreNull(path string) error {
	const oPath = 0x200000
	fd, err := syscall.Open(path, oPath|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return err
	}
	if !nullToRestore(&st) {
		return nil
	}
	p := fmt.Sprintf("/proc/self/fd/%d", fd)
	if err := syscall.Chown(p, 0, 0); err != nil {
		return err
	}
	lines := &restores
	if taskUID(st.Uid) {
		if err := syscall.Chmod(p, 0666); err != nil {
			return err
		}
		lines = &restoresFromTasks
	}
	if n := lines.add(time.Now()); n > 0 {
		log.Printf("restored %s from %d:%d %#o to 0:0 0666, times since the last such line: %d", path, st.Uid, st.Gid, st.Mode&07777, n)
	}
	return nil
}

// They keep the log small when a service takes the device again and again. That a task had it is a sign
// of trouble and has lines of its own, so that none is lost behind those about a service.
var restores, restoresFromTasks perMinute

type perMinute struct {
	mu   sync.Mutex
	said time.Time
	n    int
}

// add counts one more. Once a minute it gives how many there were, otherwise 0: say nothing.
func (t *perMinute) add(now time.Time) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n++
	if !t.said.IsZero() && now.Sub(t.said) < time.Minute {
		return 0
	}
	n := t.n
	t.said, t.n = now, 0
	return n
}

func checkDevices(dir string) error {
	for _, d := range hostDevices {
		if err := d.check(filepath.Join(dir, d.name)); err != nil {
			return err
		}
	}
	return nil
}

// deviceGuard watches /dev/null. The kernel counts watches for all tasks and the agent together,
// so there may be none left for a while: whoever asks how it is has it tried again.
type deviceGuard struct {
	mu    sync.Mutex
	path  string
	err   error
	tried time.Time
}

const guardRetry = 2 * time.Second

func (g *deviceGuard) fail(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failLocked(err)
}

func (g *deviceGuard) failLocked(err error) {
	err = fmt.Errorf("watch /dev/null: %w", err)
	if g.err == nil || g.err.Error() != err.Error() {
		log.Print(err)
	}
	g.err = err
}

func (g *deviceGuard) health() error {
	if g != nil {
		if err := g.watched(time.Now()); err != nil {
			return err
		}
	}
	return checkDevices("/dev")
}

func (g *deviceGuard) watched(now time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err != nil && g.path != "" && now.Sub(g.tried) >= guardRetry {
		if g.armLocked(now); g.err == nil {
			log.Print("watch /dev/null: it works again")
		}
	}
	return g.err
}

func (g *deviceGuard) watch(path string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.path = path
	g.armLocked(time.Now())
}

func (g *deviceGuard) armLocked(now time.Time) {
	g.tried = now
	path := g.path
	fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		g.failLocked(err)
		return
	}
	f := os.NewFile(uintptr(fd), "inotify null")
	if _, err := syscall.InotifyAddWatch(fd, path, syscall.IN_ATTRIB|syscall.IN_MOVE_SELF|syscall.IN_DELETE_SELF|syscall.IN_DONT_FOLLOW); err != nil {
		f.Close()
		g.failLocked(err)
		return
	}
	g.err = nil
	go func() {
		defer f.Close()
		var buf [4096]byte
		for {
			n, err := f.Read(buf[:])
			if err != nil {
				g.fail(err)
				return
			}
			// A watch on a file has no variable-length name field.
			for i := 0; i+syscall.SizeofInotifyEvent <= n; i += syscall.SizeofInotifyEvent {
				mask := binary.NativeEndian.Uint32(buf[i+4:])
				if mask&(syscall.IN_MOVE_SELF|syscall.IN_DELETE_SELF|syscall.IN_IGNORED) != 0 {
					g.fail(fmt.Errorf("device replaced"))
					return
				}
			}
			if err := hostDevices[0].check(path); err != nil {
				log.Print(err)
			}
		}
	}()
}
