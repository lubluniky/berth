package agent

import (
	"bytes"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

type fakeLog struct {
	mu     sync.Mutex
	recs   []string
	wake   chan struct{}
	closed chan struct{}
}

func newFakeLog() *fakeLog {
	return &fakeLog{wake: make(chan struct{}, 100), closed: make(chan struct{})}
}

func (l *fakeLog) next() []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.recs) == 0 {
		return nil
	}
	r := l.recs[0]
	l.recs = l.recs[1:]
	return []byte(r)
}
func (l *fakeLog) follow(f func()) {
	for {
		select {
		case <-l.wake:
			f()
		case <-l.closed:
			return
		}
	}
}
func (l *fakeLog) close() { close(l.closed) }
func (l *fakeLog) add(s ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recs = append(l.recs, s...)
}

// fakeProcs makes processes as /proc shows them.
type fakeProcs struct {
	t  *testing.T
	fs procFS
}

func newFakeProcs(t *testing.T) *fakeProcs {
	return &fakeProcs{t, procFS{t.TempDir(), "/sys/fs/cgroup"}}
}

func (p *fakeProcs) add(pid int, cg, comm, exe string) string {
	d := filepath.Join(p.fs.proc, strconv.Itoa(pid))
	if err := os.MkdirAll(d, 0o755); err != nil {
		p.t.Fatal(err)
	}
	_ = os.WriteFile(d+"/cgroup", []byte("0::"+cg+"\n"), 0o600)
	_ = os.WriteFile(d+"/comm", []byte(comm+"\n"), 0o600)
	if exe != "" {
		_ = os.Symlink(exe, d+"/exe")
	}
	return d
}

const (
	cgA = "/berth.slice/berth-jobs.slice/libpod-a.scope"
	cgB = "/berth.slice/berth-jobs.slice/libpod-b.scope"
)

func trap(comm string, pid int, file string) string {
	return fmt.Sprintf("6,1234,5678901,-;traps: %s[%d] trap int3 ip:1c0ff3e sp:7ffd1a2b error:0 in %s[f3e000+1d3a000]\n SUBSYSTEM=x\n", comm, pid, file)
}

func watchOf(p *fakeProcs) (*crashWatch, *[]*fakeLog) {
	w := newCrashWatch(p.fs)
	var logs []*fakeLog
	w.open = func() (kernelLog, error) { l := newFakeLog(); logs = append(logs, l); return l, nil }
	return w, &logs
}

func TestCrashGoesToItsOwnTask(t *testing.T) {
	p := newFakeProcs(t)
	w, logs := watchOf(p)
	a, b := w.begin("/sys/fs/cgroup"+cgA), w.begin("/sys/fs/cgroup"+cgB)
	p.add(501, cgA+"/container", "MainThread", "/usr/local/bin/node")
	(*logs)[0].add(trap("MainThread", 501, "node"))
	if got := w.end(b); got != "" {
		t.Errorf("the neighbour got %q", got)
	}
	if got := w.end(a); got != "node: SIGTRAP" {
		t.Errorf("%q", got)
	}
	if len(*logs) != 1 || w.log != nil {
		t.Error("the log stays open without commands")
	}
	select {
	case <-(*logs)[0].closed:
	default:
		t.Error("the log was not closed")
	}
	// What crashed before a command is not its crash.
	c := w.begin("/sys/fs/cgroup" + cgA)
	(*logs)[1].add(trap("MainThread", 501, "node"))
	d := w.begin("/sys/fs/cgroup" + cgB)
	if w.end(c) == "" || w.end(d) != "" {
		t.Error("a second command")
	}
}

// Others on the server crash too. Nothing of theirs may be looked at, said or written down.
func TestCrashOfOthersIsNotRead(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	defer log.SetOutput(os.Stderr)
	p := newFakeProcs(t)
	w, logs := watchOf(p)
	a := w.begin("/sys/fs/cgroup" + cgA)
	d := p.add(601, "/system.slice/secret-shop.service", "secret-shop", "/opt/secret-shop")
	for _, f := range []string{"comm", "exe"} { // reading one would wait forever
		_ = os.Remove(d + "/" + f)
		if err := syscall.Mkfifo(d+"/"+f, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	p.add(602, "/berth.slice/berth-jobs.slice", "conmon", "")
	p.add(603, cgA+"x/container", "node", "/usr/bin/node")
	(*logs)[0].add(trap("secret-shop", 601, "secret-shop"), trap("conmon", 602, "conmon"), trap("node", 603, "node"), trap("gone", 699, "gone"))
	if got := w.end(a); got != "" {
		t.Errorf("%q", got)
	}
	for line := range strings.Lines(out.String()) {
		// A box of an earlier test may still be on its way out. This one has none.
		if !regexp.MustCompile(` t-[0-9a-z]{6}: `).MatchString(line) {
			t.Errorf("the agent wrote %q", line)
		}
	}
	if r := w.begin(""); w.end(r) != "" || w.end(w.begin("/sys/fs/cgroup")) != "" || len(*logs) != 1 {
		t.Error("a box without a cgroup of its own is watched")
	}
}

func TestParseCrash(t *testing.T) {
	for in, want := range map[string]string{
		trap("MainThread", 77, "node"): "77 SIGTRAP MainThread node",
		"6,1,2,-;parse[78]: segfault at 0 ip 0000561b sp 00007ffe error 4 in libc.so.6[7f1c28000+195000] likely on CPU 3 (core 3, socket 0)\n": "78 SIGSEGV parse libc.so.6",
		"6,1,2,c;traps: my prog[79] general protection fault ip:561b sp:7ffe error:0 in prog[2a1b,561b+1000]\n":                                "79 SIGSEGV my prog prog",
		"6,1,2,-;traps: d[80] trap divide error ip:561b sp:7ffe error:0\n":                                                                     "80 SIGFPE d ",
		"4,1,2,-;traps: d[80] trap invalid opcode ip:561b sp:7ffe error:0 in d[561b+1000]\n":                                                   "80 SIGILL d d",
		// The names are the task's own choice, the last number is the kernel's.
		"6,1,2,-;traps: x[1] trap int3[81] trap int3 ip:561b sp:7ffe error:0 in x[561b+1000]\n":  "81 SIGTRAP x[1] trap int3 x",
		"6,1,2,-;traps: x[82] trap int3 ip:561b sp:7ffe error:0 in x[1] trap int3 [561b+1000]\n": "82 SIGTRAP x ",
		`6,1,2,-;x\x0a[83]: segfault at 0 ip 0 sp 0 error 4` + "\n":                              "83 SIGSEGV x\n ",
		"14,1,2,-;traps: x[1] trap int3 ip:561b sp:7ffe error:0\n":                               "", // a program wrote it
		"6,1,2,-;[UFW BLOCK] IN=eth0 SRC=192.0.2.1\n":                                            "",
		"6,1,2,-;Out of memory: Killed process 5 (x) total-vm:1kB\n":                             "",
		"6,1,2,-;a very long name indeed[5]: segfault at 0 ip 0 sp 0\n":                          "",
		"": "", ";": "", "6,1,2,-": "",
	} {
		got := ""
		if c := parseCrash([]byte(in)); c != nil {
			got = fmt.Sprintf("%d %s %s %s", c.pid, c.signal, c.comm(), c.file())
		}
		if got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

func TestCrashName(t *testing.T) {
	p := newFakeProcs(t)
	for i, x := range []struct{ comm, exe, file, want string }{
		{"MainThread", "/usr/bin/node", "node", "node"},
		{"MainThread", "", "node", "node"}, // its memory is gone, and the link with it
		{"parse", "", "libc.so.6", "parse"},
		{"parse", "/work/parse (deleted)", "x", "parse"},
		{"x", "/work/a\x1b[2J\u202eb", "x", "a[2Jb"},
	} {
		w, logs := watchOf(p)
		r := w.begin("/sys/fs/cgroup" + cgA)
		p.add(900+i, cgA, x.comm, x.exe)
		(*logs)[0].add(trap(x.comm, 900+i, x.file))
		if got := w.end(r); got != x.want+": SIGTRAP" {
			t.Errorf("%+v: %q", x, got)
		}
	}
	// The number has gone to another process of the task.
	w, logs := watchOf(p)
	r := w.begin("/sys/fs/cgroup" + cgA)
	p.add(950, cgA, "bash", "/bin/bash")
	(*logs)[0].add(trap("node", 950, "node"))
	if got := w.end(r); got != "" {
		t.Errorf("%q", got)
	}
}

func TestCrashOnlyOfAFailure(t *testing.T) {
	for _, r := range []string{"ok", "timeout", "stopped", "oom", "evicted", "lost", "client-lost"} {
		if got := crashOf(&api.Done{Result: r, ExitCode: 139}, "node: SIGTRAP"); got != "" {
			t.Errorf("%s: %q", r, got)
		}
	}
	if got := crashOf(&api.Done{Result: "failed", ExitCode: 139}, "node: SIGTRAP"); got != "node: SIGTRAP" {
		t.Error(got)
	}
}

// Commands start and end while the log speaks.
func TestCrashWatchAtOnce(t *testing.T) {
	p := newFakeProcs(t)
	p.add(501, cgA, "node", "/usr/bin/node")
	w, _ := watchOf(p)
	open := w.open
	var mu sync.Mutex
	w.open = func() (kernelLog, error) {
		mu.Lock()
		defer mu.Unlock()
		l, _ := open()
		f := l.(*fakeLog)
		f.add(slices.Repeat([]string{trap("node", 501, "node")}, 5)...)
		for range 50 {
			f.wake <- struct{}{}
		}
		return l, nil
	}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			for range 50 {
				if got := w.end(w.begin("/sys/fs/cgroup" + cgB)); got != "" {
					t.Errorf("%d: %q", i, got)
				}
			}
		})
	}
	wg.Wait()
	if len(w.runs) != 0 || w.log != nil {
		t.Error("something is left open")
	}
}
