package agent

import (
	"bytes"
	"cmp"
	"errors"
	"log"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/lubluniky/berth/internal/api"
)

// A program that crashes inside a task mostly ends as "exit 1": whatever started it reports
// a failed test. The kernel writes down more, a line with the number of the process, so the
// agent reads its log while commands run, and only then. The number belongs to one of our
// tasks or the line is dropped unread: others on this server crash too.

// kernelLog gives the records that come after it was opened.
type kernelLog interface {
	// next returns nil when there is no other record yet.
	next() []byte
	// follow calls f whenever there may be one, until close.
	follow(f func())
	// close waits for f.
	close()
}

type crashWatch struct {
	fs   procFS
	open func() (kernelLog, error)

	mu   sync.Mutex // never held during close
	log  kernelLog
	runs map[*crashRun]bool
	said bool
}

// crashRun is one command.
type crashRun struct {
	cg   string // as /proc shows it
	what string // the first program that crashed: "node: SIGTRAP"
}

func newCrashWatch(fs procFS) *crashWatch {
	return &crashWatch{fs: fs, open: openKernelLog, runs: map[*crashRun]bool{}}
}

// begin is called before a command starts in the cgroup, end after it has ended.
func (w *crashWatch) begin(cg string) *crashRun {
	r := &crashRun{cg: strings.TrimPrefix(cg, w.fs.cgroup)}
	if r.cg == "" || r.cg == "/" {
		return r
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.log == nil {
		l, err := w.open()
		if err != nil {
			if !w.said && !errors.Is(err, errors.ErrUnsupported) {
				log.Printf("no crash reports: %v", err)
				w.said = true
			}
			return r
		}
		w.log = l
		// At once, not when the command ends: a crashed process can be asked for its cgroup
		// only until its parent has taken note.
		go l.follow(func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			if w.log == l {
				w.read()
			}
		})
	}
	w.read() // what happened before is not this command's
	w.runs[r] = true
	return r
}

func (w *crashWatch) end(r *crashRun) string {
	w.mu.Lock()
	var done kernelLog
	if w.runs[r] {
		w.read() // the line is in the log before the process is gone
		delete(w.runs, r)
		if len(w.runs) == 0 {
			done, w.log = w.log, nil
		}
	}
	what := r.what
	w.mu.Unlock()
	if done != nil {
		done.close()
	}
	return what
}

// seen is what is known of a command so far.
func (w *crashWatch) seen(r *crashRun) string {
	if r == nil {
		return ""
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return r.what
}

// saw adds what was known before.
func (w *crashWatch) saw(r *crashRun, what string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	r.what = cmp.Or(what, r.what)
}

func (w *crashWatch) read() {
	for b := w.log.next(); b != nil; b = w.log.next() {
		c := parseCrash(b)
		if c == nil {
			continue
		}
		if r, name := w.owner(c); r != nil && r.what == "" {
			r.what = name + ": " + c.signal
		}
	}
}

// owner finds the command whose process that is, and what its program is called.
func (w *crashWatch) owner(c *crashLine) (*crashRun, string) {
	p := w.fs.open(c.pid)
	if p == nil {
		return nil, ""
	}
	defer p.Close()
	cg := cgroupOf(p)
	for r := range w.runs {
		if !within(cg, r.cg) {
			continue
		}
		// Were the number somebody else's by now, the name would hardly be the same.
		comm, now := c.comm(), string(bytes.TrimSuffix(readSome(p.Open("comm"))(64), []byte("\n")))
		if now != comm {
			return nil, ""
		}
		exe, _ := p.Readlink("exe") // gone as soon as the process has given its memory back
		name := filepath.Base(strings.TrimSuffix(exe, " (deleted)"))
		if exe == "" {
			// Threads have names of their own ("MainThread" is Node's), and code that was not
			// in a library was in the program.
			name = c.file()
			if name == "" || strings.Contains(name, ".so") {
				name = comm
			}
		}
		return r, cmp.Or(api.CleanText(name, 40), "?")
	}
	return nil, ""
}

// crashLine is what the kernel says about a process that dies of its own mistake:
//
//	traps: MainThread[4711] trap int3 ip:1c0ff3e sp:7ffd1a2b error:0 in node[f3e000+1d3a000]
//	parse[4712]: segfault at 0 ip 0000561b sp 00007ffe error 4 in parse[561b+1000]
//	traps: parse[4713] general protection fault ip:561b sp:7ffe error:0 in parse[561b+1000]
type crashLine struct {
	pid    int // of the thread, as the server counts
	signal string
	name   []byte
	rest   []byte
}

// A task chooses the names of its programs, "x[1] trap int3" is one: 15 bytes at most, and
// the kernel's own number comes last.
var crashRe = regexp.MustCompile(`(?s)^(?:traps: )?(.{0,15})\[(\d{1,10})\](: segfault at | general protection | trap int3 | trap invalid opcode | trap divide error | trap alignment check | trap stack segment )`)

var crashSignals = map[string]string{"segfault at": "SIGSEGV", "general protection": "SIGSEGV", "trap int3": "SIGTRAP", "trap invalid opcode": "SIGILL",
	"trap divide error": "SIGFPE", "trap alignment check": "SIGBUS", "trap stack segment": "SIGBUS"}

// parseCrash reads a record of /dev/kmsg: "6,1234,5678901,-;text", then lines with details.
func parseCrash(b []byte) *crashLine {
	head, text, ok := bytes.Cut(b, []byte(";"))
	prio, _, _ := bytes.Cut(head, []byte(","))
	if n, err := strconv.Atoi(string(prio)); !ok || err != nil || n>>3 != 0 { // programs can write there too
		return nil
	}
	text, _, _ = bytes.Cut(text, []byte("\n"))
	text = unescape(text)
	m := crashRe.FindSubmatchIndex(text)
	if m == nil {
		return nil
	}
	pid, err := strconv.Atoi(string(text[m[4]:m[5]]))
	if err != nil || pid < 1 {
		return nil
	}
	return &crashLine{pid: pid, signal: crashSignals[strings.Trim(string(text[m[6]:m[7]]), ": ")], name: text[m[2]:m[3]], rest: text[m[1]:]}
}

func (c *crashLine) comm() string { return string(c.name) }

var crashFileRe = regexp.MustCompile(` in ([^\[/]{1,255})\[[0-9a-f,]+\+`)

// file is what was running at that moment: the program or a library.
func (c *crashLine) file() string {
	if m := crashFileRe.FindSubmatch(c.rest); m != nil {
		return string(m[1])
	}
	return ""
}

// unescape undoes what the log does to bytes that are not plain text: \x0a.
func unescape(b []byte) []byte {
	if !bytes.Contains(b, []byte(`\x`)) {
		return b
	}
	out := make([]byte, 0, len(b))
	for i := 0; i < len(b); i++ {
		if b[i] == '\\' && i+3 < len(b) && b[i+1] == 'x' {
			if n, err := strconv.ParseUint(string(b[i+2:i+4]), 16, 8); err == nil {
				out = append(out, byte(n))
				i += 3
				continue
			}
		}
		out = append(out, b[i])
	}
	return out
}

// crashCodes are the exit codes of a shell for a program that crashed. Not among them: 137,
// 143 and 130, by which somebody else ends a program.
var crashCodes = map[int]string{128 + 4: "SIGILL", 128 + 5: "SIGTRAP", 128 + 6: "SIGABRT", 128 + 7: "SIGBUS", 128 + 8: "SIGFPE", 128 + 11: "SIGSEGV", 128 + 31: "SIGSYS"}

// crashOf decides what a finished command says about crashes. seen comes from the kernel.
// Without it only the command's own exit code is left, and that names no program.
func crashOf(d *api.Done, seen string) string {
	if d.Result != "failed" {
		return ""
	}
	return cmp.Or(seen, crashCodes[d.ExitCode])
}
