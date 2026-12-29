package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// TestMain lets the test binary be the agent itself, and the program that is asked whether it
// could go on.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == TakeCommand {
		if err := CheckHandover(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if dir := os.Getenv("BERTH_TEST_AGENT"); dir != "" {
		log.Fatal(agentOfTest(dir))
	}
	os.Exit(m.Run())
}

// noPodman has no containers: a box is nothing, and its commands are children like those of
// the real one, through all that Podman does with them.
type noPodman struct{ *Podman }

func (noPodman) Create(context.Context, BoxSpec) error { return nil }
func (noPodman) KillAll(string) error                  { return nil }
func (noPodman) KillNow(string) error                  { return errors.New("no container") }
func (noPodman) KillEverything() error                 { return nil }
func (noPodman) Weigh() map[string]int                 { return nil }
func (noPodman) KillPack(string, string) error         { return nil }
func (noPodman) Alive(string) bool                     { return true }
func (noPodman) Usage(string) Usage                    { return Usage{} }
func (noPodman) SetWeight(string, int) error           { return nil }
func (noPodman) SetCores(string, []int) error          { return nil }
func (noPodman) Cgroup(string) string                  { return "" }
func (noPodman) List() ([]string, error)               { return nil, nil }
func (noPodman) Destroy(_ string, stopped func()) error {
	if stopped != nil {
		stopped()
	}
	return nil
}

func agentOfTest(dir string) error {
	log.SetFlags(log.Lmicroseconds)
	podmanDir = dir
	if os.Getenv("BERTH_TEST_HASTE") != "" { // a limit that runs out soon after a replacement
		swapMargin = 0
	}
	was, err := inherited()
	if err != nil {
		return err
	}
	if was != nil {
		reapOthers(was)
	}
	cfg := &Config{Name: "s1", Class: "primary", CPU: 4, MemMB: 64 << 10, DiskGB: 500}
	logs := filepath.Join(dir, "logs")
	_ = os.MkdirAll(logs, 0o700)
	a, err := open(cfg, noPodman{NewPodman(cfg)}, &fakeHost{memory: [2]int{60 << 10, 0}}, dir, logs, []int{0, 1, 2, 3}, was)
	if err != nil {
		return err
	}
	if err := a.KeepResults(filepath.Join(dir, "results")); err != nil {
		return err
	}
	var l net.Listener
	if was != nil {
		l = listener(was.Socket, "socket")
	} else if l, err = net.Listen("unix", filepath.Join(dir, "s")); err != nil {
		return err
	}
	listening.socket = l
	if was != nil {
		a.resume()
	}
	go func() { log.Fatal(a.Serve(l, true, nil)) }()
	for range time.Tick(100 * time.Millisecond) {
		a.Tick()
	}
	return nil
}

// choom stands in for the program of this name and the podman behind it: it says that the
// command begins, as our helper in the box does, and becomes the command.
const choom = `#!/bin/sh
for last; do :; done
printf x >&3
exec 3>&-
exec sh -c "$last"
`

type agentProc struct {
	t   *testing.T
	dir string
	env []string
	cmd *exec.Cmd
	hc  *http.Client
	log *bytes.Buffer
}

func startAgent(t *testing.T, env ...string) *agentProc {
	p := &agentProc{t: t, env: env, dir: t.TempDir(), log: &bytes.Buffer{}}
	bin := filepath.Join(p.dir, "bin")
	if err := errors.Join(os.Mkdir(bin, 0o755), os.WriteFile(filepath.Join(bin, "choom"), []byte(choom), 0o755)); err != nil {
		t.Fatal(err)
	}
	p.hc = &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(p.dir, "s"))
	}}}
	p.start()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
		if t.Failed() {
			t.Logf("the agent:\n%s", p.log)
		}
	})
	return p
}

func (p *agentProc) start() {
	p.cmd = exec.Command(os.Args[0], "agent")
	p.cmd.Dir = "/"
	p.cmd.Env = append(append(os.Environ(), p.env...), "BERTH_TEST_AGENT="+p.dir, "PATH="+filepath.Join(p.dir, "bin")+":"+os.Getenv("PATH"))
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	if err := p.cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	for range 100 {
		if p.call("GET", "/v1/status", nil, nil) == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	p.t.Fatalf("the agent does not answer: %s", p.log)
}

func (p *agentProc) req(method, path string, in any) (*http.Response, error) {
	var b io.Reader
	if in != nil {
		j, _ := json.Marshal(in)
		b = bytes.NewReader(j)
	}
	r, _ := http.NewRequest(method, "http://s1"+path, b)
	r.Header.Set(api.Header, "1")
	res, err := p.hc.Do(r)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != 200 {
		defer res.Body.Close()
		f := &api.Fail{}
		_ = json.NewDecoder(res.Body).Decode(f)
		return nil, f
	}
	return res, nil
}

func (p *agentProc) call(method, path string, in, out any) error {
	res, err := p.req(method, path, in)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// must repeats a request whose connection broke, as clients do.
func (p *agentProc) must(method, path string, in, out any) {
	p.t.Helper()
	var err error
	for range 20 {
		if err = p.call(method, path, in, out); err == nil || api.CodeOf(err) != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		p.t.Errorf("%s %s: %v", method, path, err)
	}
}

func (p *agentProc) swap() {
	p.t.Helper()
	var s, n api.ServerStatus
	p.must("GET", "/v1/status", nil, &s)
	if err := p.call("POST", "/v1/swap?bin="+os.Args[0], nil, nil); err == nil || api.CodeOf(err) != "" {
		p.t.Fatalf("it was not replaced: %v", err)
	}
	p.must("GET", "/v1/status", nil, &n)
	if n.Swapped != s.Swapped+1 {
		p.t.Fatalf("replaced %d times instead of %d: %s", n.Swapped, s.Swapped+1, p.log)
	}
}

func (p *agentProc) box(id string, cpu int) string {
	p.t.Helper()
	var b api.Box
	no := false
	p.must("POST", "/v1/box", api.BoxRequest{RequestID: id, Agent: "a-" + id, Project: "p", Command: id, Image: BaseName, CPU: cpu, MemMB: 256, DiskGB: 1, LateCores: true, Foreign: &no}, &b)
	p.must("GET", "/v1/box/"+b.ID+"?wait=5", nil, &b)
	return b.ID
}

func (p *agentProc) exec(box, req, cmd string, timeout int) string {
	p.t.Helper()
	var e api.ExecReply
	p.must("POST", "/v1/box/"+box+"/exec", api.ExecRequest{RequestID: req, Command: cmd, Queue: true, WaitS: 600, TimeoutS: timeout}, &e)
	return e.ID
}

// follow reads the output to its end, over as many connections as it takes.
func (p *agentProc) follow(id string) (out, errs string, d *api.Done) {
	var o, e strings.Builder
	off := int64(0)
	for try := 0; try < 200; try++ {
		res, err := p.req("GET", "/v1/log/"+id+"?exact=1&follow=1&offset="+strconv.FormatInt(off, 10), nil)
		if api.CodeOf(err) != "" {
			p.t.Errorf("%s: %v", id, err)
			return o.String(), e.String(), &api.Done{}
		}
		if err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		r := bufio.NewReader(res.Body)
		for {
			k, b, err := api.ReadFrame(r)
			if err != nil {
				break
			}
			if k != api.FramePing {
				off += int64(5 + len(b))
			}
			switch k {
			case api.FrameStdout:
				o.Write(b)
			case api.FrameStderr:
				e.Write(b)
			case api.FrameExit:
				d = &api.Done{}
				_ = json.Unmarshal(b, d)
				res.Body.Close()
				return o.String(), e.String(), d
			}
		}
		res.Body.Close()
	}
	p.t.Errorf("%s has no end", id)
	return o.String(), e.String(), &api.Done{}
}

func numbers(n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintln(&b, i)
	}
	return b.String()
}

const count = `i=0; while [ $i -lt %d ]; do i=$((i+1)); echo $i; echo $i >&2; sleep 0.0%d; done; exit %d`

// The agent is replaced ten times while commands run, wait, begin and end. Nobody loses a
// number, each ends once and with its own code, and the process stays the same.
func TestSwapUnderTasks(t *testing.T) {
	p := startAgent(t, "BERTH_TEST_HASTE=1")
	pid := p.cmd.Process.Pid
	var wg sync.WaitGroup
	check := func(id string, n, code int) {
		out, errs, d := p.follow(id)
		if out != numbers(n) || errs != numbers(n) {
			t.Errorf("%s: %d and %d of %d numbers came, or others", id, strings.Count(out, "\n"), strings.Count(errs, "\n"), n)
		}
		if d.ExitCode != code || d.Result != map[bool]string{true: "ok", false: "failed"}[code == 0] || d.Crash != "" {
			t.Errorf("%s ended with %d instead of %d: %+v", id, d.ExitCode, code, d)
		}
	}
	long := p.box("long", 1)
	first := p.exec(long, "r1", fmt.Sprintf(count, 700, 2, 7), 600)
	second := p.exec(long, "r2", fmt.Sprintf(count, 20, 1, 3), 600) // waits for the first
	wg.Go(func() { check(first, 700, 7); check(second, 20, 3) })
	bulk := p.exec(p.box("bulk", 1), "r3", `i=0; while [ $i -lt 300 ]; do i=$((i+1)); head -c 50000 /dev/zero | tr '\0' x; sleep 0.02; done`, 600)
	wg.Go(func() {
		if out, _, d := p.follow(bulk); len(out) != 300*50000 || d.ExitCode != 0 {
			t.Errorf("%d bytes came of %d: %+v", len(out), 300*50000, d)
		}
	})
	late := p.exec(p.box("late", 1), "r4", "exec sleep 60", 5)
	begun := time.Now()
	wg.Go(func() {
		_, _, d := p.follow(late)
		if took := time.Since(begun); d.Result != "timeout" || took < 4*time.Second || took > 9*time.Second {
			t.Errorf("a limit of 5 s ended it after %s: %+v", took, d)
		}
	})
	stop := make(chan struct{})
	short := 0
	wg.Go(func() { // short ones all the time: some end just while there is no agent
		for ; ; short++ {
			select {
			case <-stop:
				return
			default:
			}
			b := p.box(fmt.Sprint("short", short), 1)
			check(p.exec(b, "r", fmt.Sprintf(count, short%7, 1, short%5), 60), short%7, short%5)
			p.must("DELETE", "/v1/box/"+b+"?done=1", nil, nil)
		}
	})
	fds := 0
	for n := range 10 {
		time.Sleep(600 * time.Millisecond)
		p.swap()
		if n == 1 {
			fds = countFDs(pid)
		}
	}
	close(stop)
	wg.Wait()
	if short < 5 {
		t.Error("too few short commands:", short)
	}

	// One that has been taken over is stopped like any other, and its box goes.
	b := p.box("stop", 1)
	id := p.exec(b, "r", "echo here; exec sleep 60", 600)
	p.swap()
	p.must("DELETE", "/v1/box/"+b+"/exec/"+id, nil, nil)
	if out, _, d := p.follow(id); d.Result != "stopped" || out != "here\n" {
		t.Errorf("%q %+v", out, d)
	}
	p.must("DELETE", "/v1/box/"+long+"?done=1", nil, nil)

	var s api.ServerStatus
	p.must("GET", "/v1/status", nil, &s)
	seen := map[string]int{}
	for _, d := range s.History {
		seen[d.ID]++
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("%s ended %d times", id, n)
		}
	}
	if len(seen) != min(short+5, 200) { // it remembers so many
		t.Errorf("%d commands ended, %d began", len(seen), short+5)
	}
	if s.Swapped != 11 || p.cmd.Process.Pid != pid || syscall.Kill(pid, 0) != nil {
		t.Error("another process, or replaced", s.Swapped, "times")
	}
	if n := countFDs(pid); n > fds+4 {
		t.Errorf("%d open files became %d", fds, n)
	}
	time.Sleep(300 * time.Millisecond)
	if z, _ := exec.Command("sh", "-c", fmt.Sprintf("ps -o stat=,args= --ppid %d | grep -c ^Z", pid)).Output(); strings.TrimSpace(string(z)) != "0" {
		t.Errorf("children that nobody has reaped: %s", z)
	}
	t.Logf("%d short commands", short)
}

// countFDs leaves out the output of commands, which stays open for as long as it is kept.
func countFDs(pid int) (n int) {
	dir := fmt.Sprintf("/proc/%d/fd/", pid)
	l, _ := os.ReadDir(dir)
	for _, f := range l {
		if to, _ := os.Readlink(dir + f.Name()); !strings.Contains(to, "/logs/") {
			n++
		}
	}
	return n
}

// A program that cannot go on is found out before anything has happened, and the agent that
// is there works on.
func TestSwapRefused(t *testing.T) {
	p := startAgent(t)
	b := p.box("x", 1)
	id := p.exec(b, "r", fmt.Sprintf(count, 100, 1, 0), 60)
	old := filepath.Join(p.dir, "old")
	if err := os.WriteFile(old, []byte("#!/bin/sh\necho unknown command >&2; exit 2\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// One that says yes twice and is not there any more: then the way back is needed.
	broken := filepath.Join(p.dir, "broken")
	if err := os.WriteFile(broken, []byte("#!/bin/sh\necho '"+takesIt+"'\n[ -e "+broken+".asked ] && rm "+broken+"\n: > "+broken+".asked\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, bin := range []string{old, broken, "/none", "relative"} {
		if err := p.call("POST", "/v1/swap?bin="+bin, nil, nil); err == nil || api.CodeOf(err) == "" {
			t.Errorf("%s: %v", bin, err)
		}
	}
	out, _, d := p.follow(id)
	if out != numbers(100) || d.ExitCode != 0 {
		t.Errorf("%d numbers, %+v", strings.Count(out, "\n"), d)
	}
	if err := os.WriteFile(swapOffPath(p.dir), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.call("POST", "/v1/swap?bin="+os.Args[0], nil, nil); api.CodeOf(err) != "unsupported" {
		t.Error("turned off:", err)
	}
	var s api.ServerStatus
	p.must("GET", "/v1/status", nil, &s)
	if s.Swapped != 0 || strings.Contains(strings.Join(s.Features, " "), api.Swap) {
		t.Error(s.Swapped, s.Features)
	}
}

// A replacement that takes long holds up no time limit.
func TestSwapKeepsDeadlines(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{1, 16} {
		for _, says := range []string{"exit 1", "echo '" + takesIt + "'"} {
			t.Run(fmt.Sprint(limit, " ", says), func(t *testing.T) {
				t.Parallel()
				p := startAgent(t)
				slow := filepath.Join(p.dir, "slow")
				script := fmt.Sprintf("#!/bin/sh\n[ \"$1\" = %s ] || exec %s \"$@\"\nif [ -e %s.once ]; then sleep 5; %s; else touch %s.once; echo '%s'; fi\n", TakeCommand, os.Args[0], slow, says, slow, takesIt)
				if err := os.WriteFile(slow, []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
				b := p.box("x", 1)
				id := p.exec(b, "r", fmt.Sprintf("echo begun; sleep %d; echo late", limit+1), limit)
				go func() { _ = p.call("POST", "/v1/swap?bin="+slow, nil, nil) }()
				if out, _, d := p.follow(id); d.Result != "timeout" || d.ExitCode != 124 || out != "begun\n" {
					t.Errorf("%q %+v", out, d)
				}
			})
		}
	}
}

// The output of a command is still written to although its name is gone.
func TestSwapWithoutOutputFile(t *testing.T) {
	t.Parallel()
	p := startAgent(t)
	b := p.box("x", 1)
	id := p.exec(b, "r", "echo begun; sleep 2; exit 3", 30)
	time.Sleep(200 * time.Millisecond)
	if err := os.Remove(filepath.Join(p.dir, "logs", id+".log")); err != nil {
		t.Fatal(err)
	}
	p.swap()
	if out, _, d := p.follow(id); out != "begun\n" || d.ExitCode != 3 {
		t.Errorf("%q %+v", out, d)
	}
}

// The switch counts also between two attempts.
func TestSwapTurnedOffMeanwhile(t *testing.T) {
	t.Parallel()
	p := startAgent(t)
	slow := filepath.Join(p.dir, "slow")
	if err := os.WriteFile(slow, []byte(fmt.Sprintf("#!/bin/sh\n[ -e %s.once ] && sleep 5\n: > %s.once\necho '%s'\n", slow, slow, takesIt)), 0o755); err != nil {
		t.Fatal(err)
	}
	said := make(chan error, 1)
	go func() { said <- p.call("POST", "/v1/swap?bin="+slow, nil, nil) }()
	time.Sleep(time.Second)
	if err := os.WriteFile(swapOffPath(p.dir), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := <-said; api.CodeOf(err) != "unsupported" {
		t.Error(err)
	}
}

type shyListener struct{ *net.TCPListener }

type shyConn struct {
	syscall.RawConn
	l shyListener
}

func (l shyListener) SyscallConn() (syscall.RawConn, error) {
	r, err := l.TCPListener.SyscallConn()
	return shyConn{r, l}, err
}

// Control is followed by the end of the listener, as when the tailnet goes away just then.
func (c shyConn) Control(f func(uintptr)) error {
	return errors.Join(c.RawConn.Control(f), c.l.Close())
}

func TestSwapWhileAListenerCloses(t *testing.T) {
	if os.Getenv(handoverEnv) != "" { // the next program
		h, err := inherited()
		if err != nil || h == nil || h.Tailnet == 0 {
			t.Fatal(err, h)
		}
		l := listener(h.Tailnet, "tailnet")
		if l == nil {
			t.Fatal("no listener")
		}
		return
	}
	if os.Getenv("BERTH_TEST_SHY") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestSwapWhileAListenerCloses$")
		cmd.Env = append(os.Environ(), "BERTH_TEST_SHY=1")
		if b, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(b), "PASS") {
			t.Errorf("%v: %s", err, b)
		}
		return
	}
	a, _, _ := setup(t, newRT())
	a.RT = carried{newRT()}
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	listening.set(shyListener{l}, "local")
	_, err = a.swapOnce(os.Args[0])
	t.Fatal("still here:", err)
}

// The name of an output is gone, the command ends, and the agent is replaced twice: whoever
// asks after that still gets all of it.
func TestSwapKeepsNamelessOutput(t *testing.T) {
	p := startAgent(t)
	id := p.exec(p.box("logs", 1), "r", "echo before; sleep 1; echo after; exit 7", 60)
	res, err := p.req("GET", "/v1/log/"+id+"?exact=1&follow=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	k, data, err := api.ReadFrame(res.Body)
	res.Body.Close()
	if err != nil || k != api.FrameStdout || string(data) != "before\n" {
		t.Fatal(k, string(data), err)
	}
	if err := os.Remove(filepath.Join(p.dir, "logs", id+".log")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p.dir, "logs", id+".log"), []byte("another file has the name"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= 3; i++ {
		if i > 0 {
			p.swap()
		}
		if out, _, d := p.follow(id); out != "before\nafter\n" || d.ExitCode != 7 {
			t.Fatalf("after %d replacements: %q, exit %d", i, out, d.ExitCode)
		}
	}
}

func TestAgentActive(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	for _, c := range []struct {
		script  string
		on, bad bool
	}{
		{"echo active", true, false},
		{"echo reloading; exit 0", true, false},
		{"echo inactive; exit 3", false, false},
		{"echo activating; exit 3", false, false},
		{"echo failed; exit 3", false, false},
		{"echo Failed to connect to bus >&2; exit 1", false, true},
		{"exit 0", false, true},
	} {
		if err := os.WriteFile(filepath.Join(dir, "systemctl"), []byte("#!/bin/sh\n"+c.script+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		if on, err := agentActive(); on != c.on || (err != nil) != c.bad {
			t.Errorf("%s: %v, %v", c.script, on, err)
		}
	}
}

// The place for outputs fails once, in the middle of a task: that stops no replacement later.
func TestSwapAfterAnOutputCouldNotBeMade(t *testing.T) {
	p := startAgent(t)
	box := p.box("logs", 1)
	var e api.ExecReply
	p.must("POST", "/v1/box/"+box+"/exec", api.ExecRequest{RequestID: "r", Command: "echo ok", Prep: true}, &e)
	if out, _, d := p.follow(e.ID); out != "ok\n" || d.ExitCode != 0 {
		t.Fatal(out, d)
	}
	dir := filepath.Join(p.dir, "logs")
	if err := os.Rename(dir, dir+".old"); err != nil {
		t.Fatal(err)
	}
	if err := p.call("POST", "/v1/box/"+box+"/exec", api.ExecRequest{RequestID: "bad", Command: "echo bad", Prep: true}, &e); api.CodeOf(err) != "internal" {
		t.Fatal("it began without a place for its output:", err)
	}
	if err := os.Rename(dir+".old", dir); err != nil {
		t.Fatal(err)
	}
	p.swap()
	if out, _, d := p.follow(p.exec(box, "next", "echo alive; exit 7", 60)); out != "alive\n" || d.ExitCode != 7 {
		t.Fatal(out, d)
	}
}
