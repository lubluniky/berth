package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// TestMain lets the test binary be berth itself: these tests see what a user sees.
func TestMain(m *testing.M) {
	if os.Getenv("BERTH_TEST_MAIN") != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// berth starts the command in a home of its own.
func berth(t *testing.T, home string, stdin io.Reader, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	cmd.Dir = home
	cmd.Env = append(os.Environ(), "BERTH_TEST_MAIN=1", "HOME="+home, "BERTH_CONFIG_DIR="+home, "PATH="+home+":"+os.Getenv("PATH"))
	var out, errb bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, &out, &errb
	err := cmd.Run()
	var x *exec.ExitError
	if err != nil && !errors.As(err, &x) || ctx.Err() != nil {
		t.Fatalf("berth %v: %v %v %s", args, err, ctx.Err(), &errb)
	}
	return cmd.ProcessState.ExitCode(), out.String(), errb.String()
}

func write(t *testing.T, path, text string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), mode); err != nil {
		t.Fatal(err)
	}
}

// oneBox is an agent with one box, which is a directory here. Its commands start without
// input, as on a server.
type oneBox struct {
	dir  string
	mu   sync.Mutex
	log  []byte
	n    int
	said []string
	busy bool
	line bool // a command sent while another runs waits for it, as on a newer server
}

func (b *oneBox) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	say := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	switch p := r.URL.Path; {
	case p == "/v1/status":
		s := api.ServerStatus{Machine: api.Machine{Name: "bear", Class: "primary", State: "online", CPUTotal: 8, CPULimit: 8, MemLimitMB: 16384}}
		if b.line {
			s.Features = []string{api.ExecQueue}
		}
		say(s)
	case r.Method == "PUT":
		if err := tree.Unpack(r.Body, b.dir, tree.UnpackOptions{Symlinks: true}); err != nil {
			w.WriteHeader(500)
			say(api.Failf("internal", "%v", err))
			return
		}
		say(struct{}{})
	case strings.HasSuffix(p, "/exec"):
		var q api.ExecRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		if b.busy && !b.line { // the real one refuses our own steps too
			w.WriteHeader(409)
			say(api.Failf("busy", "bear-abcdef already runs a command"))
			return
		}
		b.said = append(b.said, q.Command)
		cmd := exec.Command("bash", "-c", strings.ReplaceAll(q.Command, "/work/", b.dir+"/"))
		cmd.Dir = filepath.Join(b.dir, q.Cwd)
		out, _ := cmd.CombinedOutput()
		b.n++
		id := fmt.Sprintf("bear-abcdef.%d", b.n)
		d, _ := json.Marshal(api.Done{ID: id, ExitCode: cmd.ProcessState.ExitCode(), Result: "ok"})
		var l bytes.Buffer
		for len(out) > 0 {
			n := min(len(out), 1<<16)
			_, _ = api.WriteFrame(&l, api.FrameStdout, out[:n])
			out = out[n:]
		}
		_, _ = api.WriteFrame(&l, api.FrameExit, d)
		b.log = l.Bytes()
		say(api.ExecReply{ID: id})
	case strings.HasPrefix(p, "/v1/log/"):
		_, _ = w.Write(b.log)
	default:
		say(api.Box{ID: "bear-abcdef", State: map[bool]string{true: "running", false: "idle"}[b.busy], CPU: 2})
	}
}

// commands returns what was started since the last call.
func (b *oneBox) commands() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	said := b.said
	b.said = nil
	return said
}

func (b *oneBox) setBusy() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.busy = true
}

func newBox(t *testing.T) (home string, b *oneBox) {
	t.Helper()
	home, b = t.TempDir(), &oneBox{dir: t.TempDir()}
	s := httptest.NewServer(b)
	t.Cleanup(s.Close)
	write(t, filepath.Join(home, "config.json"), `{"client":"me","servers":[{"name":"bear","addr":"`+strings.TrimPrefix(s.URL, "http://")+`"}]}`, 0o600)
	return home, b
}

// Several tasks end in one go. What goes wrong with one is told, and leaves the others alone.
func TestStopSeveral(t *testing.T) {
	var mu sync.Mutex
	var gone []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, _ := strings.CutPrefix(r.URL.Path, "/v1/box/")
		switch {
		case id == "bear-000009":
			w.WriteHeader(503)
			_ = json.NewEncoder(w).Encode(api.Failf("busy", "not now"))
			return
		case r.URL.Path == "/v1/status":
			_ = json.NewEncoder(w).Encode(api.ServerStatus{Boxes: []api.Box{{ID: "bear-000001", Agent: "me"}, {ID: "bear-000002", Agent: "you"}}})
			return
		case r.Method != "DELETE":
			t.Error("to ask for a box prolongs it:", r.Method, r.URL.Path) // whoever it belongs to
		default:
			mu.Lock()
			gone = append(gone, id)
			mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(struct{}{})
	}))
	defer s.Close()
	home := t.TempDir()
	write(t, filepath.Join(home, "config.json"), `{"client":"me","servers":[{"name":"bear","addr":"`+strings.TrimPrefix(s.URL, "http://")+`"}]}`, 0o600)
	for _, c := range []struct {
		args string
		code int
		gone string
		says string // all of these
	}{
		{"bear-000001", 0, "bear-000001", ""},
		{"bear-000001 bear-000002", 0, "bear-000001 bear-000002", ""},
		{"bear-000001 bear-000002 --as me", 125, "bear-000001", "bear-000002 was started as you"},
		{"--as me bear-000002", 125, "", "was started as you"},
		{"--as me bear-000001 --json", 0, "bear-000001", ""},
		{"bear-000001 --as --json bear-000002", 2, "", "--as wants one name"},
		{"bear-000001 --as --json bear-000002 --as me", 2, "", "--as wants one name"},
		{"bear-000001 --as me --as you", 2, "", "--as wants one name"},
		{"bear-000001 bear-000002 --as=", 2, "", "--as wants one name"},
		{"bear-000001 bear-000002 --json", 125, "", "one task ID"},
		{"", 2, "", "task ID"},
		{"bear-000009 wolf-000001 bear-000001 nonsense", 125, "bear-000001", "not now|wolf|nonsense"},
	} {
		for _, cmd := range []string{"rm", "stop"} {
			mu.Lock()
			gone = nil
			mu.Unlock()
			code, out, errs := berth(t, home, nil, append([]string{cmd}, strings.Fields(c.args)...)...)
			mu.Lock()
			if code != c.code || strings.Join(gone, " ") != c.gone {
				t.Errorf("%s %s: %d, gone %q: %s", cmd, c.args, code, gone, out+errs)
			}
			mu.Unlock()
			for _, w := range strings.Split(c.says, "|") {
				if !strings.Contains(out+errs, w) {
					t.Errorf("%s %s does not say %q: %s", cmd, c.args, w, out+errs)
				}
			}
		}
	}
}

// Input either reaches the command whole or berth says that it does not.
func TestStdin(t *testing.T) {
	home, b := newBox(t)
	long := strings.Repeat("\x00\xff line\n", 60_000) // more than one argument or one request takes
	for _, cmd := range [][]string{{"exec", "bear-abcdef"}, {"run", "--no-tree", "--boat", "never"}} {
		do := func(in io.Reader, command string, flags ...string) (int, string, string) {
			t.Helper()
			return berth(t, home, in, append(append(cmd[:len(cmd):len(cmd)], flags...), "--", command)...)
		}
		what := cmd[0]
		if code, out, errs := do(strings.NewReader(long), "cat", "--stdin"); code != 0 || out != long {
			t.Errorf("%s --stdin: %d, %d of %d bytes, %s", what, code, len(out), len(long), errs)
		}
		if code, out, errs := do(strings.NewReader("x\n"), "ls -A; cat; exit 7", "--stdin"); code != 7 || out != "x\n" {
			t.Errorf("%s --stdin: the tree is not clean, or the exit code is lost: %d %q %s", what, code, out, errs)
		}
		if code, out, errs := do(strings.NewReader(""), "wc -c | tr -d ' '", "--stdin"); code != 0 || out != "0\n" {
			t.Errorf("%s --stdin with nothing: %d %q %s", what, code, out, errs)
		}
		b.commands()
		file := filepath.Join(home, "in")
		write(t, file, "data\n", 0o600)
		f, err := os.Open(file)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		for name, in := range map[string]io.Reader{"pipe": strings.NewReader("data\n"), "file": f} {
			if code, _, errs := do(in, "cat"); code != 2 || !strings.Contains(errs, "--stdin") || !strings.Contains(errs, "</dev/null") {
				t.Errorf("%s, data in a %s: %d %s", what, name, code, errs)
			}
		}
		if code, _, errs := do(strings.NewReader("key ghp_"+strings.Repeat("a1B2", 9)+"\n"), "cat", "--stdin"); code != 77 || !strings.Contains(errs, "GitHub token") {
			t.Errorf("%s, a secret: %d %s", what, code, errs)
		}
		if said := b.commands(); len(said) > 0 {
			t.Errorf("%s started %q all the same", what, said)
		}
		// Agents start commands with a pipe that stays open and empty.
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		if code, out, errs := do(r, "echo hi"); code != 0 || out != "hi\n" || time.Since(began) > 5*time.Second {
			t.Errorf("%s, an open empty pipe: %d %q after %s: %s", what, code, out, time.Since(began), errs)
		}
		begun := filepath.Join(home, "begun")
		_ = os.Remove(begun)
		go func() { // once the command has begun, however long that takes here
			for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
				if _, err := os.Stat(begun); err == nil {
					break
				}
			}
			_, _ = w.WriteString("late\n")
		}()
		if code, out, errs := do(r, "touch "+begun+"; sleep 1; echo hi"); code != 0 || out != "hi\n" || !strings.Contains(errs, "did not get it") {
			t.Errorf("%s, late data: %d %q %s", what, code, out, errs)
		}
		_, _ = io.ReadFull(r, make([]byte, 5))
		w.Close()
		if code, out, errs := do(r, "echo hi"); code != 0 || out != "hi\n" {
			t.Errorf("%s, a closed empty pipe: %d %q %s", what, code, out, errs)
		}
		r.Close()
		if code, out, errs := do(nil, "echo hi"); code != 0 || out != "hi\n" { // /dev/null
			t.Errorf("%s, /dev/null: %d %q %s", what, code, out, errs)
		}
	}
	if code, _, errs := berth(t, home, io.LimitReader(zeros{}, 64<<20+1), "exec", "bear-abcdef", "--stdin", "--", "cat"); code != 2 || !strings.Contains(errs, "64 MB") {
		t.Errorf("too much: %d %s", code, errs)
	}
	b.setBusy()
	if code, _, errs := berth(t, home, strings.NewReader("x"), "exec", "bear-abcdef", "--stdin", "--", "cat"); code == 0 || !strings.Contains(errs, "already runs") {
		t.Errorf("a busy box: %d %s", code, errs)
	}
	b.mu.Lock()
	b.line = true
	b.mu.Unlock()
	if code, out, errs := berth(t, home, strings.NewReader("x"), "exec", "bear-abcdef", "--stdin", "--", "cat"); code != 0 || out != "x" {
		t.Errorf("a busy box where commands wait: %d %q %s", code, out, errs)
	}
	b.commands()
	for range 2 {
		_, _, _ = berth(t, home, strings.NewReader("the same"), "exec", "bear-abcdef", "--stdin", "--", "cat")
	}
	if c := b.commands(); len(c) != 2 || c[0] == c[1] {
		t.Errorf("the first would take the input of the second: %q", c)
	}
	if left, _ := os.ReadDir(b.dir); len(left) > 0 {
		t.Error("the input stays in the box", left)
	}
}

// A loop over the lines of a file has read some of it already: the rest is for the loop, not
// for berth, which must neither refuse nor take a line away.
func TestStdinOfALoop(t *testing.T) {
	home, _ := newBox(t)
	write(t, filepath.Join(home, "list"), "one\ntwo\nthree\n", 0o600)
	for _, cmd := range []string{"exec bear-abcdef", "run --quiet --no-tree --boat never"} {
		c := exec.Command("sh", "-c", `while read -r x; do "$0" `+cmd+` -- "echo got $x" || exit; done <list`, os.Args[0])
		c.Dir = home
		c.Env = append(os.Environ(), "BERTH_TEST_MAIN=1", "HOME="+home, "BERTH_CONFIG_DIR="+home)
		var errs strings.Builder
		c.Stderr = &errs
		if out, err := c.Output(); err != nil || string(out) != "got one\ngot two\ngot three\n" {
			t.Errorf("%s: %v %q\n%s", cmd, err, out, errs.String())
		}
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) { clear(p); return len(p), nil }

// berth up starts no command, so there is nothing to pass input to.
func TestUpGivesNoAdviceOnStdin(t *testing.T) {
	home, _ := newBox(t)
	if code, _, errs := berth(t, home, strings.NewReader("data\n"), "up", "--no-tree", "--boat", "never"); code != 0 || strings.Contains(errs, "stdin") {
		t.Errorf("%d %s", code, errs)
	}
}

// The input is no part of the tree, not even of the commit that --git makes.
func TestStdinBesideATree(t *testing.T) {
	home, b := newBox(t)
	repo := filepath.Join(home, "repo", "sub")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(repo, "a"), "a\n", 0o644)
	if out, err := exec.Command("git", "-C", filepath.Dir(repo), "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	cmd := exec.Command("sh", "-c", `cd repo/sub && echo data | "$0" run --quiet --git --boat never --stdin -- 'cat; git status --short; git ls-files --full-name :/'`, os.Args[0])
	cmd.Dir = home
	cmd.Env = append(os.Environ(), "BERTH_TEST_MAIN=1", "HOME="+home, "BERTH_CONFIG_DIR="+home)
	out, err := cmd.Output()
	said := b.commands()
	if err != nil || string(out) != "data\nsub/a\n" || len(said) == 0 {
		t.Fatalf("%v %q\n%q", err, out, said)
	}
	if got := api.ShownCommand(said[len(said)-1]); !strings.HasPrefix(got, "cat; git") {
		t.Errorf("people are shown %q", got)
	}
}

// fakeSSH answers "ssh -G" and runs everything else here, where berth is of version v. It
// returns what was asked of the server. A v of "says:TEXT" makes TEXT the whole answer to the
// question for the version.
func fakeSSH(t *testing.T, home, v string) (asked func() string) {
	t.Helper()
	log := filepath.Join(home, "ssh.log")
	said, broken := strings.CutPrefix(v, "says:")
	if v = strings.TrimPrefix(v, "says:"+said); broken {
		write(t, filepath.Join(home, "said"), said, 0o600)
	}
	bin := filepath.Join(home, "server-berth")
	if v != "" {
		write(t, bin, "#!/bin/sh\necho '"+v+"'\n", 0o755)
	}
	write(t, filepath.Join(home, "ssh"), `#!/bin/bash
[ "$1" = -G ] && { echo "hostname ${3#*@}"; exit; }
cmd="${@: -1}"
echo "$cmd" >>'`+log+`'
case $cmd in
*uname*) echo "x86_64 ready" ;;
*/usr/local/bin/berth\ version*) [ -e '`+home+`/said' ] && cat '`+home+`/said' || bash -c "${cmd//\/usr\/local\/bin\/berth/`+bin+`}" ;;
*"cat >"*) cat >/dev/null ;;
*" setup "*) echo '{"ok":true,"name":"bear","addr":"127.0.0.1:1"}' ;;
esac
`, 0o755)
	return func() string { b, _ := os.ReadFile(log); return string(b) }
}

func TestServerAddKeepsAnotherVersion(t *testing.T) {
	// api.Version of a test is "dev".
	add := func(v string, flags ...string) (int, string, string) {
		home := t.TempDir()
		asked := fakeSSH(t, home, v)
		code, _, errs := berth(t, home, nil, append([]string{"server", "add", "bear", "--ssh", "root@bear.example", "--no-tailscale"}, flags...)...)
		if _, err := os.Stat(filepath.Join(home, "config.json")); (err == nil) != strings.Contains(asked(), " setup ") {
			t.Errorf("only a server that was set up belongs into the config: %v\n%s", err, asked())
		}
		return code, errs, asked()
	}
	code, errs, asked := add("0.1.0+aaaaaaaaaa")
	if code != 2 || strings.Contains(asked, "cat >") || strings.Contains(asked, " setup") {
		t.Errorf("another version: %d %s\nasked: %s", code, errs, asked)
	}
	for _, w := range []string{"0.1.0+aaaaaaaaaa", "dev", "berth server remember bear", "--update"} {
		if !strings.Contains(errs, w) {
			t.Errorf("%q is not in: %s", w, errs)
		}
	}
	// An answer that does not say what is there is not "no agent", whatever the exit code.
	for _, said := range []string{"", "Welcome to bear\n", "berth-inst", "berth-absent-minded\n"} {
		for _, flags := range [][]string{nil, {"--update"}} {
			code, errs, asked := add("says:"+said, flags...)
			if code == 0 || strings.Contains(asked, "cat >") || strings.Contains(asked, " setup") || !strings.Contains(errs, "nothing changed") {
				t.Errorf("the server says only %q, %v: %d %s\nasked: %s", said, flags, code, errs, asked)
			}
		}
	}
	// On linux/amd64 a test is a server build and gets to the end, elsewhere it stops for want of one.
	for name, l := range map[string][]string{"with --update": {"0.1.0+aaaaaaaaaa", "--update"}, "the same version": {"dev"}, "no agent": {""}} {
		if _, errs, _ := add(l[0], l[1:]...); strings.Contains(errs, "nothing changed") {
			t.Errorf("%s: %s", name, errs)
		}
	}
}

// A Mac that knows a server only through ssh must not switch off its network for the others.
func TestUpdateKeepsTheNetwork(t *testing.T) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skip("only there a test is a server build of berth")
	}
	for name, v := range map[string]string{"an agent": "0.1.0+aaaaaaaaaa", "no agent": ""} {
		home := t.TempDir()
		asked := fakeSSH(t, home, v)
		write(t, filepath.Join(home, "config.json"), `{"client":"me","servers":[{"name":"bear","shell":["ssh","root@bear.example"]}]}`, 0o600)
		_, _, errs := berth(t, home, nil, "server", "add", "bear", "--update")
		if !strings.Contains(asked(), " setup ") {
			t.Fatalf("%s: %s\n%s", name, errs, asked())
		}
		if off := strings.Contains(asked(), "--no-tailscale"); off != (v == "") || strings.Contains(asked(), "--peer") {
			t.Errorf("%s: %s", name, asked())
		}
		if got := servers(t, home); !strings.Contains(got, `"use_shell":true`) {
			t.Errorf("%s: the way in that works is given up: %s", name, got)
		}
	}
}

func servers(t *testing.T, home string) string {
	t.Helper()
	b, _ := os.ReadFile(filepath.Join(home, "config.json"))
	var c struct{ Servers, Watched []map[string]any }
	_ = json.Unmarshal(b, &c)
	b, _ = json.Marshal(c)
	return string(b)
}

const sshWay = `["ssh","-o","BatchMode=yes","-o","ConnectTimeout=10","-o","ServerAliveInterval=15",`

func TestServerRemember(t *testing.T) {
	home := t.TempDir()
	asked := fakeSSH(t, home, "")
	write(t, filepath.Join(home, "config.json"), `{"client":"me","servers":[{"name":"bear","addr":"100.64.0.9:7733"}],"watched":[{"name":"barn","ssh":"root@barn.example"},{"name":"eyes","ssh":"root@100.64.0.5"}]}`, 0o600)
	do := func(want int, args ...string) string {
		t.Helper()
		code, _, errs := berth(t, home, nil, append([]string{"server", "remember"}, args...)...)
		if code != want {
			t.Errorf("remember %v: %d %s", args, code, errs)
		}
		return errs
	}
	before := servers(t, home)
	for _, l := range [][]string{{"fox"}, {"me", "--ssh", "x"}, {"Fox", "--ssh", "x"}, {"fox", "--ssh", "-oProxyCommand=x"}, {"fox", "--ssh", "a b"}, {"fox", "--addr", "8.8.8.8:7733"},
		{"fox", "--ssh", "root@barn.example"}, {"bear", "--addr", "100.64.0.8"}, {"fox", "--addr", "100.64.0.9"}, {"fox", "--addr", "100.64.0.9:7733", "--ssh", "fox"}, {"fox", "--addr", "100.64.0.5"}} {
		do(2, l...)
	}
	if got := servers(t, home); got != before {
		t.Errorf("a refusal has changed the config: %s", got)
	}
	do(0, "barn") // from watched to working, with the way in it had
	do(0, "fox", "--ssh", "fox")
	do(0, "bear", "--ssh", "root@bear.example")
	do(0, "bear", "--addr", "100.64.0.9")
	want := `{"Servers":[{"addr":"100.64.0.9:7733","name":"bear","shell":` + sshWay + `"root@bear.example"]},{"name":"barn","shell":` + sshWay + `"root@barn.example"]},{"name":"fox","shell":` + sshWay + `"fox"]}],"Watched":[{"name":"eyes","ssh":"root@100.64.0.5"}]}`
	if got := servers(t, home); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	do(2, "wolf", "--ssh", "root@fox")
	if asked() != "" {
		t.Error("the server was asked:", asked())
	}
}

func TestImportOverSSH(t *testing.T) {
	home := t.TempDir()
	asked := fakeSSH(t, home, "")
	mine := `{"name":"den","shell":["ssh","my-den"]}`
	write(t, filepath.Join(home, "config.json"), `{"client":"me","servers":[`+mine+`],"watched":[{"name":"eyes","ssh":"root@eyes.example"}]}`, 0o600)
	imp := func(s string) (int, string) {
		code, _, errs := berth(t, home, strings.NewReader(`{"servers":[`+s+`]}`), "import")
		return code, errs
	}
	before := servers(t, home)
	good := `{"name":"good","addr":"100.64.0.7:7733"},`
	for why, s := range map[string]string{
		"another command than ssh":      `{"name":"x","shell":["bash","-c"]}`,
		"options that are not":          `{"name":"x","shell":["ssh","-o","ProxyCommand=touch /tmp/x","root@x"]}`,
		"options that are not berth":    `{"name":"x","shell":["ssh","-i","/key","root@x"]}`,
		"no address for ssh":            `{"name":"x","shell":["ssh","-oProxyCommand=x"]}`,
		"is no address for ssh":         `{"name":"x","shell":["ssh"]}`,
		"neither a tailnet address nor": `{"name":"x"}`,
		"no tailnet address":            `{"name":"x","addr":"8.8.8.8:7733","shell":["ssh","root@x"]}`,
		"no server name":                `{"name":"../x","shell":["ssh","root@x"]}`,
		"watched as eyes":               `{"name":"x","shell":["ssh","root@eyes.example"]}`,
		"only watched":                  `{"name":"eyes","shell":["ssh","root@other"]}`,
	} {
		if code, errs := imp(good + s); code == 0 || !strings.Contains(errs, why) {
			t.Errorf("%s: %d %s", s, code, errs)
		}
	}
	if got := servers(t, home); got != before {
		t.Errorf("a refusal has changed the config: %s", got)
	}
	code, errs := imp(`{"name":"den","shell":["ssh","root@their-den"]},{"name":"barn","use_shell":true,"shell":` + sshWay + `"barn"]},{"name":"bear","addr":"100.64.0.9:7733","shell":["ssh","-i","k","root@bear"]}`)
	want := `{"Servers":[` + mine + `,{"name":"barn","shell":` + sshWay + `"barn"]},{"addr":"100.64.0.9:7733","name":"bear"}],"Watched":[{"name":"eyes","ssh":"root@eyes.example"}]}`
	if got := servers(t, home); code != 0 || got != want {
		t.Errorf("%d %s\ngot  %s\nwant %s", code, errs, got, want)
	}
	// A tailnet address does not take over from the ssh that works here: this Mac may not be let in there.
	code, errs = imp(`{"name":"den","addr":"100.64.0.6:7733"},{"name":"bear","addr":"100.64.0.10:7733"}`)
	want = strings.Replace(want, "100.64.0.9", "100.64.0.10", 1)
	if got := servers(t, home); code != 0 || got != want || !strings.Contains(errs, "berth server remember den --addr 100.64.0.6:7733") {
		t.Errorf("%d %s\ngot  %s\nwant %s", code, errs, got, want)
	}
	_, errs = imp(`{"name":"barn","shell":["ssh","barn"]},{"name":"owl","shell":["ssh","owl"]}`)
	if !strings.Contains(errs, "ssh -o BatchMode=yes owl true") {
		t.Error("nobody says how to check the way in:", errs)
	}
	if asked() != "" {
		t.Error("the server was asked:", asked())
	}
}

// Yesterday's file says ok. Whatever is wrong with the call, it must not say so afterwards.
func TestAnUnreadableCallLeavesNoOldResult(t *testing.T) {
	secret := "ghp_" + strings.Repeat("aB3dE6gH9j", 3) + "aB3dE6"
	for _, x := range []struct {
		config string
		code   int
		args   []string
	}{
		{"{}", 2, []string{"run", "--result", "r.json", "--nope", "--", "true"}},
		{"{}", 2, []string{"run", "--nope=1", "--result=r.json", "--", "true"}},
		{"{}", 2, []string{"run", "--cpu", "two", "-result", "r.json", "--", "true"}},
		{"{}", 2, []string{"run", "--quiet", "--result", "r.json", "--mem", "x", "--", "true"}},
		{"{}", 77, []string{"exec", "-e", "GITHUB_TOKEN=" + secret, "bear-abcdef", "--result", "r.json", "--", "true"}},
		{"{}", 2, []string{"exec", "--result", "r.json", "--", "true"}},
		{"{}", 2, []string{"fetch", "bear-abcdef", "--result", "r.json", "--nope"}},
		{"{", 125, []string{"fetch", "bear-abcdef", "--result", "r.json"}},
		{"{", 125, []string{"run", "--result", "r.json", "--", "true"}},
		{"{", 125, []string{"exec", "bear-abcdef", "--result", "r.json", "--", "true"}},
	} {
		home := t.TempDir()
		write(t, filepath.Join(home, "config.json"), x.config, 0o600)
		write(t, filepath.Join(home, "r.json"), `{"result":"ok","exit_code":0}`, 0o600)
		code, _, said := berth(t, home, nil, x.args...)
		b, err := os.ReadFile(filepath.Join(home, "r.json"))
		var m struct {
			Result, Reason string
			ExitCode       int `json:"exit_code"`
		}
		if err == nil {
			err = json.Unmarshal(b, &m)
		}
		if err != nil || code != x.code || m.ExitCode != code || m.Result == "ok" || m.Reason == "" || strings.Contains(string(b), secret[:12]) {
			t.Errorf("berth %v: exit %d, %v %s\n%s", x.args, code, err, b, said)
		}
	}
	// A value that looks like the flag is not the flag, and --help is no run.
	for _, args := range [][]string{{"run", "--as", "--result", "r.json", "--nope"}, {"run", "--result", "r.json", "--help"}, {"run", "--nope", "--", "x", "--result", "r.json"}} {
		home := t.TempDir()
		write(t, filepath.Join(home, "r.json"), "mine", 0o600)
		code, _, said := berth(t, home, nil, args...)
		if b, _ := os.ReadFile(filepath.Join(home, "r.json")); string(b) != "mine" || code != 2 && args[3] != "--help" || code != 0 && args[3] == "--help" || !strings.Contains(said, "Usage of berth run") {
			t.Errorf("berth %v: exit %d, %q\n%s", args, code, b, said)
		}
	}
}

// Whoever presses Ctrl-C twice does not want to wait for a server that says nothing.
func TestTheSecondCtrlCEndsBerth(t *testing.T) {
	home, asked := t.TempDir(), make(chan string, 99)
	hold := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch p := r.URL.Path; {
		case r.Method == "DELETE", strings.HasPrefix(p, "/v1/log/"):
			w.WriteHeader(200)
			_ = http.NewResponseController(w).Flush()
			asked <- r.Method
			<-hold
		case strings.HasSuffix(p, "/exec"):
			_ = json.NewEncoder(w).Encode(api.ExecReply{ID: "bear-abcdef.1"})
		default:
			_ = json.NewEncoder(w).Encode(api.ServerStatus{})
		}
	}))
	defer s.Close()
	defer close(hold)
	write(t, filepath.Join(home, "config.json"), `{"client":"me","servers":[{"name":"bear","addr":"`+strings.TrimPrefix(s.URL, "http://")+`"}]}`, 0o600)
	cmd := exec.Command(os.Args[0], "exec", "bear-abcdef", "--", "make")
	cmd.Env = append(os.Environ(), "BERTH_TEST_MAIN=1", "HOME="+home, "BERTH_CONFIG_DIR="+home)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	over := make(chan struct{})
	go func() { _ = cmd.Wait(); close(over) }()
	defer cmd.Process.Kill()
	for _, want := range []string{"GET", "DELETE"} { // it follows the output; it says goodbye
		select {
		case got := <-asked:
			if got != want {
				t.Fatal(got)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("no ", want)
		}
		_ = cmd.Process.Signal(os.Interrupt)
	}
	select {
	case <-over:
		if c := cmd.ProcessState.ExitCode(); c != 130 {
			t.Errorf("exit %d, %v", c, cmd.ProcessState)
		}
	case <-time.After(3 * time.Second):
		t.Error("it waits on after the second Ctrl-C")
	}
}

func TestSoftOnFlags(t *testing.T) {
	home, _ := newBox(t)
	for _, tc := range []struct {
		cmd   string
		flags []string
		want  int
		text  string
	}{
		{"up", []string{"--only", "bear"}, 0, "bear-abcdef"},
		{"run", []string{"--on", "bear", "--only", "bear", "--", "true"}, 2, "--on and --only"},
		{"up", []string{"--on", "bear", "--on", "missing"}, 2, "missing"},
		{"run", []string{"--only", "bear", "--only", "missing", "--", "true"}, 2, "missing"},
	} {
		code, out, err := berth(t, home, nil, append([]string{tc.cmd, "--no-tree", "--boat", "never"}, tc.flags...)...)
		if code != tc.want || !strings.Contains(out+err, tc.text) {
			t.Errorf("%v: %d, %s %s", tc.flags, code, out, err)
		}
	}
}

// A soft preference is not permission to leave a box on a spare server.
// The compatibility switch must still work with old scripts that did that.
func TestSoftOnSwitch(t *testing.T) {
	home := t.TempDir()
	box := &oneBox{dir: t.TempDir()}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			_ = json.NewEncoder(w).Encode(api.ServerStatus{Machine: api.Machine{Name: "bear", Class: "guest", State: "online"}})
			return
		}
		box.ServeHTTP(w, r)
	}))
	defer s.Close()
	write(t, filepath.Join(home, "config.json"), `{"client":"me","servers":[{"name":"bear","addr":"`+strings.TrimPrefix(s.URL, "http://")+`"}]}`, 0600)
	for _, tc := range []struct {
		strict, flag string
		want         int
	}{
		{"0", "--on", 75},
		{"0", "--only", 0},
		{"1", "--on", 0},
	} {
		t.Setenv("BERTH_STRICT_ON", tc.strict)
		code, out, err := berth(t, home, nil, "up", "--no-tree", "--wait", "0", tc.flag, "bear")
		if code != tc.want || code == 0 && out != "bear-abcdef\n" || code == 75 && !strings.Contains(err, "--only bear") {
			t.Errorf("strict=%s %s: %d %q %q", tc.strict, tc.flag, code, out, err)
		}
	}
}

// The size that setup names in a refusal has to pass the flag, also on very large servers.
func TestMemTakesTheAdvice(t *testing.T) {
	for _, mb := range []int{1024, 2048, 2560, 1 << 20, 1<<20 + 1, 1048577, 1922390, 64 << 20} {
		var got memFlag
		if err := got.Set(agent.MemArg(mb)); err != nil {
			t.Errorf("%d MB: --mem %s: %v", mb, agent.MemArg(mb), err)
		} else if int(got) > mb || mb-int(got) >= 1024 || mb <= 1<<20 && int(got) != mb {
			t.Errorf("%d MB: --mem %s is %d MB", mb, agent.MemArg(mb), got)
		}
	}
}
