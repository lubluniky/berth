package client

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/house"
)

const testKey = "rpa_TESTTESTTESTKEY"

// fakePod is a machine of the fake Runpod. Its guard clock stands at 100000 seconds.
type fakePod struct {
	Name, Status, StopAt string
	Body                 map[string]any
	GPU, CPU             int
	Idle, Keep, Silent   int64 // seconds since the last work, still to be kept, without a word
	NoGuard              bool
	Broken               int    // so many questions about it alone get a 500
	Hidden               int    // so many questions about it get a false 404, and lists leave it out
	Cards                string // what its nvidia-smi prints; "hang" is a failure
}

type fakeRunpod struct {
	t         *testing.T
	mu        sync.Mutex
	pods      map[string]*fakePod
	deleted   []string
	calls     []string
	balance   float64
	sshStarts func() int
	// tune changes a new machine; lose drops the answer to its creation.
	tune func(*fakePod)
	lose bool
	slow time.Duration
	poor bool // the balance is not told
}

// newRunpod makes a Mac with the key of a fake account and a working fake ssh.
func newRunpod(t *testing.T, sshBody string) *fakeRunpod {
	t.Helper()
	sshStarts := fakeSSH(t, sshBody)
	f := &fakeRunpod{t: t, pods: map[string]*fakePod{}, balance: 100, sshStarts: sshStarts}
	s := httptest.NewServer(f)
	t.Cleanup(s.Close)
	oldBase, oldPause, oldTwice, oldBroker, oldTerminal := runpodBase, gpuPause, gpuTwice, localBroker, atTerminal
	runpodBase, gpuPause, gpuTwice = s.URL, 10*time.Millisecond, 100*time.Millisecond
	localBroker = func() (*exec.Cmd, error) { return helper("Broker", s.URL), nil }
	atTerminal = func() bool { return true }
	t.Cleanup(func() {
		runpodBase, gpuPause, gpuTwice, localBroker, atTerminal = oldBase, oldPause, oldTwice, oldBroker, oldTerminal
	})
	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".config", "runpod"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(runpodKeyPath(), []byte(testKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := exec.LookPath("ssh-keygen"); err != nil { // a bare container
		script := "#!/bin/sh\nwhile [ \"$1\" != -f ]; do shift; done\necho key >\"$2\"; echo '" + fakeHost + "' >\"$2.pub\"\n"
		if err := os.WriteFile(filepath.Join(home, "ssh-keygen"), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", home+":"+os.Getenv("PATH"))
	}
	return f
}

// helper runs one of the TestHelper functions as a program of its own.
func helper(name, api string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelper"+name+"$")
	cmd.Env = append(os.Environ(), "BERTH_TEST_BROKER="+api)
	return cmd
}

const (
	sshSeesGPU = `echo "GPU 0: fake"`
	fakeHost   = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
)

func (f *fakeRunpod) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	slow := f.slow
	f.mu.Unlock()
	if slow > 0 {
		select {
		case <-time.After(slow):
		case <-r.Context().Done():
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, r.Method+" "+r.URL.Path)
	say := func(code int, v any) { w.WriteHeader(code); _ = json.NewEncoder(w).Encode(v) }
	if r.Header.Get("Authorization") != "Bearer "+testKey {
		say(401, map[string]any{"title": "Unauthorized", "detail": "bad key " + r.Header.Get("Authorization")})
		return
	}
	hidden := func(id string) bool { p := f.pods[id]; return p == nil || p.Hidden > 0 }
	show := func(id string) map[string]any {
		p := f.pods[id]
		return map[string]any{"id": id, "name": p.Name, "status": p.Status, "cost": 0.25, "stopAt": p.StopAt,
			"ssh":     map[string]any{"direct": map[string]any{"host": "10.0.0.1", "port": 2200}},
			"runtime": map[string]any{"cpu": map[string]any{"util": p.CPU}, "gpus": []any{map[string]any{"util": p.GPU}}}}
	}
	part := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case r.URL.Path == "/billing/balance" && f.poor:
		say(403, map[string]any{"detail": "bad key rpa_TESTT..."})
	case r.URL.Path == "/billing/balance":
		say(200, map[string]any{"balanceAmount": f.balance})
	case r.URL.Path == "/catalog/gpus":
		card := func(id, name, stock string) map[string]any {
			return map[string]any{"id": id, "name": name, "manufacturer": "NVIDIA", "memory": 16, "secure": true, "community": true, "availability": stock,
				"price": map[string]any{"secure": 0.25, "community": 0.17}, "maxCount": map[string]any{"secure": 8, "community": 4}}
		}
		say(200, map[string]any{"gpus": []any{card("NVIDIA RTX A4000", "RTX A4000", "LOW\x1b]52;c;x\a"), card("NVIDIA GeForce RTX 4090", "RTX 4090", "HIGH"), card("NVIDIA H200", "H200 SXM", "NONE")}})
	case r.URL.Path == "/pods" && r.Method == "POST":
		p := &fakePod{Status: "RUNNING"}
		_ = json.NewDecoder(r.Body).Decode(&p.Body)
		p.Name, p.StopAt = p.Body["name"].(string), p.Body["stopAt"].(string)
		if f.tune != nil {
			f.tune(p)
		}
		id := fmt.Sprintf("pod%d", len(f.pods)+len(f.deleted))
		f.pods[id] = p
		if f.lose {
			say(502, map[string]any{})
			return
		}
		say(201, show(id))
	case r.URL.Path == "/pods":
		if q := r.URL.Query(); q.Has("cursor") && q.Get("cursor") == "" {
			say(422, map[string]any{"detail": "Request validation failed.", "errors": []string{"$: minLength: got 0, want 1"}})
			return
		}
		l, next := []any{}, "" // two on a page; the cursor is the last ID seen
		for _, id := range slices.Sorted(maps.Keys(f.pods)) {
			if hidden(id) || id <= r.URL.Query().Get("cursor") {
				continue
			}
			if len(l) == 2 {
				next = l[1].(map[string]any)["id"].(string)
				break
			}
			p := show(id)
			p["runtime"], p["ssh"] = nil, map[string]any{}
			l = append(l, p)
		}
		say(200, map[string]any{"pods": l, "pagination": map[string]any{"hasNextPage": next != "", "nextCursor": next}})
	case hidden(part[1]):
		if p := f.pods[part[1]]; p != nil {
			p.Hidden--
		}
		say(404, map[string]any{"title": "Not Found", "detail": "pod not found"})
	case r.Method == "GET" && f.pods[part[1]].Broken > 0:
		f.pods[part[1]].Broken--
		say(500, map[string]any{})
	case len(part) == 3 && part[2] == "exec":
		p := f.pods[part[1]]
		if p.NoGuard {
			say(409, map[string]any{"detail": "container not ready"})
			return
		}
		var q struct{ Command []string }
		_ = json.NewDecoder(r.Body).Decode(&q)
		cmd := q.Command[len(q.Command)-1]
		if cmd == gpuMeterAsk {
			if p.Cards == "hang" {
				say(200, map[string]any{"stdout": "", "exitCode": 137})
				return
			}
			say(200, map[string]any{"stdout": p.Cards, "exitCode": 0})
			return
		}
		if m := regexp.MustCompile(`\+ (\d+)\)\) >/run/berth/keep`).FindStringSubmatch(cmd); m != nil {
			_, _ = fmt.Sscan(m[1], &p.Keep)
		}
		out := fmt.Sprintf("now 100000\nberth %d %d 1800 %d 0 0 -\n", 100000-p.Silent, 100000-p.Idle, 100000+p.Keep)
		if strings.Contains(cmd, "ssh_host") {
			out += "\n" + fakeHost + " root@x\n"
		}
		say(200, map[string]any{"stdout": out, "exitCode": 0})
	case r.Method == "PATCH":
		var q struct{ StopAt string }
		_ = json.NewDecoder(r.Body).Decode(&q)
		f.pods[part[1]].StopAt = q.StopAt
		say(200, show(part[1]))
	case r.Method == "DELETE":
		f.deleted = append(f.deleted, f.pods[part[1]].Name)
		delete(f.pods, part[1])
		w.WriteHeader(204)
	default:
		say(200, show(part[1]))
	}
}

func (f *fakeRunpod) count(call string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if strings.HasPrefix(c, call) {
			n++
		}
	}
	return n
}

// rented is how many machines were ever asked for.
func (f *fakeRunpod) rented() (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if c == "POST /pods" {
			n++
		}
	}
	return n
}

// ends is how many machines there are and how many were deleted.
func (f *fakeRunpod) ends() (left, deleted int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.pods), len(f.deleted)
}

func (f *fakeRunpod) execs() (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if strings.HasPrefix(c, "POST /pods/") && strings.HasSuffix(c, "/exec") {
			n++
		}
	}
	return n
}

// cancelWhen cancels ctx as soon as ready returns true, or after limit.
// stop cleans up the watcher goroutine and reports whether ready fired.
func cancelWhen(parent context.Context, limit time.Duration, ready func() bool) (context.Context, func() bool) {
	ctx, cancel := context.WithCancel(parent)
	stopped := make(chan struct{})
	done := make(chan struct{})
	var fired bool
	go func() {
		defer close(done)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		timer := time.NewTimer(limit)
		defer timer.Stop()
		for {
			if ready() {
				fired = true
				cancel()
				return
			}
			select {
			case <-stopped:
				return
			case <-timer.C:
				cancel()
				return
			case <-tick.C:
			}
		}
	}()
	var once sync.Once
	return ctx, func() bool {
		once.Do(func() {
			close(stopped)
			cancel()
			<-done
		})
		return fired
	}
}

var upOptions = GPUOptions{Type: "a4000", Cloud: "auto", As: "docs-x", Count: 1, DiskGB: 20, Idle: 30 * time.Minute, Wait: time.Minute}

// upGPU rents a machine and returns its ID.
func upGPU(t *testing.T, cfg *Config, as string) string {
	t.Helper()
	o, out := upOptions, &bytes.Buffer{}
	o.As = as
	if err := GPUUp(t.Context(), cfg, o, out); err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`^ssh -F '([^']+)' (gpu-[0-9a-f]{6})\n$`).FindStringSubmatch(out.String())
	if m == nil {
		t.Fatalf("stdout holds more than the command: %q", out)
	}
	return m[2]
}

func book(t *testing.T) *gpuBook {
	t.Helper()
	b, err := readBook()
	if err != nil {
		t.Fatal(err)
	}
	return &b
}

func journalText() string {
	b, _ := os.ReadFile(filepath.Join(gpuDir(), "journal.log"))
	return string(b)
}

// edit changes the record of a machine behind the back of berth.
func edit(t *testing.T, id string, f func(*gpuPod)) {
	t.Helper()
	if err := withBook(func(b *gpuBook) error { f(b.pod(id)); return nil }); err != nil {
		t.Fatal(err)
	}
}

func codes(l []api.GPUWarning) (s []string) {
	for _, w := range l {
		s = append(s, w.Code)
	}
	return s
}

func TestGPUUp(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	id := upGPU(t, cfg, "docs-x")
	p := f.pods["pod0"]
	raw, _ := json.Marshal(p.Body)
	if s := string(raw); strings.Contains(s, testKey) || strings.Contains(s, "mounts") || strings.Contains(s, "PRIVATE") || !strings.Contains(s, `"terminateOnExit":true`) {
		t.Error(s)
	}
	if env := p.Body["env"].(map[string]any); len(env) != 2 || !gpuPubkeyRe.MatchString(env["PUBLIC_KEY"].(string)) {
		t.Error(env)
	}
	first, _ := time.Parse(time.RFC3339, p.Body["stopAt"].(string))
	later, _ := time.Parse(time.RFC3339, p.StopAt)
	if d := time.Until(first); d > time.Hour || d < 50*time.Minute {
		t.Error("first cap", d)
	}
	if d := time.Until(later); d < 23*time.Hour || d > 24*time.Hour {
		t.Error("cap", d)
	}
	st, err := os.Stat(gpuFile(id, "key"))
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Error(err, st)
	}
	hosts, _ := os.ReadFile(gpuFile(id, "hosts"))
	if string(hosts) != id+" "+fakeHost+"\n" {
		t.Errorf("%s", hosts)
	}
	s := Snapshot(t.Context(), cfg)
	if len(s.GPUs) != 1 || s.GPUs[0].Agent != "docs-x" || s.GPUs[0].Client != "desk" || s.GPUs[0].CostPerHour != 0.25 || s.GPUs[0].ExpiresMS < time.Now().UnixMilli() {
		t.Errorf("%+v", s.GPUs)
	}
	if err := GPURemove(t.Context(), cfg, id, "docs-x", false); err != nil || len(f.pods) != 0 {
		t.Error(err, f.pods)
	}
	if _, err := os.Stat(gpuFile(id, "key")); err == nil {
		t.Error("the key stays")
	}
	if len(book(t).live()) != 0 || book(t).pod(id) == nil {
		t.Error("the book is wrong")
	}
}

// Whatever goes wrong while a machine starts, it must not stay.
func TestGPUUpFails(t *testing.T) {
	for name, c := range map[string]struct {
		ssh  string
		tune func(*fakePod)
		lose bool
		wait func(*fakeRunpod) bool
		want string
	}{
		"ssh never works":   {ssh: "exit 255", wait: func(f *fakeRunpod) bool { return f.sshStarts() >= 10 }, want: "interrupted"},
		"no card":           {ssh: "true", wait: func(f *fakeRunpod) bool { return f.sshStarts() >= 10 }, want: "interrupted"},
		"guard is missing":  {ssh: sshSeesGPU, tune: func(p *fakePod) { p.NoGuard = true }, wait: func(f *fakeRunpod) bool { return f.execs() >= 10 }, want: "interrupted"},
		"image has no root": {ssh: sshSeesGPU, tune: func(p *fakePod) { p.Status = "EXITED" }, want: "ended while it was starting"},
		"answer got lost":   {ssh: sshSeesGPU, lose: true, want: "502"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRunpod(t, c.ssh)
			f.tune, f.lose = c.tune, c.lose
			ctx := t.Context()
			var stop func() bool
			if c.wait != nil {
				ctx, stop = cancelWhen(ctx, 5*time.Second, func() bool { return c.wait(f) }) // somebody presses Ctrl-C
				defer stop()
			}
			out := &bytes.Buffer{}
			err := GPUUp(ctx, &Config{Client: "desk"}, upOptions, out)
			if stop != nil && !stop() {
				t.Errorf("timed out waiting for trigger; err=%v", err)
			}
			if err == nil || !strings.Contains(err.Error(), c.want) || out.Len() > 0 {
				t.Errorf("%v, %q", err, out)
			}
			if len(f.pods) != 0 || len(f.deleted) != 1 || len(book(t).live()) != 0 {
				t.Errorf("left: %v, deleted: %v", f.pods, f.deleted)
			}
			if l, _ := filepath.Glob(gpuFile("gpu-*", "*")); len(l) > 0 {
				t.Error(l)
			}
		})
	}
}

func TestGPURefusals(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	table := &bytes.Buffer{}
	if err := GPUTypes(t.Context(), cfg, 1, false, false, table); err != nil || strings.ContainsAny(table.String(), "\x1b\a") {
		t.Errorf("%v %q", err, table)
	}
	for what, change := range map[string]func(*GPUOptions){
		"say who you are":  func(o *GPUOptions) { o.As = "" },
		"no card":          func(o *GPUOptions) { o.Type = "voodoo" },
		"can be":           func(o *GPUOptions) { o.Type = "rtx" },
		"say which card":   func(o *GPUOptions) { o.Type = "" },
		"to be had now":    func(o *GPUOptions) { o.Type = "h200" },
		"8 cards":          func(o *GPUOptions) { o.Count = 9 },
		"--disk":           func(o *GPUOptions) { o.DiskGB = 1 },
		"--idle":           func(o *GPUOptions) { o.Idle = time.Hour },
		"--cloud":          func(o *GPUOptions) { o.Cloud = "mine" },
		"bad --image":      func(o *GPUOptions) { o.Image = "x y" },
		"an hour costs $2": func(o *GPUOptions) { o.Count = 8; f.balance = 1.5 },
	} {
		o := upOptions
		change(&o)
		if err := GPUUp(t.Context(), cfg, o, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), what) {
			t.Errorf("%s: %v", what, err)
		}
	}
	if f.count("POST") > 0 {
		t.Error("something was rented")
	}
	if err := os.Chmod(runpodKeyPath(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := GPUList(t.Context(), cfg, false, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "chmod 600") {
		t.Error(err)
	}
	// Whatever Runpod answers, the key is in no message.
	_ = os.Remove(runpodKeyPath())
	_ = os.WriteFile(runpodKeyPath(), []byte("rpa_WRONGWRONG"), 0o600)
	if err := GPUTypes(t.Context(), cfg, 1, false, false, &bytes.Buffer{}); err == nil || strings.Contains(err.Error(), "WRONG") {
		t.Error(err)
	}
}

// berth touches its own machines only, and those only for their owner.
func TestGPUOwner(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	desk := &Config{Client: "desk"}
	f.pods["foreign"] = &fakePod{Name: "berth-gpu-abcdef", Status: "RUNNING"}
	id := upGPU(t, desk, "docs-x")
	for _, c := range []struct {
		id, as, want string
		human        bool
	}{
		{"foreign", "docs-x", "touches no others", true},
		{"gpu-abcdef", "docs-x", "has not made", true},
		{id, "docs-y", "belongs to docs-x@desk", false},
		{id, "", "say who you are", false},
		{id, "x\n2026 gone", "say who you are", false},
	} {
		if err := GPURemove(t.Context(), desk, c.id, c.as, c.human); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("rm %s as %q: %v", c.id, c.as, err)
		}
		if err := GPUKeep(t.Context(), desk, c.id, c.as, c.human, time.Hour); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("keep %s as %q: %v", c.id, c.as, err)
		}
	}
	if house.CallerEnv != "" {
		t.Setenv(house.CallerEnv, "laptop")
		if err := GPURemove(t.Context(), desk, id, "docs-x", false); err == nil || !strings.Contains(err.Error(), "you are docs-x@laptop") {
			t.Error("another Mac may delete it:", err)
		}
		t.Setenv(house.CallerEnv, "")
	}
	atTerminal = func() bool { return false }
	if err := GPURemove(t.Context(), desk, id, "", true); err == nil || !strings.Contains(err.Error(), "at a terminal") {
		t.Error("an agent passes for a person:", err)
	}
	atTerminal = func() bool { return true }
	if len(f.deleted) > 0 {
		t.Fatal(f.deleted)
	}
	for _, p := range f.pods { // the ID stays, but it is no longer the machine we made
		if p.Name == "berth-"+id {
			p.Name = "somebody's work"
		}
	}
	if err := GPURemove(t.Context(), desk, id, "docs-x", false); err == nil || !strings.Contains(err.Error(), "left alone") || len(f.deleted) > 0 {
		t.Error(err, f.deleted)
	}
	for _, p := range f.pods {
		if p.Name == "somebody's work" {
			p.Name = "berth-" + id
		}
	}
	if err := GPURemove(t.Context(), desk, id, "", true); err != nil || !slices.Equal(f.deleted, []string{"berth-" + id}) || f.pods["foreign"] == nil {
		t.Error(err, f.deleted)
	}
	if j := journalText(); !strings.Contains(j, "deleted by a person at desk (--human)") {
		t.Error(j)
	}
}

func TestGPUKeep(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	id := upGPU(t, cfg, "docs-x")
	for _, d := range []time.Duration{-time.Minute, 5 * time.Hour} {
		if err := GPUKeep(t.Context(), cfg, id, "docs-x", false, d); err == nil {
			t.Error(d)
		}
	}
	if err := GPUKeep(t.Context(), cfg, id, "docs-x", false, 2*time.Hour); err != nil || f.pods["pod0"].Keep != 7200 {
		t.Fatal(err)
	}
	if g := book(t).views()[0]; !g.Keep || time.Until(time.UnixMilli(g.ExpiresMS)) < 119*time.Minute {
		t.Errorf("%+v", g)
	}
	if err := GPUKeep(t.Context(), cfg, id, "docs-x", false, 0); err != nil || book(t).views()[0].Keep {
		t.Error(err)
	}
}

// The second layer deletes what should be gone, and nothing else.
func TestGPUSweep(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	r, err := openRunpod()
	if err != nil {
		t.Fatal(err)
	}
	f.pods["foreign"] = &fakePod{Name: "training", Status: "EXITED"}
	ids := map[string]string{}
	set := map[string]func(*fakePod, *gpuPod){
		"works":             func(p *fakePod, _ *gpuPod) { p.Idle = 60 },
		"guard has minutes": func(p *fakePod, _ *gpuPod) { p.Idle = 1700 },
		"guard is late":     func(p *fakePod, b *gpuPod) { p.Idle = 1900; b.Work -= 3e6 },
		"dead, idle":        func(p *fakePod, b *gpuPod) { p.NoGuard = true; b.Guard -= 3e6; b.Work -= 3e6 },
		"dead, short idle":  func(p *fakePod, b *gpuPod) { p.NoGuard = true; b.Guard -= 6e5; b.Work -= 6e5 },
		"hangs, idle":       func(p *fakePod, b *gpuPod) { p.Silent = 3000; b.Guard -= 3e6; b.Work -= 3e6 },
		"dead, card works":  func(p *fakePod, b *gpuPod) { p.NoGuard = true; p.GPU = 90; b.Guard -= 3e6; b.Work -= 3e6 },
		"dead, but kept": func(p *fakePod, b *gpuPod) {
			p.NoGuard = true
			b.Guard -= 3e6
			b.Work -= 3e6
			b.Keep = time.Now().UnixMilli() + 1e6
		},
		"stopped":            func(p *fakePod, _ *gpuPod) { p.Status = "EXITED" },
		"never became ready": func(p *fakePod, b *gpuPod) { b.Deadline = 1 },
	}
	for what, change := range set {
		id := upGPU(t, cfg, "docs-x")
		ids[what] = id
		if err := withBook(func(b *gpuBook) error {
			for _, p := range f.pods {
				if p.Name == "berth-"+id {
					b.pod(id).Created -= 1e7
					change(p, b.pod(id))
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if _, err := r.sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for what, id := range ids {
		goes := slices.Contains([]string{"guard is late", "dead, idle", "hangs, idle", "stopped", "never became ready"}, what)
		if slices.Contains(f.deleted, "berth-"+id) != goes {
			t.Errorf("%s: deleted is %v", what, !goes)
		}
	}
	if f.pods["foreign"] == nil {
		t.Error("a foreign machine is gone")
	}
	if j := journalText(); !strings.Contains(j, "its guard is dead") || !strings.Contains(j, "guard is silent") {
		t.Error(j)
	}
}

// A silent guard and no answer about the load: nobody knows whether it works.
func TestGPUNoSentenceWithoutNews(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	r, err := openRunpod()
	if err != nil {
		t.Fatal(err)
	}
	id := upGPU(t, &Config{Client: "desk"}, "docs-x")
	for _, p := range f.pods {
		p.NoGuard, p.Broken, p.GPU = true, 1, 95 // the answer before the deletion comes
	}
	edit(t, id, func(b *gpuPod) { b.Created -= 1e7; b.Guard -= 3e6; b.Work -= 3e6; b.Seen -= 3e6 })
	if _, err := r.sweep(t.Context()); err == nil {
		t.Error("the fault is not told")
	}
	if _, err := r.sweep(t.Context()); err != nil {
		t.Error(err)
	}
	if len(f.deleted) != 0 {
		t.Error("a working machine was deleted")
	}
}

func TestGPUMoney(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	f.balance = 20
	id := upGPU(t, cfg, "docs-x")
	_ = withBook(func(b *gpuBook) error {
		b.pod(id).Cost, b.pod(id).Created = 10, time.Now().Add(-30*time.Hour).UnixMilli()
		b.Pods = append(b.Pods, &gpuPod{ID: "gpu-aaaaaa", Cost: 20, Created: time.Now().Add(-3 * time.Hour).UnixMilli(), Ended: time.Now().Add(-time.Hour).UnixMilli()})
		return nil
	})
	b := book(t)
	if d := b.day(); d < 279.9 || d > 280.3 { // 24 hours of the first, 2 of the second
		t.Error(d)
	}
	r, _ := openRunpod()
	for range 3 {
		_, _ = r.sweep(t.Context())
	}
	j := journalText()
	for _, w := range []string{"$20.00 left", "spent on GPU machines in 24 hours"} {
		if n := strings.Count(j, w); n != 1 {
			t.Errorf("%q is in the journal %d times", w, n)
		}
	}
}

func TestGuardWord(t *testing.T) {
	w, ok := parseGuard("now 100\nberth 95 40 1800 160 1840 0 -\n")
	if !ok || w.age != 5*time.Second || w.idle != time.Minute || w.keep != time.Minute {
		t.Error(w, ok)
	}
	for _, s := range []string{"", "now 100", "now 100\nberth 95 40", "now 100\nberth 195 40 1800 0 1 0 -", "now 100\nberth 95 140 1800 0 1 0 -",
		"now 100\nberth -5 40 1800 0 1 0 -", "now 100\nberth 95 40 1800 999999 1 0 -", "now x\nberth 95 40 1800 0 1 0 -"} {
		if _, ok := parseGuard(s); ok {
			t.Errorf("%q passes", s)
		}
	}
}

// berth status asks Runpod at most every 30 seconds and does not wait for it.
func TestGPUStatus(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	b, _ := json.Marshal(Snapshot(t.Context(), &Config{Client: "x"}))
	if !strings.Contains(string(b), `"gpus":[]`) {
		t.Errorf("%s", b)
	}
	upGPU(t, cfg, "docs-x")
	_ = withBook(func(b *gpuBook) error { b.Look = 0; return nil })
	n := f.count("GET /pods")
	for range 5 {
		if l, _ := gpuGlance(t.Context(), cfg, time.Second); len(l) != 1 {
			t.Fatal("the machine is missing")
		}
	}
	if d := f.count("GET /pods") - n; d != 1 {
		t.Errorf("%d questions for five pictures", d)
	}
	_ = withBook(func(b *gpuBook) error { b.Look = 0; return nil })
	f.slow = 3 * time.Second
	began := time.Now()
	if l, _ := gpuGlance(t.Context(), cfg, 200*time.Millisecond); len(l) != 1 || time.Since(began) > time.Second {
		t.Error("a slow Runpod holds up the status", time.Since(began))
	}
}

// TestHelperBroker is the berth on the other Mac: the fake fw starts it.
func TestHelperBroker(t *testing.T) {
	if os.Getenv("BERTH_TEST_BROKER") == "" {
		t.Skip("only a helper")
	}
	runpodBase, gpuPause, gpuTwice = os.Getenv("BERTH_TEST_BROKER"), 10*time.Millisecond, 100*time.Millisecond
	signal.Ignore(syscall.SIGPIPE)
	if err := GPUBroker(context.Background(), BrokerCaller(&Config{Client: "desk"}), os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

// A Mac without the key asks the one that has it.
func TestGPUVia(t *testing.T) {
	defer func(old string) { reachMac = old }(reachMac)
	reachMac = ""
	if err := GPUVia(&Config{Client: "laptop"}, "desk"); err == nil {
		t.Error("a build without a way to another Mac takes one")
	}
	reachMac = "fw"
	f := newRunpod(t, sshSeesGPU)
	desk, laptop := os.Getenv("HOME"), t.TempDir()
	t.Setenv("HOME", laptop)
	t.Setenv("BERTH_CONFIG_DIR", filepath.Join(laptop, "cfg"))
	cfg := &Config{Client: "laptop"}
	if err := GPUList(t.Context(), cfg, false, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "berth gpu via") {
		t.Error(err)
	}
	if err := GPUVia(cfg, "desk"); err != nil {
		t.Fatal(err)
	}
	fw := filepath.Join(laptop, "fw")
	reachMac = fw
	script := fmt.Sprintf("#!/bin/sh\n[ \"$*\" = 'exec desk --stdin -- berth gpu broker' ] || { echo \"bad call: $*\" >&2; exit 2; }\n"+
		"HOME=%s BERTH_CONFIG_DIR=%s BERTH_TEST_BROKER=%s %s=laptop exec %s -test.run=TestHelperBroker\n", quote(desk), quote(desk), runpodBase, cmp.Or(house.CallerEnv, "NOBODY"), quote(os.Args[0]))
	if err := os.WriteFile(fw, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	id := upGPU(t, cfg, "docs-y")
	if _, err := os.Stat(filepath.Join(laptop, "cfg", "gpu", id+".key")); err != nil {
		t.Error(err)
	}
	if l, _ := filepath.Glob(filepath.Join(desk, "gpu", "*.key*")); len(l) > 0 {
		t.Error("the private key travelled", l)
	}
	if st, err := os.Stat(filepath.Join(laptop, "cfg", "gpu")); err != nil || st.Mode().Perm() != 0o700 {
		t.Error(err, st)
	}
	if g, _ := gpuGlance(t.Context(), cfg, 5*time.Second); len(g) != 1 || house.CallerEnv != "" && g[0].Client != "laptop" { // named by the way in, not by the caller
		t.Errorf("%+v", g)
	}
	err := GPURemove(t.Context(), cfg, id, "docs-y", false)
	if left, deleted := f.ends(); err != nil || left != 0 || deleted != 1 {
		t.Error(err, left, deleted)
	}
	f.mu.Lock()
	f.tune = func(p *fakePod) { p.NoGuard = true }
	f.mu.Unlock()
	beforeExecs := f.execs()
	ctx, stop := cancelWhen(t.Context(), 5*time.Second, func() bool { return f.execs() >= beforeExecs+10 })
	defer stop()
	err = GPUUp(ctx, cfg, upOptions, &bytes.Buffer{})
	if left, deleted := f.ends(); !stop() || err == nil || left != 0 || deleted != 2 {
		t.Error("after Ctrl-C:", err, left, deleted)
	}
	// The line breaks: the other Mac hears nothing more and cleans up alone.
	cmd := exec.Command(fw, "exec", "desk", "--stdin", "--", "berth", "gpu", "broker")
	in, _ := cmd.StdinPipe()
	cmd.SysProcAttr = nil
	if err := cmd.Start(); err != nil { // nobody reads its answers either
		t.Fatal(err)
	}
	q, _ := json.Marshal(gpuRequest{Op: "up", ID: "gpu-123456", Agent: "docs-y", Type: "a4000", Cloud: "auto", Count: 1, DiskGB: 20, Image: "x", IdleS: 1800, WaitS: 60, Pubkey: fakeHost})
	_, _ = in.Write(append(q, '\n'))
	for end := time.Now().Add(10 * time.Second); f.rented() < 3 && time.Now().Before(end); { // and not one more look into the second
		time.Sleep(5 * time.Millisecond)
	}
	in.Close()
	_ = cmd.Wait()
	if left, deleted := f.ends(); left != 0 || deleted != 3 {
		t.Errorf("the line breaks: %d machines stay, %d were deleted", left, deleted)
	}
}

// The real guard in the real shell of this machine, with a fake nvidia-smi and short times.
func TestGuard(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc")
	}
	t.Parallel()
	type guardResult struct {
		took  time.Duration
		state string
		dir   string
		err   error
	}
	run := func(ctx context.Context, d string, idle int, smi, during string, prepare func(string) error, more ...string) guardResult {
		if err := os.WriteFile(filepath.Join(d, "nvidia-smi"), []byte("#!/bin/sh\n"+smi+"\n"), 0o700); err != nil {
			return guardResult{dir: d, err: err}
		}
		if prepare != nil {
			if err := prepare(d); err != nil {
				return guardResult{dir: d, err: err}
			}
		}
		g := strings.NewReplacer(
			"/run/berth", d,
			" /run/sshd /etc/ssh", "",
			"ssh_server >", ": >",
			"sleep 15", "sleep 1",
			"[ $n -gt 10 ]", "[ $n -gt 1 ]",
			"\n\t\tsleep 1\n", "\n\t\tsleep 0.2\n",
			"\n\t\t\tsleep 1\n", "\n\t\t\tsleep 0.2\n",
		).Replace(gpuGuard)
		g = strings.NewReplacer(more...).Replace(g)
		// Other tests on this machine would be work too: only what is named in pids counts.
		g = strings.Replace(g, "for p in /proc/[0-9]*; do", `for p in $(cat "$d/pids" 2>/dev/null); do`, 1)
		ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "sh", "-c", g, "berth", fmt.Sprint(idle))
		cmd.Env = append(os.Environ(), "PATH="+d+":"+os.Getenv("PATH"))
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
		cmd.WaitDelay = time.Second
		began := time.Now()
		if err := cmd.Start(); err != nil {
			return guardResult{dir: d, err: err}
		}
		side := exec.CommandContext(ctx, "sh", "-c", during)
		side.Env, side.Dir = cmd.Env, d
		side.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		side.Cancel = func() error { return syscall.Kill(-side.Process.Pid, syscall.SIGKILL) }
		side.WaitDelay = time.Second
		if err := side.Start(); err != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_ = cmd.Wait()
			return guardResult{dir: d, err: err}
		}
		err := cmd.Wait()
		took := time.Since(began)
		_ = syscall.Kill(-side.Process.Pid, syscall.SIGKILL)
		_ = side.Wait()
		if err != nil {
			return guardResult{took: took, dir: d, err: fmt.Errorf("the guard did not end: %w", err)}
		}
		b, _ := os.ReadFile(filepath.Join(d, "state"))
		return guardResult{took: took, state: string(b), dir: d}
	}
	between := func(t *testing.T, d time.Duration, from, to float64) {
		t.Helper()
		if d.Seconds() < from || d.Seconds() > to {
			t.Errorf("ended after %s, want %g to %g s", d, from, to)
		}
	}
	finishedAtEnd := func(t *testing.T, state string) {
		t.Helper()
		f := strings.Fields(state)
		if len(f) < 6 || f[0] != "berth" {
			t.Fatalf("bad final state: %q", state)
		}
		var now, since, idle, keep, end int64
		if _, err := fmt.Sscan(strings.Join(f[1:6], " "), &now, &since, &idle, &keep, &end); err != nil {
			t.Fatalf("bad final state %q: %v", state, err)
		}
		if end < since+idle || end < keep {
			t.Errorf("end %d before since+idle (%d+%d) or keep (%d): %s", end, since, idle, keep, state)
		}
		if now < end {
			t.Errorf("guard ended %d s early (now=%d < end=%d): %s", end-now, now, end, state)
		}
	}
	// What the map asks, once a second instead of every 15. Each question is a process that names
	// itself in pids, as every process of a real machine is looked at.
	ask := `for i in 1 2 3 4 5 6 7 8 9; do
		sh -c 'echo /proc/$$ >>pids; exec sh -c "$ASK"' >>asked &
		sleep 1
	done`
	askUntilCPU := `for i in 1 2 3 4 5 6 7 8 9; do
		sh -c 'echo /proc/$$ >>pids; exec sh -c "$ASK"' >>asked &
		for _ in 1 2 3 4 5; do
			grep -q ' cpu' state 2>/dev/null && break 2
			sleep 0.2
		done
	done`
	// A heavy answer to it: the processor is busy for longer than from one look to the next, so
	// the first look finds one at work. The guard's own question gets its 0.
	smi := `case $* in *memory.total*) echo /proc/$$ >>pids; n() { read -r u _ </proc/uptime; u=${u%.*}${u#*.}; }; n; e=$((u + 130)); while [ $u -lt $e ]; do n; done
		echo "97, 11481, 97887, 64, 412.5, 600.00" ;; *) echo 0 ;; esac`
	whys := []string{"get login 0", `whys="$whys $why"; get login 0`, "$gpu $why\"", "$gpu$whys\""} // the verdict of every look

	type guardCase struct {
		name    string
		idle    int
		smi     string
		during  string
		prepare func(string) error
		more    []string
		check   func(*testing.T, guardResult)
	}
	cases := []guardCase{
		{
			name:   "nobody",
			idle:   4,
			smi:    "echo 0",
			during: "true",
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 2.8, 14)
				finishedAtEnd(t, r.state)
			},
		},
		{
			name:   "not a second early",
			idle:   3,
			smi:    "echo 0",
			during: "true",
			more:   []string{"sleep 1", "sleep 0.1", "sleep 0.2", "sleep 0.1"},
			check: func(t *testing.T, r guardResult) {
				finishedAtEnd(t, r.state)
			},
		},
		{
			name:   "nvidia-smi hangs",
			idle:   4,
			smi:    "exec sleep 1000",
			during: "true",
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 2.8, 16)
				finishedAtEnd(t, r.state)
			},
		},
		{
			name:   "nvidia-smi is broken",
			idle:   4,
			smi:    "echo '[N/A]'; exit 9",
			during: "true",
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 2.8, 14)
				finishedAtEnd(t, r.state)
			},
		},
		{
			name: "card works",
			idle: 2,
			smi:  `if [ -e idle ] || [ -e "${0%/*}/idle" ]; then echo 0; else echo 97; fi`,
			during: `read -r u _ </proc/uptime; target=$((${u%.*} + 3))
while :; do
	{ read -r x1 x2 since x4 x5 x6 x7 why <state; } 2>/dev/null
	[ "$why" = gpu ] && [ "${since:-0}" -ge "$target" ] && break
	sleep 0.2
done
echo >idle`,
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 3.8, 16)
				finishedAtEnd(t, r.state)
				if _, err := os.Stat(filepath.Join(r.dir, "idle")); err != nil {
					t.Error("guard ended before card became idle:", err)
				}
			},
		},
		{
			name: "processor works",
			idle: 3,
			smi:  "echo 0",
			during: `echo /proc/$$ >pids
read -r u _ </proc/uptime; target=$((${u%.*} + 2))
i=0
while :; do
	i=$((i + 1))
	if [ $((i % 1000)) -eq 0 ]; then
		{ read -r x1 x2 since x4 x5 x6 x7 why <state; } 2>/dev/null
		[ "$why" = cpu ] && [ "${since:-0}" -ge "$target" ] && break
	fi
done
echo >done
exec sleep 60`,
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 3.8, 16)
				finishedAtEnd(t, r.state)
				if _, err := os.Stat(filepath.Join(r.dir, "done")); err != nil {
					t.Errorf("guard ended before processor work finished (%s, state=%q): %v", r.took, r.state, err)
				}
			},
		},
		{
			name:   "looked at by the map",
			idle:   4,
			smi:    smi,
			during: "ASK=" + quote(gpuMeterAsk) + "; export ASK; " + ask,
			more:   whys,
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 2.8, 14)
				finishedAtEnd(t, r.state)
				if f := strings.Fields(r.state); len(f) < 9 || strings.Trim(strings.Join(f[7:], ""), "-") != "" {
					t.Error("the map was taken for work:", r.state)
				}
				t.Logf("ended after %s: %s", r.took, r.state)
			},
		},
		{
			name:   "the same under another name is work",
			idle:   3,
			smi:    smi,
			during: `cp nvidia-smi other; ASK="exec ./other memory.total"; export ASK; ` + askUntilCPU,
			more:   whys,
			check: func(t *testing.T, r guardResult) {
				finishedAtEnd(t, r.state)
				// Not every look: one short process after another adds up to the same sum.
				if !strings.Contains(r.state, "cpu") {
					t.Error("this test sees no work at all:", r.state)
				}
				t.Logf("ended after %s: %s", r.took, r.state)
			},
		},
		{
			name:   "kept",
			idle:   2,
			smi:    "echo 0",
			during: "read -r u _ </proc/uptime; echo $((${u%.*} + 5)) >keep",
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 3.8, 14)
				finishedAtEnd(t, r.state)
				if f := strings.Fields(r.state); len(f) < 5 || f[4] == "0" {
					t.Error("keep was not read:", r.state)
				}
			},
		},
		{
			name:   "warns twice", // at half of a short time, and shortly before the end
			idle:   8,
			smi:    "echo 0",
			during: "true",
			more:   []string{"[ $left -le 60 ]", "[ $left -le 2 ]", "sleep 1", "sleep 0.1", "sleep 0.2", "sleep 0.1", `tell "nobody`, `warned="$warned $left"; tell "nobody`, "$gpu $why\"", "$gpu $why$warned\""},
			check: func(t *testing.T, r guardResult) {
				finishedAtEnd(t, r.state)
				var first, last int
				if f := strings.Fields(r.state); len(f) != 10 {
					t.Errorf("want two warnings: %s", r.state)
				} else if _, err := fmt.Sscan(f[8]+" "+f[9], &first, &last); err != nil || first < 3 || first > 4 || last < 1 || last > 2 {
					t.Errorf("warned with %d and %d s left: %s", first, last, r.state)
				}
			},
		},
		{
			name:   "nothing can be written", // the files are folders before the guard starts
			idle:   4,
			smi:    "echo 0",
			during: "true",
			prepare: func(d string) error {
				for _, name := range []string{"since", "state", "guard.log", "gpu"} {
					if err := os.Mkdir(filepath.Join(d, name), 0o700); err != nil {
						return err
					}
				}
				return nil
			},
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 2.8, 14)
			},
		},
		{
			name:   "rubbish in the files",
			idle:   4,
			smi:    "echo 0",
			during: "echo 'x; exit' >keep; echo 99999999999999999999 >login; echo '$(false)' >since",
			check: func(t *testing.T, r guardResult) {
				between(t, r.took, 2.8, 14)
				finishedAtEnd(t, r.state)
			},
		},
	}

	// Create temp dirs before registering cancel/wg cleanup so LIFO teardown stops all
	// goroutines and processes before TempDir removes their directories.
	dirs := make([]string, len(cases))
	for i := range cases {
		dirs[i] = t.TempDir()
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	results := make([]chan guardResult, len(cases))
	for i, c := range cases {
		ch := make(chan guardResult, 1)
		results[i] = ch
		dir := dirs[i]
		wg.Go(func() {
			ch <- run(ctx, dir, c.idle, c.smi, c.during, c.prepare, c.more...)
		})
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := <-results[i]
			if r.err != nil {
				t.Fatal(r.err)
			}
			c.check(t, r)
		})
	}
}

func TestPick(t *testing.T) {
	l := []GPUType{{ID: "NVIDIA GeForce RTX 4090", Name: "RTX 4090"}, {ID: "NVIDIA A100 80GB PCIe", Name: "A100 PCIe"}, {ID: "NVIDIA A100-SXM4-80GB", Name: "A100 SXM"}, {ID: "NVIDIA L4", Name: "L4"}, {ID: "NVIDIA L40", Name: "L40"}}
	for in, want := range map[string]string{"4090": "RTX 4090", "rtx-4090": "RTX 4090", "a100 sxm": "A100 SXM", "l4": "L4", "NVIDIA L40": "L40", "a100": "", "": "", "h100": ""} {
		g, err := pick(l, in)
		if want == "" && err == nil || want != "" && (err != nil || g.Name != want) {
			t.Errorf("%q: %v %v", in, g, err)
		}
	}
	var x *ExitError
	if _, err := pick(l, "a100"); !errors.As(err, &x) || !strings.Contains(err.Error(), "A100 PCIe, A100 SXM") {
		t.Error(err)
	}
}

// One 404 is no proof, neither for the book nor for a deletion.
func TestGPUFalse404(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	gpuTwice = 25 * time.Millisecond
	cfg := &Config{Client: "desk"}
	r, _ := openRunpod()
	id := upGPU(t, cfg, "docs-x")
	sweep := func() {
		t.Helper()
		if _, err := r.sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	waitTwice := func() {
		t.Helper()
		missing := book(t).pod(id).Missing
		if missing == 0 {
			t.Fatal("missing timestamp was not set")
		}
		for time.Now().UnixMilli()-missing < gpuTwice.Milliseconds() {
			time.Sleep(2 * time.Millisecond)
		}
	}
	f.pods["pod0"].Hidden = 1
	sweep()
	if p := book(t).pod(id); p.Ended > 0 || p.Missing == 0 {
		t.Fatalf("after one 404: %+v", p)
	}
	waitTwice()
	sweep()
	if p := book(t).pod(id); p.Ended > 0 || p.Missing > 0 {
		t.Fatalf("it is back: %+v", p)
	}
	f.pods["pod0"].Hidden = 3
	if err := GPURemove(t.Context(), cfg, id, "docs-x", false); err != nil || len(f.pods) > 0 || len(book(t).live()) > 0 {
		t.Error("rm believes a false 404:", err, f.pods)
	}
	id = upGPU(t, cfg, "docs-x")
	clear(f.pods) // it has really deleted itself
	sweep()
	waitTwice()
	sweep()
	if p := book(t).pod(id); p.Ended == 0 || p.Why != "it deleted itself" {
		t.Errorf("%+v", p)
	}
}

// The ID is lost: the machine is found by its name, on whichever page, and deleted in time.
func TestGPULostID(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	r, _ := openRunpod()
	for i := range 5 {
		f.pods[fmt.Sprint("a", i)] = &fakePod{Name: "training", Status: "RUNNING"}
	}
	a, b := upGPU(t, cfg, "docs-x"), upGPU(t, cfg, "docs-x")
	edit(t, a, func(p *gpuPod) { p.Pod = "" })
	edit(t, b, func(p *gpuPod) { p.Pod, p.Deadline = "", 1 })
	if _, err := r.sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	if p := book(t).pod(a); p.Pod == "" || p.Ended > 0 || !slices.Equal(f.deleted, []string{"berth-" + b}) {
		t.Errorf("%+v, deleted %v", p, f.deleted)
	}
	edit(t, a, func(p *gpuPod) { p.Pod = "" })
	if err := GPURemove(t.Context(), cfg, a, "docs-x", false); err != nil || len(f.pods) != 5 {
		t.Error(err, f.pods)
	}
}

// A look that began earlier must not undo what up and keep have written since.
func TestGPUTake(t *testing.T) {
	old := gpuPod{ID: "gpu-aaaaaa", Deadline: 5, Keep: 7, Work: 10, Guard: 10, Status: "PROVISIONING"}
	n := old
	n.Missing = 3
	p := old
	p.Pod, p.Cost, p.StopAt = "pod1", 0.25, 9
	want := p
	if p.take(&old, &n); p != want {
		t.Errorf("%+v", p)
	}
	n = gpuPod{ID: old.ID, Pod: "pod1", Deadline: 5, Keep: 0, Work: 20, Guard: 21, Seen: 30, Cost: 0.3, Status: "RUNNING", StopAt: 8}
	p.Deadline, p.Keep, p.Work = 0, 99, 25
	p.take(&old, &n)
	if p.Deadline != 0 || p.Keep != 99 || p.Work != 25 || p.Guard != 21 || p.Cost != 0.3 || p.StopAt != 9 || p.Status != "RUNNING" {
		t.Errorf("%+v", p)
	}
}

// New warnings reach the program on-warning once each, and berth status too.
func TestGPUWarnings(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	cfg := &Config{Client: "desk"}
	r, _ := openRunpod()
	id := upGPU(t, cfg, "docs-x")
	f.pods["stray"] = &fakePod{Name: "berth-gpu-abcdef", Status: "RUNNING"}
	f.poor = true
	_ = withBook(func(b *gpuBook) error {
		b.BalanceMS -= 3e6
		b.pod(id).Created -= 25 * 3600_000
		return nil
	})
	hook, heard := filepath.Join(gpuDir(), "on-warning"), filepath.Join(gpuDir(), "heard")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\ncat >>'"+heard+"'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	watch := func(ready func() bool) string {
		t.Helper()
		ctx, stop := cancelWhen(t.Context(), 2*time.Second, ready)
		defer stop()
		if err := GPUWatch(ctx); err != nil {
			t.Fatal(err)
		}
		stop()
		b, _ := os.ReadFile(heard)
		return string(b)
	}
	want := []string{"berth-gpu-abcdef (stray) runs", "has not told the balance", id + " of docs-x@desk, 1 × RTX A4000, is 25 h old"}
	watch(func() bool {
		b, _ := os.ReadFile(heard)
		s := string(b)
		for _, w := range want {
			if !strings.Contains(s, w) {
				return false
			}
		}
		return true
	})
	prevSweep := book(t).Sweep
	for time.Now().UnixMilli() <= prevSweep {
		time.Sleep(time.Millisecond)
	}
	var sweptAt time.Time
	s := watch(func() bool {
		if sweptAt.IsZero() {
			if b, err := readBook(); err == nil && b.Sweep > prevSweep {
				sweptAt = time.Now()
			}
			return false
		}
		return time.Since(sweptAt) >= 40*time.Millisecond
	})
	for _, w := range want {
		if strings.Count(s, w) != 1 {
			t.Errorf("%q is not there once: %s", w, s)
		}
	}
	if strings.Contains(s+journalText(), "TESTT") {
		t.Error("a piece of the key:", s, journalText())
	}
	if c := codes(Snapshot(t.Context(), cfg).GPUWarnings); !slices.Equal(c, []string{"stray", "balance_old", "old"}) {
		t.Error(c)
	}
	edit(t, id, func(p *gpuPod) { p.Created -= 24 * 3600_000 })
	if news, _ := r.sweep(t.Context()); !slices.Equal(codes(news), []string{"old"}) {
		t.Error("a day later:", news)
	}
	if len(f.pods) != 2 || len(f.deleted) > 0 {
		t.Error("a warning has deleted something", f.deleted)
	}
	// A hook that hangs is ended, and a broken book is a warning too.
	gpuHook = 200 * time.Millisecond
	defer func() { gpuHook = 30 * time.Second }()
	_ = os.WriteFile(hook, []byte("#!/bin/sh\ncat >>'"+heard+"'\nsleep 30 & sleep 30\n"), 0o700)
	_ = os.WriteFile(filepath.Join(gpuDir(), "book.json"), []byte("rubbish"), 0o600)
	began := time.Now()
	if s := watch(func() bool {
		b, _ := os.ReadFile(heard)
		return strings.Contains(string(b), "neither rents, watches nor deletes")
	}); strings.Count(s, "neither rents, watches nor deletes") != 1 || time.Since(began) > 5*time.Second {
		t.Error(s, time.Since(began))
	}
	if c := codes(Snapshot(t.Context(), cfg).GPUWarnings); !slices.Equal(c, []string{"book"}) {
		t.Error(c)
	}
}

// TestHelperUp is a berth gpu up that somebody kills.
func TestHelperUp(t *testing.T) {
	if os.Getenv("BERTH_TEST_BROKER") == "" {
		t.Skip("only a helper")
	}
	localBroker = func() (*exec.Cmd, error) { return helper("Broker", os.Getenv("BERTH_TEST_BROKER")), nil }
	_ = GPUUp(context.Background(), &Config{Client: "desk"}, upOptions, os.Stdout)
	os.Exit(0)
}

func TestGPUUpKilled(t *testing.T) {
	f := newRunpod(t, sshSeesGPU)
	f.tune = func(p *fakePod) { p.NoGuard = true }
	cmd := helper("Up", runpodBase)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	wait := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(what)
			}
		}
	}
	wait("nothing was rented", func() bool { return f.count("POST /pods") > 0 })
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	wait("the machine stays", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return len(f.pods) == 0 })
	wait("the book does not know", func() bool { return len(book(t).live()) == 0 })
}

// While ssh is tried the second layer waits, and a machine it has given up is not handed out.
func TestGPUReadyLate(t *testing.T) {
	f := newRunpod(t, `cp "$BERTH_CONFIG_DIR/gpu/book.json" "$HOME/then"; `+sshSeesGPU)
	upGPU(t, &Config{Client: "desk"}, "docs-x")
	var b gpuBook
	raw, _ := os.ReadFile(filepath.Join(os.Getenv("HOME"), "then"))
	if err := json.Unmarshal(raw, &b); err != nil || time.Until(time.UnixMilli(b.Pods[0].Deadline)) < 5*time.Minute {
		t.Errorf("%v %+v", err, b.Pods)
	}
	f = newRunpod(t, `sed -i.old 's/"status"/"why": "too late", "status"/' "$BERTH_CONFIG_DIR/gpu/book.json"; `+sshSeesGPU)
	out := &bytes.Buffer{}
	if err := GPUUp(t.Context(), &Config{Client: "desk"}, upOptions, out); err == nil || !strings.Contains(err.Error(), "given up") || out.Len() > 0 || len(f.pods) > 0 {
		t.Error(err, out, f.pods)
	}
}

func TestScarce(t *testing.T) {
	h := http.Header{}
	h.Set("RateLimit-Policy", `"minute";q=180;w=60, "hour";q=7200;w=3600, "day";q=86400;w=86400`)
	for s, want := range map[string]bool{"": false, "rubbish": false, `"minute";r=178;t=41, "hour";r=6680;t=341, "day";r=85634;t=72341`: false,
		`"minute";r=178;t=41, "hour";r=1200;t=341, "day";r=85634;t=72341`: true, `"minute";r=0;t=41`: true} {
		if h.Set("RateLimit", s); scarce(h) != want {
			t.Error(s)
		}
	}
}

func TestWatchPlist(t *testing.T) {
	newRunpod(t, "")
	b := watchPlist("/Users/a & b/berth")
	for _, w := range []string{"<string>/Users/a &amp; b/berth</string><string>gpu</string><string>watch</string>", "<key>KeepAlive</key><true/>", "<key>RunAtLoad</key><true/>", "BERTH_CONFIG_DIR"} {
		if !strings.Contains(string(b), w) {
			t.Error(w, "is missing")
		}
	}
	if strings.Contains(string(b), testKey) || xml.Unmarshal(b, new(struct {
		Dict struct{} `xml:"dict"`
	})) != nil {
		t.Errorf("%s", b)
	}
}
