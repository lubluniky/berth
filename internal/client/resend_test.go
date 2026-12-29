package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/tree"
)

// unpacker is an engine whose helpers do their work, in directories here.
type unpacker struct {
	engine
	dir string
}

func (u *unpacker) work(id string) string { return filepath.Join(u.dir, id) }

func (u *unpacker) Create(ctx context.Context, s agent.BoxSpec) error {
	if err := os.MkdirAll(u.work(s.ID), 0o755); err != nil {
		return err
	}
	return u.engine.Create(ctx, s)
}

func (u *unpacker) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	cache := filepath.Join(u.dir, "cache")
	var err error
	switch x.Args[0] {
	case "box-have":
		err = tree.Have(x.Stdin, x.Stdout, cache)
	case "box-lay":
		err = tree.Lay(x.Stdin, u.work(id), cache)
	case "box-untar":
		err = tree.Unpack(x.Stdin, u.work(id), tree.UnpackOptions{Symlinks: true})
	case "box-clean":
		if err = os.RemoveAll(u.work(id)); err == nil {
			err = os.Mkdir(u.work(id), 0o755)
		}
	default:
		return u.engine.Exec(ctx, id, x)
	}
	if err != nil {
		fmt.Fprint(x.Stderr, err)
		return 1, nil
	}
	return 0, nil
}

// cutter is a real agent behind a link that breaks.
type cutter struct {
	rt    *unpacker
	cfg   *Config
	a     *agent.Agent
	mu    sync.Mutex
	seen  map[string]int
	where string // the requests that are cut off, "METHOD last-part-of-the-path"
	how   string // "before" anything is done, "half" way, or "after" all is done; or it is a "refusal"
	times int
	lose  bool          // the box goes with it
	away  time.Duration // how long nobody answers after that
	back  time.Time
}

func newCutter(t *testing.T) *cutter {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("BERTH_SEND_ALL", "")
	u := &cutter{rt: &unpacker{engine: engine{gone: map[string]chan struct{}{}}, dir: t.TempDir()}, seen: map[string]int{}}
	if err := os.Mkdir(filepath.Join(u.rt.dir, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(&agent.Config{Name: "main", Class: "primary", CPU: 4, MemMB: 16384, DiskGB: 100}, u.rt, quiet{}, t.TempDir(), t.TempDir(), []int{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	u.a = a
	serve := a.Handler(true, nil)
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.Split(r.URL.Path, "/")
		what := r.Method + " " + p[len(p)-1]
		u.mu.Lock()
		u.seen[what]++
		cut := what == u.where && u.times != 0
		if cut {
			u.times--
			u.back = time.Now().Add(u.away)
		}
		gone := !cut && time.Now().Before(u.back)
		u.mu.Unlock()
		if gone {
			panic(http.ErrAbortHandler)
		}
		if !cut {
			serve.ServeHTTP(w, r)
			return
		}
		switch u.how {
		case "half":
			r.Body = io.NopCloser(io.MultiReader(io.LimitReader(r.Body, 1<<19), broken{}))
			serve.ServeHTTP(httptest.NewRecorder(), r)
			_ = os.WriteFile(filepath.Join(u.rt.work(p[3]), "left over"), nil, 0o644)
		case "refusal":
			http.Error(w, `{"code":"internal","error":"the disk is broken"}`, 500)
			return
		case "after":
			serve.ServeHTTP(httptest.NewRecorder(), r)
		}
		if u.lose {
			if f := a.Drop(p[3], r.Header.Get("Berth-Holder"), "lost", "it is gone"); f != nil {
				t.Error(f)
			}
		}
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(h.Close)
	u.cfg = &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
	return u
}

type broken struct{}

func (broken) Read([]byte) (int, error) { return 0, errors.New("the link broke") }

func (u *cutter) count(what string) int { u.mu.Lock(); defer u.mu.Unlock(); return u.seen[what] }

func someRepo(t *testing.T) string {
	repo := t.TempDir()
	if out, err := exec.Command("git", "-C", repo, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	for p, c := range map[string]string{"a.bin": big(1, 1<<20), "b.bin": big(2, 1<<20), "c.txt": "c\n"} {
		if err := os.WriteFile(filepath.Join(repo, p), []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return repo
}

func (u *cutter) options(repo, cmd string) *RunOptions {
	return &RunOptions{Command: cmd, As: "x", CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", Wait: time.Minute, Timeout: time.Minute, Cwd: repo, Boat: "never", NoRetry: true, Quiet: true}
}

// An agent that is replaced leaves the requests without an answer that it had kept waiting, and
// a link can break by itself. The box is still there, so the same task goes on in it.
func TestABrokenLinkKeepsTheBox(t *testing.T) {
	for _, where := range []string{"POST pieces", "PUT pieces", "PUT tree", "POST renew"} {
		for _, how := range []string{"before", "half", "after"} {
			if how == "half" && !strings.HasPrefix(where, "PUT") {
				continue
			}
			t.Run(where+"/"+how, func(t *testing.T) {
				u, repo := newCutter(t), someRepo(t)
				u.where, u.how, u.times = where, how, 2
				o := u.options(repo, "")
				o.Stdin = &Stdin{[]byte("in"), ".berth-stdin-1"}
				o.NoExec, o.Keep = true, true // so that the box can be looked at
				var id string
				o.OnBox = func(s string) { id = s }
				if err := Run(t.Context(), u.cfg, o); err != nil {
					t.Fatal(err)
				}
				if n := u.count("POST box"); n != 1 {
					t.Error("it asked for", n, "boxes")
				}
				got, want := look(t, u.rt.work(id)), look(t, repo)
				if got[".berth-stdin-1"] == "" {
					t.Error("the input is gone")
				}
				delete(got, ".berth-stdin-1")
				for p := range want {
					if strings.HasPrefix(p, ".git") {
						delete(want, p)
					}
				}
				if where == "PUT tree" { // the input came last, and must not have emptied the box
					delete(got, "left over")
				}
				same(t, got, want)
			})
		}
	}
}

// What a push without --clean finds in the box stays there, also when the link breaks.
func TestABrokenPushRemovesNothing(t *testing.T) {
	u, repo := newCutter(t), someRepo(t)
	o := u.options(repo, "")
	o.NoExec, o.Keep = true, true
	var id string
	o.OnBox = func(s string) { id = s }
	if err := Run(t.Context(), u.cfg, o); err != nil {
		t.Fatal(err)
	}
	built := filepath.Join(u.rt.work(id), "built")
	if err := os.WriteFile(built, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "a.bin"), []byte(big(9, 1<<20)), 0o644); err != nil {
		t.Fatal(err)
	}
	u.where, u.how, u.times = "PUT pieces", "half", 1
	c := Dial(u.cfg.Servers[0], "me")
	defer c.Close()
	if err := Push(t.Context(), u.cfg, c, id, &RunOptions{Cwd: repo, Image: "base", Quiet: true}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(built); err != nil {
		t.Error("what was built is gone:", err)
	}
	if b, _ := os.ReadFile(filepath.Join(u.rt.work(id), "a.bin")); string(b) != big(9, 1<<20) {
		t.Error("the new file is not there")
	}
}

// It ends: when the box is gone at once, and otherwise after some tries.
func TestABrokenLinkIsNotTriedForEver(t *testing.T) {
	t.Run("always", func(t *testing.T) {
		u := newCutter(t)
		u.where, u.how, u.times = "PUT pieces", "before", -1
		err := Run(t.Context(), u.cfg, u.options(someRepo(t), "short"))
		if err == nil || !strings.Contains(err.Error(), "no link") || u.count("PUT pieces") != sendTries || u.count("POST box") != 1 {
			t.Error(err, u.count("PUT pieces"), u.count("POST box"))
		}
	})
	t.Run("gone", func(t *testing.T) {
		u := newCutter(t)
		u.where, u.how, u.times, u.lose = "PUT pieces", "before", 1, true
		o := u.options(someRepo(t), "short")
		o.NoRetry = false
		if err := Run(t.Context(), u.cfg, o); err != nil || u.count("PUT pieces") != 2 || u.count("POST box") != 2 || len(u.rt.began()) != 1 {
			t.Error(err, u.count("PUT pieces"), u.count("POST box"), u.rt.began())
		}
	})
}

// The next agent may take a while to answer. No try is wasted on that time.
func TestABrokenLinkMayTakeAWhile(t *testing.T) {
	old := leaseEnds
	leaseEnds = 5 * time.Second
	t.Cleanup(func() { leaseEnds = old })
	u := newCutter(t)
	u.where, u.how, u.times, u.away = "PUT pieces", "before", 1, 1200*time.Millisecond
	if err := Run(t.Context(), u.cfg, u.options(someRepo(t), "short")); err != nil || u.count("PUT pieces") != 2 || u.count("POST box") != 1 {
		t.Error(err, u.count("PUT pieces"), u.count("POST box"))
	}
}

// What the server refuses is not sent again.
func TestABrokenLinkIsNoRefusal(t *testing.T) {
	u := newCutter(t)
	u.where, u.how, u.times = "PUT tree", "refusal", -1
	o := u.options(someRepo(t), "short")
	o.Stdin = &Stdin{[]byte("in"), ".berth-stdin-1"}
	if err := Run(t.Context(), u.cfg, o); err == nil || !strings.Contains(err.Error(), "the disk is broken") || u.count("PUT tree") != 1 {
		t.Error(err, u.count("PUT tree"))
	}
}
