package agent

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// chatty is a box whose task writes in the place of the helper and never stops. Like the real
// ones it starts a program, whose end is also the end of what it reads.
type chatty struct {
	Runtime
	does   string
	wrote  atomic.Int64
	asked  []string
	killed []string
}

func (c *chatty) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	c.asked = e.Args
	cmd := exec.CommandContext(ctx, "sh", "-c", c.does)
	cmd.Stdin, cmd.Stdout = e.Stdin, c.count(e.Stdout)
	err := cmd.Run()
	return cmd.ProcessState.ExitCode(), err
}

func (c *chatty) count(w io.Writer) io.Writer {
	return writes(func(p []byte) (int, error) {
		n, err := w.Write(p)
		c.wrote.Add(int64(n))
		return n, err
	})
}

type writes func([]byte) (int, error)

func (f writes) Write(p []byte) (int, error) { return f(p) }

func (c *chatty) KillPack(id, key string) error {
	c.killed = append(c.killed, key)
	return nil
}

// tells is a question that says when the agent begins to read it.
type tells struct {
	io.ReadCloser
	begins func()
}

func (h tells) Read(p []byte) (int, error) {
	h.begins()
	return h.ReadCloser.Read(p)
}

// askWithoutEnd puts a question that never ends, and gives what came back. begins is called when
// the agent has found the box and reads.
func askWithoutEnd(t *testing.T, a *Agent, id, query string, begins func()) (int, string) {
	t.Helper()
	agent := a.Handler(true, nil)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = tells{r.Body, sync.OnceFunc(begins)}
		agent.ServeHTTP(w, r)
	}))
	defer s.Close()
	question, more := io.Pipe()
	defer more.Close()
	go func() { _, _ = io.WriteString(more, strings.Repeat("a", 64)+"\n") }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	context.AfterFunc(ctx, func() { more.CloseWithError(context.Canceled) }) // or the client waits for it too
	r, _ := http.NewRequestWithContext(ctx, "POST", s.URL+"/v1/box/"+id+"/pieces"+query, question)
	r.Host = "t"
	r.Header.Set(api.Header, "1")
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatalf("the agent goes on waiting: %v", err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

func TestTheAnswerAboutPiecesHasAnEnd(t *testing.T) {
	a, _, _, id := filled(t)
	c := &chatty{Runtime: a.RT, does: "exec head -c 64M /dev/zero"}
	a.RT = c
	if code, s := askWithoutEnd(t, a, id, "", func() {}); code == 200 || !strings.Contains(s, errTalks.Error()) {
		t.Errorf("%d %.200s", code, s)
	}
	if n := c.wrote.Load(); n > askMost/sumLine {
		t.Errorf("the agent took %d bytes", n)
	}
	if len(c.asked) != 2 || !slices.Equal(c.killed, c.asked[1:]) {
		t.Errorf("the helper goes on in the box: started %q, ended %q", c.asked, c.killed)
	}
}

// The helper has ended, and only the question goes on: the box that goes takes it along, or the
// next agent would wait for it.
func TestNoQuestionOutlivesItsBox(t *testing.T) {
	a, _, _, id := filled(t)
	c := &chatty{Runtime: a.RT, does: "read question; echo 1"}
	a.RT = c
	go func() {
		for c.wrote.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
		_ = a.Close(id, "stopped", "")
	}()
	if code, s := askWithoutEnd(t, a, id, "", func() {}); code != 404 {
		t.Errorf("%d %.200s", code, s)
	}
}

// The same where the agent looks itself.
func TestNoQuestionToTheAgentOutlivesTheBox(t *testing.T) {
	a, rt, _, id := filled(t)
	key := strings.Repeat("a", 32)
	rt.cache = t.TempDir()
	if err := os.MkdirAll(filepath.Join(rt.cache, key, tree.StorePath), 0o755); err != nil {
		t.Fatal(err)
	}
	closes := func() { go func() { _ = a.Close(id, "stopped", "") }() }
	if code, s := askWithoutEnd(t, a, id, "?store="+key, closes); code != 404 {
		t.Errorf("%d %.200s", code, s)
	}
}

// All tasks and the agent share the number of watches: none left now is not none for ever.
func TestTheGuardOfDevicesTriesAgain(t *testing.T) {
	p, now := filepath.Join(t.TempDir(), "null"), time.Now()
	g := &deviceGuard{}
	g.watch(p) // is not there
	if g.watched(now) == nil {
		t.Fatal("it watches what is not there")
	}
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if g.watched(now.Add(guardRetry/2)) == nil {
		t.Error("tried again at once")
	}
	if err := g.watched(now.Add(2 * guardRetry)); err != nil {
		t.Errorf("not tried again: %v", err)
	}
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(3 * time.Second); g.watched(now) == nil; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the new watch sees nothing")
		}
	}
}
