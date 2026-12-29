package client

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/lubluniky/berth/internal/agent"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// reportedLate runs commands in a real shell, and tells of the end of the first one late.
type reportedLate struct {
	*engine
	ended chan int
}

func (r *reportedLate) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	_, _ = r.engine.Exec(ctx, id, x)
	// On the second invocation the shell sees a marker and exits zero.
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", x.Args[1])
	cmd.Stdout = x.Stdout
	cmd.Stderr = x.Stderr
	_ = cmd.Run()
	code := cmd.ProcessState.ExitCode()
	if len(r.began()) == 1 {
		r.ended <- code
		select {
		case <-time.After(160 * time.Millisecond):
		case <-ctx.Done():
			return -1, ctx.Err()
		}
	}
	return code, nil
}

// The agent stops between the end of a command and the moment it hears of it. Whatever the
// exit code, that was the command, and it runs once.
func TestLateShell(t *testing.T) {
	for _, code := range []int{139, 133, 255, 124, 0} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			impatient(t)
			rt := &reportedLate{&engine{gone: map[string]chan struct{}{}}, make(chan int, 1)}
			data, results := t.TempDir(), t.TempDir()
			open := func() *agent.Agent {
				a, err := agent.New(&agent.Config{Name: "main", Class: "primary", CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, data, t.TempDir(), []int{1, 2})
				if err != nil {
					t.Fatal(err)
				}
				if err = a.KeepResults(results); err != nil {
					t.Fatal(err)
				}
				return a
			}
			var now atomic.Pointer[agent.Agent]
			now.Store(open())
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { now.Load().Handler(true, nil).ServeHTTP(w, r) }))
			defer h.Close()
			cfg := &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			dir := t.TempDir()
			rf := &ResultFile{Path: dir + "/result.json"}
			ctx, err := rf.Open(ctx)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			o := small(5 * time.Second)
			o.As = "x"
			o.Timeout = time.Minute
			o.Boat = "never"
			o.Command = fmt.Sprintf("cd '%s' && { echo run >>count; if test -f marker; then exit 0; fi; touch marker; exit %d; }", dir, code)
			go func() { done <- rf.Close(Run(ctx, cfg, o)) }()
			select {
			case got := <-rt.ended:
				if got != code {
					t.Fatal(got)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			now.Load().Shutdown("update")
			now.Store(open())
			err = <-done
			now.Load().Shutdown("done")
			b, _ := os.ReadFile(rf.Path)
			var got outcome
			if json.Unmarshal(b, &got) != nil {
				t.Fatalf("no result %q", b)
			}
			count, _ := os.ReadFile(dir + "/count")
			t.Logf("shell exited %d before Shutdown, count=%q err=%v final=%s/%d crash=%q", code, count, err, got.Result, got.ExitCode, got.Crash)
			if string(count) != "run\n" || got.ExitCode != code {
				t.Error("wrong shell result or run twice")
			}
		})
	}
}
