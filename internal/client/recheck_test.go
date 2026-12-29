package client

import (
	"context"
	"encoding/json"
	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The command has returned. Delay only the report of its status, as in agent/stop_test.go.
type recheckRuntime struct {
	*engine
	code          int
	ended, killed chan struct{}
}

func (e *recheckRuntime) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	code, err := e.engine.Exec(ctx, id, x)
	if len(e.began()) == 1 {
		close(e.ended)
		if e.code != 0 {
			select {
			case <-e.killed:
			case <-ctx.Done():
				return -1, ctx.Err()
			}
			return e.code, nil
		}
	}
	return code, err
}
func (e *recheckRuntime) KillNow(id string) error {
	select {
	case <-e.killed:
	default:
		close(e.killed)
	}
	return nil
}

// The first client is cut off while its command ends, somebody else may fetch the result, and
// the agent is restarted. What has ended does not run again, and its exit code is still known.
func TestRecheck(t *testing.T) {
	for _, c := range []struct {
		name                 string
		code                 int
		keep, fetch, noRetry bool
	}{
		{"exit139", 139, false, false, false}, {"exit133", 133, false, false, false}, {"exit255", 255, false, false, false}, {"exit139_no_retry", 139, false, false, true},
		{"keep", 0, true, false, false}, {"delivered", 0, false, true, false}, {"delivered_no_retry", 0, false, true, true},
		{"exit124_control", 124, false, false, false}, {"exit0_control", 0, false, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			impatient(t)
			rt := &recheckRuntime{&engine{gone: map[string]chan struct{}{}}, c.code, make(chan struct{}), make(chan struct{})}
			results, data := t.TempDir(), t.TempDir()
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
			arrived, release := make(chan string, 1), make(chan struct{})
			var first atomic.Bool
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(api.ClientHeader) == "me" && strings.HasPrefix(r.URL.Path, "/v1/log/") && first.CompareAndSwap(false, true) {
					arrived <- strings.TrimPrefix(r.URL.Path, "/v1/log/")
					<-release
				}
				// No response to /exec is ever lost. Delay the first client's renew until after restart as well.
				if r.Header.Get(api.ClientHeader) == "me" && strings.HasSuffix(r.URL.Path, "/renew") && r.URL.Query().Get("exec") != "" {
					<-release
				}
				now.Load().Handler(true, nil).ServeHTTP(w, r)
			}))
			defer h.Close()
			cfg := &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
			result := make(chan error, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			rf := &ResultFile{Path: t.TempDir() + "/result.json"}
			ctx, err := rf.Open(ctx)
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				o := small(5 * time.Second)
				o.As = "x"
				o.Command = "publish"
				o.Timeout = time.Minute
				o.Boat = "never"
				o.Keep = c.keep
				o.Hold = time.Hour
				o.NoRetry = c.noRetry
				result <- rf.Close(Run(ctx, cfg, o))
			}()
			var id string
			select {
			case id = <-arrived:
			case err := <-result:
				close(release)
				t.Fatal(err)
			case <-ctx.Done():
				close(release)
				t.Fatal(ctx.Err())
			}
			select {
			case <-rt.ended:
			case <-ctx.Done():
				close(release)
				t.Fatal(ctx.Err())
			}
			if c.code == 0 {
				// Read the actual final frame independently without taking over or acknowledging.
				inspector := Dial(cfg.Servers[0], "inspector")
				d, err := followOnce(ctx, inspector, &logPos{id: id, exact: true}, os.Stdout, os.Stderr, true)
				inspector.Close()
				if err != nil || d.Result != "ok" {
					close(release)
					t.Fatal(err, d)
				}
				t.Logf("before shutdown %s=%s/%d", id, d.Result, d.ExitCode)
			}
			if c.fetch {
				other := Dial(cfg.Servers[0], "other")
				err := Fetch(ctx, other, id, "", 0)
				other.Close()
				if err != nil {
					close(release)
					t.Fatal(err)
				}
				t.Log("second client fetched successfully")
			}
			now.Load().Shutdown("update")
			now.Store(open())
			close(release)
			err = <-result
			now.Load().Shutdown("done")
			b, _ := os.ReadFile(rf.Path)
			var got outcome
			if json.Unmarshal(b, &got) != nil {
				t.Fatalf("no result %q", b)
			}
			runs := rt.began()
			t.Logf("acknowledged %s, first exit=%d, runs=%v err=%v final=%s/%d crash=%q", id, c.code, runs, err, got.Result, got.ExitCode, got.Crash)
			if len(runs) != 1 || got.ExitCode != c.code || c.code == 0 && strings.Contains(got.Reason, "not kept") != (c.keep || c.fetch) {
				t.Errorf("incorrect outcome %s", b)
			}
		})
	}
}
