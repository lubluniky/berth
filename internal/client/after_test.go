package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// afterRT has a work tree that lives until its container is destroyed.
type afterRT struct {
	*engine
	finish chan struct{}
	file   string
}

func (g *afterRT) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	_, _ = g.engine.Exec(ctx, id, x)
	select {
	case <-ctx.Done():
		return -1, ctx.Err()
	case <-g.finish:
	}
	return 0, os.WriteFile(g.file, []byte("built"), 0600)
}

func (g *afterRT) Destroy(id string, stopped func()) error {
	_ = os.Remove(g.file)
	return g.engine.Destroy(id, stopped)
}

// The command has ended, and its files are in the kept box alone, when the former client goes or
// the box does.
func TestAfterHandover(t *testing.T) {
	for _, mode := range []string{"old-interrupt", "gone", "gone-denied", "alive"} {
		t.Run(mode, func(t *testing.T) {
			impatient(t)
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			dir := t.TempDir()
			rt := &afterRT{&engine{gone: map[string]chan struct{}{}}, make(chan struct{}), dir + "/artifact"}
			a, e := agent.New(&agent.Config{Name: "main", Class: "primary", CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, t.TempDir(), t.TempDir(), []int{1, 2})
			if e != nil {
				t.Fatal(e)
			}
			if e = a.KeepResults(t.TempDir()); e != nil {
				t.Fatal(e)
			}
			defer a.Shutdown("end")
			old, ctrl := context.WithCancelCause(ctx)
			renewal, handover := make(chan [2]string, 1), make(chan string, 1)
			waiting := make(chan struct{}, 1)
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				who, path := r.Header.Get(api.ClientHeader), r.URL.Path
				if who == "me" && strings.HasPrefix(path, "/v1/log/") {
					select {
					case waiting <- struct{}{}:
					default:
					}
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
					}
					return
				}
				if who == "other" && strings.HasPrefix(path, "/v1/log/") && strings.HasPrefix(mode, "gone") {
					rec := httptest.NewRecorder()
					a.Handler(true, nil).ServeHTTP(rec, r)
					id := strings.TrimPrefix(path, "/v1/log/")
					if _, err := os.Stat(rt.file); err != nil {
						t.Errorf("before close: %v", err)
					}
					if f := a.Close(id, "stopped", "test removal after command"); f != nil {
						t.Error(f)
					}
					for k, v := range rec.Header() {
						w.Header()[k] = v
					}
					w.WriteHeader(rec.Code)
					_, _ = w.Write(rec.Body.Bytes())
					return
				}
				if who == "other" && r.Method == "GET" && strings.HasPrefix(path, "/v1/box/") && mode == "gone-denied" {
					t.Log("denying GET after removal")
					a.Handler(false, finalIdentifier{}).ServeHTTP(w, r)
					return
				}
				a.Handler(true, nil).ServeHTTP(w, r)
				if who == "me" && strings.HasSuffix(path, "/renew") && r.URL.Query().Get("exec") != "" {
					select {
					case renewal <- [2]string{r.URL.Query().Get("exec"), r.Header.Get(api.HolderHeader)}:
					default:
					}
				}
				if who == "other" && strings.HasPrefix(path, "/v1/fetch/") {
					handover <- strings.TrimPrefix(path, "/v1/fetch/")
				}
				if r.Method == "DELETE" {
					t.Log(who, "DELETE", r.URL.String())
				}
			}))
			defer h.Close()
			defer ctrl(nil)
			cfg := &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
			o := small(5 * time.Second)
			o.As, o.Command, o.Timeout, o.Boat, o.Keep, o.Hold = "x", "build", time.Minute, "never", true, time.Hour
			o.Collect, o.Out = []string{"artifact"}, dir+"/old"
			result := make(chan error, 1)
			go func() { result <- Run(old, cfg, o) }()
			var id, holder string
			select {
			case x := <-renewal:
				id, holder = x[0], x[1]
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-result:
				t.Fatal(err)
			}
			select {
			case <-waiting:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			for len(rt.began()) == 0 && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			other := Dial(cfg.Servers[0], "other")
			defer other.Close()
			fetched := make(chan error, 1)
			rf := &ResultFile{Path: dir + "/new.json"}
			fctx, err := rf.Open(ctx)
			if err != nil {
				t.Fatal(err)
			}
			go func() { fetched <- rf.Close(Fetch(fctx, other, id, dir+"/out", DefaultPull)) }()
			select {
			case got := <-handover:
				if got != id {
					t.Fatal(got)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-fetched:
				t.Fatal(err)
			}
			if _, f := a.RenewExec(id, id, holder, 0); f == nil || f.Code != "taken" {
				t.Fatal("old holder not rejected", f)
			}
			close(rt.finish)
			code, _ := codeOf(<-fetched)
			data, _ := os.ReadFile(rf.Path)
			var got outcome
			if json.Unmarshal(data, &got) != nil {
				t.Fatal("missing outcome")
			}
			_, before := os.Stat(rt.file)
			_, out := os.Stat(dir + "/out/artifact")

			t.Logf("before interrupt: new=%d json=%s/%d box=%d artifact=%t local=%t", code, got.Result, got.ExitCode, len(a.Status().Boxes), before == nil, out == nil)
			if mode == "alive" {
				ctrl(Told{syscall.SIGTERM})
			} else {
				ctrl(Told{os.Interrupt})
			}
			oldErr := <-result
			_, after := os.Stat(rt.file)
			t.Logf("after interrupt: old=%v box=%d artifact=%t", oldErr, len(a.Status().Boxes), after == nil)
			if strings.HasPrefix(mode, "gone") {
				if before == nil || out == nil || len(a.Status().Boxes) != 0 {
					t.Fatal("bad loss setup")
				}
				if code != 125 || got.Result == "ok" {
					t.Error("successful fetch despite loss")
				}
			} else {
				if code != 0 || before != nil {
					t.Error("no work product at fetch")
				}
				if mode == "old-interrupt" && (after != nil || len(a.Status().Boxes) == 0) {
					t.Error("old client removed the transferred box after command exit")
				}
			}
		})
	}
}
