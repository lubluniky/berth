package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
)

// The first process has actually exited with 0. Its Usage measurement takes a
// while, giving the agent time to receive SIGTERM and close the box.
type freshRT struct {
	*engine
	finished chan struct{}
	allow    chan struct{}
}

func (e *freshRT) Usage(id string) agent.Usage {
	if len(e.began()) == 1 {
		select {
		case <-e.finished:
		default:
			close(e.finished)
		}
		<-e.allow
	}
	return agent.Usage{CPUSeconds: 1}
}
func (e *freshRT) Destroy(id string, stopped func()) error {
	if len(e.began()) == 1 {
		select {
		case <-e.allow:
		default:
			close(e.allow)
		}
	}
	return e.engine.Destroy(id, stopped)
}

func TestFreshAfterZero(t *testing.T) {
	rt := &freshRT{&engine{gone: map[string]chan struct{}{}}, make(chan struct{}), make(chan struct{})}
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
	live := make(chan struct{})
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/log/") {
			<-live
		}
		now.Load().Handler(true, nil).ServeHTTP(w, r)
	}))
	defer h.Close()
	cfg := &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	go func() {
		o := small(time.Second)
		o.As = "x"
		o.Command = "publish"
		o.Timeout = time.Minute
		o.Boat = "never"
		result <- Run(ctx, cfg, o)
	}()
	select {
	case <-rt.finished:
	case <-ctx.Done():
		close(live)
		t.Fatal(ctx.Err())
	}
	now.Load().Shutdown("update")
	now.Store(open())
	close(live)
	err := <-result
	now.Load().Shutdown("test done")
	if runs := rt.began(); len(runs) != 1 || err != nil {
		t.Errorf("after Exec returned 0: runs=%v err=%v", runs, err)
	}
}

// The first /exec reached the agent but its reply never reached the old Mac.
// Another Mac fetches the successful result live before the agent restarts.
func TestFreshAlreadyDelivered(t *testing.T) {
	impatient(t)
	rt := &engine{gone: map[string]chan struct{}{}}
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
		if strings.HasSuffix(r.URL.Path, "/exec") && first.CompareAndSwap(false, true) {
			rec := httptest.NewRecorder()
			now.Load().Handler(true, nil).ServeHTTP(rec, r)
			arrived <- strings.Split(r.URL.Path, "/")[3]
			<-release
			panic(http.ErrAbortHandler)
		}
		now.Load().Handler(true, nil).ServeHTTP(w, r)
	}))
	defer h.Close()
	cfg := &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	go func() {
		o := small(time.Second)
		o.As = "x"
		o.Command = "publish"
		o.Timeout = time.Minute
		o.Boat = "never"
		result <- Run(ctx, cfg, o)
	}()
	var id string
	select {
	case id = <-arrived:
	case <-ctx.Done():
		close(release)
		t.Fatal(ctx.Err())
	}
	c := Dial(cfg.Servers[0], "new")
	defer c.Close()
	err := Fetch(ctx, c, id, "", 0)
	if err != nil {
		close(release)
		t.Fatal(err)
	}
	now.Load().Shutdown("update")
	now.Store(open())
	close(release)
	err = <-result
	now.Load().Shutdown("test done")
	if runs := rt.began(); len(runs) != 1 {
		t.Errorf("fetch=success, old Run=%v runs=%v", err, runs)
	}
}
