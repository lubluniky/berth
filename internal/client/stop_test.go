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

// cloning is an engine whose first git clone lasts until its box goes.
type cloning struct {
	*engine
	began chan struct{}
}

func (e *cloning) Exec(ctx context.Context, id string, x agent.ExecSpec) (int, error) {
	if len(x.Args) == 2 && strings.HasPrefix(x.Args[1], "git clone") {
		x.Args = []string{"box-exec", "long clone"}
		if len(e.engine.began()) == 0 {
			defer time.AfterFunc(50*time.Millisecond, func() { close(e.began) }).Stop()
		}
	}
	return e.engine.Exec(ctx, id, x)
}

// The agent stops while a step before the command runs. The step is not to blame, and the task
// begins again.
func TestAStepIsCutOffByAStop(t *testing.T) {
	impatient(t)
	rt := &cloning{&engine{gone: map[string]chan struct{}{}}, make(chan struct{})}
	open := func() *agent.Agent {
		a, err := agent.New(&agent.Config{Name: "main", Class: "primary", CPU: 2, MemMB: 16384, DiskGB: 100}, rt, quiet{}, t.TempDir(), t.TempDir(), []int{1, 2})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	var now atomic.Pointer[agent.Agent]
	now.Store(open())
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { now.Load().Handler(true, nil).ServeHTTP(w, r) }))
	defer h.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	over := make(chan error, 1)
	go func() {
		o := small(10 * time.Second)
		o.As, o.Command, o.Timeout, o.Boat, o.Clone = "x", "publish", time.Minute, "never", "https://example.com/a.git"
		over <- Run(ctx, &Config{Client: "me", Servers: []Server{{Name: "main", Addr: strings.TrimPrefix(h.URL, "http://")}}}, o)
	}()
	select {
	case <-rt.began:
	case err := <-over:
		t.Fatal(err)
	}
	now.Load().Shutdown("update")
	now.Store(open())
	if err := <-over; err != nil {
		t.Error(err)
	}
	now.Load().Shutdown("the test is over")
	if got := strings.Join(rt.engine.began(), ", "); got != "long clone, long clone, publish" {
		t.Error("they ran as", got)
	}
}
