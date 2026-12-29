package agent

import (
	"context"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// Served is a real agent with its archive of results behind a real connection, for tests of
// the client. Only its containers are not real, and its clock can be moved.
type Served struct {
	*Agent
	Addr  string
	Stuck atomic.Int32 // so many transfers of files stop in the middle and wait for their end
	clock *clock
	rt    *packRT
}

func Serve(t *testing.T) *Served {
	t.Helper()
	src := t.TempDir()
	if err := os.Mkdir(filepath.Join(src, "dist"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "dist/app.js"), []byte("built"), 0o644); err != nil {
		t.Fatal(err)
	}
	c := &clock{t: time.Now()}
	s := &Served{clock: c}
	rt := &packRT{coreRT: newCoreRT()}
	s.rt = rt
	rt.pack = func(ctx context.Context, w io.Writer) error {
		if s.Stuck.Add(-1) >= 0 {
			<-ctx.Done()
			return ctx.Err()
		}
		return tree.Pack(w, src, []string{"dist"})
	}
	a, err := New(&Config{Name: "t", Class: "primary", CPU: 4, MemMB: 16384, DiskGB: 200, Port: 7733}, rt, &fakeHost{}, t.TempDir(), t.TempDir(), []int{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	a.Now, s.Agent = c.now, a
	if err := a.KeepResults(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(a.Handler(true, nil))
	s.Addr = strings.TrimPrefix(h.URL, "http://")
	stop, over := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(over)
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				a.Tick()
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-over
		a.Shutdown("the test is over")
		h.Close()
	})
	return s
}

// Skip moves the agent's clock: for the agent its clients have been silent for so long.
func (s *Served) Skip(d time.Duration) {
	s.clock.add(d)
	time.Sleep(100 * time.Millisecond) // some heartbeats
}

// Began waits until this command really runs, or has run.
func (s *Served) Began(t *testing.T, command string) (id string) {
	t.Helper()
	for range 500 {
		s.rt.mu.Lock()
		at := s.rt.began[command]
		s.rt.mu.Unlock()
		if !at.IsZero() {
			return s.Status().Boxes[0].ID
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s did not begin", command)
	return
}

// Until waits for a box in this state, or for its end if state is "".
func (s *Served) Until(t *testing.T, state string) (id string) {
	t.Helper()
	for range 500 {
		var found *api.Box
		st := s.Status()
		for i := range st.Boxes {
			found = &st.Boxes[i]
		}
		if found == nil && state == "" || found != nil && found.State == state {
			if found != nil {
				id = found.ID
			}
			return id
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no box became %q", state)
	return
}
