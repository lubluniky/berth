package agent_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/client"
)

// The real client and the real agent with its archive.

type ending struct {
	code int
	says string
}

func ended(err error) ending {
	var x *client.ExitError
	switch {
	case errors.As(err, &x):
		return ending{x.Code, x.Error()}
	case err != nil:
		return ending{-1, err.Error()}
	}
	return ending{}
}

func run(t *testing.T, s *agent.Served, command, out string) <-chan ending {
	o := &client.RunOptions{Command: command, CPU: 1, MemMB: 512, DiskGB: 1, Image: "base", NoTree: true, Boat: "never", Wait: time.Minute, Timeout: 3 * time.Hour,
		Collect: []string{"dist"}, Out: out}
	c := make(chan ending, 1)
	go func() {
		c <- ended(client.Run(t.Context(), &client.Config{Client: "mac", Servers: []client.Server{{Name: "t", Addr: s.Addr}}}, o))
	}()
	return c
}

func within(t *testing.T, c <-chan ending) ending {
	t.Helper()
	select {
	case e := <-c:
		return e
	case <-time.After(20 * time.Second):
		t.Fatal("the client does not come to its end")
		return ending{}
	}
}

// The client slept for longer than its command could wait. It says how to get what there is,
// so it must not take that away.
func TestWhatWePromiseIsThere(t *testing.T) {
	s, out := agent.Serve(t), filepath.Join(t.TempDir(), "out")
	c := run(t, s, "a 100m", out)
	id := s.Began(t, "a")
	s.Skip(3 * time.Minute)
	s.Skip(62 * time.Minute)
	if e := within(t, c); e.code != 125 || !strings.Contains(e.says, "berth fetch "+id) {
		t.Fatalf("%+v", e)
	}
	s.Until(t, "")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn := client.Dial(client.Server{Name: "t", Addr: s.Addr}, "mac")
	defer conn.Close()
	e := ended(client.Fetch(ctx, conn, id, out, 0))
	if b, err := os.ReadFile(filepath.Join(out, "dist/app.js")); string(b) != "built" {
		t.Errorf("%+v, %v", e, err)
	}
}

// The client reads its files so slowly that they are put away meanwhile, which ends the
// packing that it reads from. It gets them from there.
func TestFilesPutAwayWhileTheyAreRead(t *testing.T) {
	s, out := agent.Serve(t), filepath.Join(t.TempDir(), "out")
	s.Stuck.Store(1)
	c := run(t, s, "a 200ms", out)
	id := s.Until(t, "idle")
	for end := time.Now().Add(20 * time.Second); s.Stuck.Load() > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the client does not read its files")
		}
	}
	s.Skip(3 * time.Minute)
	e := within(t, c)
	if b, err := os.ReadFile(filepath.Join(out, "dist/app.js")); e.code != 0 || string(b) != "built" {
		t.Errorf("%s: %+v, %v", id, e, err)
	}
	if l := s.Status().History; len(l) != 1 {
		t.Errorf("it ran %d times", len(l))
	}
}
