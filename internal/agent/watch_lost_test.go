package agent

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

type watchLostRT struct {
	*fakeRT
	cgDir      string
	execFn     func(ctx context.Context, id string, e ExecSpec) (int, error)
	killAllErr error
}

func (r *watchLostRT) Cgroup(id string) string {
	return filepath.Join(r.cgDir, id)
}

func (r *watchLostRT) setProcs(t *testing.T, id, pids string) {
	t.Helper()
	cg := r.Cgroup(id)
	if err := os.MkdirAll(cg, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cg, "cgroup.procs"), []byte(pids), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (r *watchLostRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if r.execFn != nil {
		return r.execFn(ctx, id, e)
	}
	return r.fakeRT.Exec(ctx, id, e)
}

func (r *watchLostRT) KillAll(id string) error {
	_ = r.fakeRT.KillAll(id)
	return r.killAllErr
}

func setupWatchLost(t *testing.T) (*Agent, *watchLostRT, string) {
	t.Helper()
	base := newRT()
	a, _, _ := setup(t, base)
	cgRoot := t.TempDir()
	a.fs.proc = t.TempDir()
	a.fs.cgroup = cgRoot
	rt := &watchLostRT{fakeRT: base, cgDir: cgRoot}
	a.RT = rt

	r := req("keep-box", 1, 1024)
	r.Keep = true
	b, f := a.Reserve("desk", r)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	rt.setProcs(t, b.ID, "1\n999999\n")
	return a, rt, b.ID
}

func TestWatchLostLauncher(t *testing.T) {
	launcherErr := errors.New("crun exec: signal: killed")

	t.Run("lost_launcher_kills_leftovers", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		rt.execFn = func(_ context.Context, _ string, e ExecSpec) (int, error) {
			if e.Begun != nil {
				e.Begun()
			}
			return -1, launcherErr
		}
		eid, f := a.Start(boxID, api.ExecRequest{Command: "sleep 60", TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		waitExecDone(t, a, boxID, eid)

		rt.mu.Lock()
		kills := rt.kills
		rt.mu.Unlock()
		if kills != 1 {
			t.Fatalf("KillAll count = %d, want 1", kills)
		}
		d, err := a.remembered(eid)
		if err != nil || d == nil {
			t.Fatalf("remembered(%s) = %+v, %v", eid, d, err)
		}
		if d.Result != "lost" || d.ExitCode != 125 {
			t.Fatalf("done = %+v, want result=lost exit=125", d)
		}
		a.mu.Lock()
		b := a.boxes[boxID]
		closing := b == nil || b.closing
		a.mu.Unlock()
		if closing {
			t.Fatal("kept box closed unexpectedly after successful KillAll")
		}
	})

	for _, code := range []int{0, 1} {
		t.Run("normal_exit_preserves_background_"+string(rune('0'+code)), func(t *testing.T) {
			a, rt, boxID := setupWatchLost(t)
			rt.execFn = func(_ context.Context, _ string, e ExecSpec) (int, error) {
				if e.Begun != nil {
					e.Begun()
				}
				return code, nil
			}
			eid, f := a.Start(boxID, api.ExecRequest{Command: "bg-worker &", TimeoutS: 60})
			if f != nil {
				t.Fatal(f)
			}
			waitExecDone(t, a, boxID, eid)

			rt.mu.Lock()
			kills := rt.kills
			rt.mu.Unlock()
			if kills != 0 {
				t.Fatalf("KillAll count = %d on normal exit %d, want 0", kills, code)
			}
		})
	}

	t.Run("prep_error_does_not_kill", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		rt.execFn = func(_ context.Context, _ string, e ExecSpec) (int, error) {
			if e.Begun != nil {
				e.Begun()
			}
			return -1, launcherErr
		}
		eid, f := a.Start(boxID, api.ExecRequest{Command: "prep-step", Prep: true, TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		waitExecDone(t, a, boxID, eid)

		rt.mu.Lock()
		kills := rt.kills
		rt.mu.Unlock()
		if kills != 0 {
			t.Fatalf("KillAll count = %d on prep error, want 0", kills)
		}
	})

	t.Run("neighbor_prep_active_does_not_kill", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		prepStarted := make(chan struct{})
		prepRelease := make(chan struct{})
		cmdGate := make(chan struct{})
		rt.execFn = func(_ context.Context, _ string, e ExecSpec) (int, error) {
			if len(e.Args) > 1 && e.Args[1] == "prep-neighbor" {
				if e.Begun != nil {
					e.Begun()
				}
				close(prepStarted)
				<-prepRelease
				return 0, nil
			}
			if e.Begun != nil {
				e.Begun()
			}
			<-cmdGate
			return -1, launcherErr
		}

		eid, f := a.Start(boxID, api.ExecRequest{Command: "main-cmd", TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		prepID, f := a.Start(boxID, api.ExecRequest{Command: "prep-neighbor", Prep: true, TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		<-prepStarted
		close(cmdGate)
		waitExecDone(t, a, boxID, eid)
		close(prepRelease)
		waitExecDone(t, a, boxID, prepID)

		rt.mu.Lock()
		kills := rt.kills
		rt.mu.Unlock()
		if kills != 0 {
			t.Fatalf("KillAll count = %d while prep neighbor active, want 0", kills)
		}
	})

	t.Run("neighbor_filling_active_does_not_kill", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		a.mu.Lock()
		b := a.boxes[boxID]
		a.mu.Unlock()
		b.filling <- struct{}{}
		defer func() { <-b.filling }()

		rt.execFn = func(_ context.Context, _ string, e ExecSpec) (int, error) {
			if e.Begun != nil {
				e.Begun()
			}
			return -1, launcherErr
		}
		eid, f := a.Start(boxID, api.ExecRequest{Command: "main-cmd", TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		waitExecDone(t, a, boxID, eid)

		rt.mu.Lock()
		kills := rt.kills
		rt.mu.Unlock()
		if kills != 0 {
			t.Fatalf("KillAll count = %d while filling active, want 0", kills)
		}
	})

	t.Run("error_before_begun_does_not_kill", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		rt.execFn = func(_ context.Context, _ string, _ ExecSpec) (int, error) {
			return -1, launcherErr
		}
		eid, f := a.Start(boxID, api.ExecRequest{Command: "never-started", TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		waitExecDone(t, a, boxID, eid)

		rt.mu.Lock()
		kills := rt.kills
		rt.mu.Unlock()
		if kills != 0 {
			t.Fatalf("KillAll count = %d when error happened before Begun, want 0", kills)
		}
	})

	t.Run("killall_error_closes_box_as_lost", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		a.mu.Lock()
		box := a.boxes[boxID]
		a.mu.Unlock()
		rt.killAllErr = errors.New("cgroup kill failed")
		rt.execFn = func(_ context.Context, _ string, e ExecSpec) (int, error) {
			if e.Begun != nil {
				e.Begun()
			}
			return -1, launcherErr
		}
		eid, f := a.Start(boxID, api.ExecRequest{Command: "sleep 60", TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		gone(t, a, boxID)
		if l, _ := a.Log(eid, true); l != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = l.stream(ctx, io.Discard, func() error { return nil }, 0, true)
		}

		rt.mu.Lock()
		kills := rt.kills
		rt.mu.Unlock()
		if kills != 1 {
			t.Fatalf("KillAll count = %d, want 1", kills)
		}
		// Verify both the command result and the box's own closing result/reason used "lost".
		d, err := a.remembered(eid)
		if err != nil || d == nil || d.Result != "lost" {
			t.Fatalf("remembered(%s) = %+v, %v (want lost)", eid, d, err)
		}
		a.mu.Lock()
		boxResult, boxReason := box.result, box.reason
		a.mu.Unlock()
		if boxResult != "lost" || !strings.Contains(boxReason, "signal: killed") {
			t.Fatalf("box closing state = (%q, %q), want (lost, contains signal: killed)", boxResult, boxReason)
		}
	})

	t.Run("unheard_exit_does_not_kill", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		rt.setProcs(t, boxID, "1\n") // no running command in cgroup -> unheard == true
		rt.execFn = func(_ context.Context, _ string, e ExecSpec) (int, error) {
			if e.Begun != nil {
				e.Begun()
			}
			return -1, launcherErr
		}
		eid, f := a.Start(boxID, api.ExecRequest{Command: "already-exited", TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		waitExecDone(t, a, boxID, eid)

		rt.mu.Lock()
		kills := rt.kills
		rt.mu.Unlock()
		if kills != 0 {
			t.Fatalf("KillAll count = %d when command exit was unheard, want 0", kills)
		}
		d, err := a.remembered(eid)
		if err != nil || d == nil || d.Result != "failed" {
			t.Fatalf("remembered(%s) = %+v, %v (want failed/nobodyKnows)", eid, d, err)
		}
	})

	t.Run("stop_with_nil_err_and_killall_err_does_not_panic", func(t *testing.T) {
		a, rt, boxID := setupWatchLost(t)
		rt.killAllErr = errors.New("cgroup kill failed")
		rt.execFn = func(_ context.Context, id string, e ExecSpec) (int, error) {
			if e.Begun != nil {
				e.Begun()
			}
			a.mu.Lock()
			a.cutLocked(a.boxes[id].cur, "stopped", "stopped by caller")
			a.mu.Unlock()
			return 137, nil
		}
		eid, f := a.Start(boxID, api.ExecRequest{Command: "stopped-cmd", TimeoutS: 60})
		if f != nil {
			t.Fatal(f)
		}
		gone(t, a, boxID)
		d, err := a.remembered(eid)
		if err != nil || d == nil || d.Result != "stopped" {
			t.Fatalf("remembered(%s) = %+v, %v (want stopped)", eid, d, err)
		}
	})
}

// waitExecDone waits until the command is over and the last frame of its output is written.
func waitExecDone(t *testing.T, a *Agent, boxID, execID string) {
	t.Helper()
	idle(t, a, boxID)
	l, _ := a.Log(execID, true)
	if l == nil {
		t.Fatalf("waitExecDone: log for %s not found", execID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.stream(ctx, io.Discard, func() error { return nil }, 0, true); err != nil {
		t.Fatalf("waitExecDone: stream %s: %v", execID, err)
	}
}
