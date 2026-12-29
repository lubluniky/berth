package agent

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// lateRT tells of the end of a command as late as podman does, and takes its time to say what
// the command has used.
type lateRT struct {
	*packRT
	lag, reckon time.Duration
	ended       atomic.Bool
	alone       string // the cgroup of a box in which nothing runs any more
}

func (r *lateRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	code, err := r.packRT.Exec(ctx, id, e)
	if e.Args[0] != "box-exec" || code != 0 || err != nil {
		return code, err
	}
	r.ended.Store(true)
	select {
	case <-time.After(r.lag):
	case <-ctx.Done():
		return -1, ctx.Err()
	}
	return code, err
}

func (r *lateRT) Usage(id string) Usage {
	if r.ended.CompareAndSwap(true, false) {
		time.Sleep(r.reckon)
	}
	return r.packRT.Usage(id)
}

func (r *lateRT) Cgroup(string) string {
	if r.ended.Load() {
		return r.alone
	}
	return ""
}

// again starts another agent on what the last one has left.
func (h *home) again() {
	h.beat.Lock()
	defer h.beat.Unlock()
	h.open(4)
	h.RT = h.packRT
	h.keep()
}

// A command can be anywhere between the queue and its client when the agent stops, or when its
// box is closed for another reason. One that has not begun is told so. One that has ended keeps
// its exit code, its output, and its files if there was time to pack them. Only one that was cut
// off may run again.
func TestAStopFindsACommandAnywhere(t *testing.T) {
	const none, output, files = "nothing", "output", "files"
	type outcome struct {
		result string
		began  bool
		kept   string
	}
	run := func(wait time.Duration, collect ...string) func(h *home, rt *lateRT) string {
		return func(h *home, _ *lateRT) string {
			id := h.task("x 10s", collect...)
			time.Sleep(wait)
			return id
		}
	}
	for _, c := range []struct {
		name           string
		lag, reckon    time.Duration
		begin          func(h *home, rt *lateRT) string
		ending, closed outcome
	}{
		{"it waits for cores", 0, 0, func(h *home, rt *lateRT) string {
			h.task("one 50m")
			h.task("two 50m")
			return run(time.Second)(h, rt)
		}, outcome{"lost", false, none}, outcome{"evicted", false, none}},
		{"it is given cores", 0, 0, func(h *home, rt *lateRT) string {
			rt.take = 3 * time.Second
			return run(time.Second)(h, rt)
		}, outcome{"lost", false, none}, outcome{"evicted", false, none}},
		{"it runs", 0, 0, run(5*time.Second, "dist"), outcome{"lost", true, output}, outcome{"evicted", true, output}},
		{"it has ended and podman has not said so", time.Second, 0, run(10500 * time.Millisecond), outcome{"ok", true, output}, outcome{"ok", true, output}},
		{"it has files, has ended and podman has not said so", time.Second, 0, run(10500*time.Millisecond, "dist"), outcome{"ok", true, files}, outcome{"ok", true, output}},
		{"it is reckoned up", 0, time.Second, run(10500 * time.Millisecond), outcome{"ok", true, output}, outcome{"ok", true, output}},
		{"it has files and is reckoned up", 0, time.Second, run(10500*time.Millisecond, "dist"), outcome{"ok", true, files}, outcome{"ok", true, output}},
		{"it has ended and its client is there", 0, 0, run(15*time.Second, "dist"), outcome{"ok", true, files}, outcome{"ok", true, output}},
		{"its client takes the files", 0, 0, func(h *home, rt *lateRT) string {
			whole := h.pack
			h.pack = func(ctx context.Context, w io.Writer) error {
				if h.packs.Load() == 1 { // the one for the client
					<-ctx.Done()
					return ctx.Err()
				}
				return whole(ctx, w)
			}
			id := run(15*time.Second, "dist")(h, rt)
			go func() {
				defer func() { _ = recover() }() // a broken connection
				h.ask("mac", "GET", "/v1/box/"+id+"/tree?path=dist", nil)
			}()
			time.Sleep(time.Second)
			return id
		}, outcome{"ok", true, files}, outcome{"ok", true, output}},
		{"it is packed", 0, 0, func(h *home, rt *lateRT) string {
			whole := h.pack
			h.pack = func(ctx context.Context, w io.Writer) error {
				select {
				case <-time.After(10 * time.Second):
					return whole(ctx, w)
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			id := run(135*time.Second, "dist")(h, rt)
			if h.packs.Load() != 1 || h.kept.get(id) != nil {
				h.yard.Fatal("it is not being packed")
			}
			return id
		}, outcome{"ok", true, files}, outcome{"ok", true, output}},
		{"it is put away", 0, 0, run(4*time.Minute, "dist"), outcome{"ok", true, files}, outcome{"ok", true, files}},
	} {
		for _, how := range []string{"the agent stops", "the box is closed"} {
			t.Run(c.name+", "+how, func(t *testing.T) {
				atHome(t, func(h *home) {
					rt := &lateRT{packRT: h.packRT, lag: c.lag, reckon: c.reckon, alone: h.yard.TempDir()}
					if err := os.WriteFile(filepath.Join(rt.alone, "cgroup.procs"), []byte("1\n"), 0o600); err != nil {
						h.yard.Fatal(err)
					}
					h.beat.Lock()
					h.RT = rt
					h.beat.Unlock()
					id := c.begin(h, rt)
					want, at := c.ending, time.Now()
					if how == "the box is closed" {
						want = c.closed
						h.Close(id, "evicted", "no memory")
					}
					h.Shutdown("update")
					if took := time.Since(at); took > 20*time.Second {
						h.yard.Errorf("it took %v", took)
					}
					_, d := h.log(id)
					h.again()
					got, k := outcome{kept: none}, h.kept.get(id)
					if k != nil {
						got.kept, d = output, &k.Done
						if k.Files {
							got.kept = files
						}
						if out, _ := h.log(id); !strings.Contains(out, "out of "+id) {
							h.yard.Errorf("the output is %q", out)
						}
					}
					if d != nil {
						got.result, got.began = d.Result, d.Began()
					}
					if ran := !h.rt.start("x").IsZero(); got != want || ran != want.began {
						h.yard.Errorf("%+v instead of %+v, ran: %v", got, want, ran)
					}
				})
			})
		}
	}
}

// Whoever wants to stop a command that has ended comes too late, whatever the reason: how it
// ended does not change while the agent still reckons it up.
func TestNoStopAfterTheEnd(t *testing.T) {
	for name, stop := range map[string]func(h *home, id string){
		"by a person": func(h *home, id string) { h.Cancel(h.yard.Context(), id, id, "", "mac") },
		"client gone": func(h *home, id string) {
			h.Agent.mu.Lock()
			h.boxes[id].cur.req.Survive = false
			h.abandonBoxLocked(h.boxes[id])
			h.Agent.mu.Unlock()
		},
	} {
		t.Run(name, func(t *testing.T) {
			atHome(t, func(h *home) {
				h.beat.Lock()
				h.RT = &lateRT{packRT: h.packRT, reckon: 3 * time.Second}
				h.beat.Unlock()
				r := late("x", 2)
				r.Keep, r.HoldS = true, 3600
				id := h.box(r)
				h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"command": "x 10s", "queue": true, "wait_s": 60, "survive": true})
				time.Sleep(10500 * time.Millisecond)
				stop(h, id)
				time.Sleep(5 * time.Second)
				if r := h.result(id); r != "ok" {
					h.yard.Error(r)
				}
			})
		})
	}
}

// While the agent stops nothing begins. A new command is answered like one that waits, so that
// its client keeps its place, and one that was taken before keeps its name.
func TestNothingBeginsWhileTheAgentStops(t *testing.T) {
	atHome(t, func(h *home) {
		h.pack = func(ctx context.Context, w io.Writer) error {
			select {
			case <-time.After(10 * time.Second):
			case <-ctx.Done():
			}
			return ctx.Err()
		}
		h.task("one 1s", "dist")
		empty := h.box(late("two", 1))
		runs := h.task("three 50m")
		time.Sleep(2 * time.Second)
		h.task("busy 50m")
		time.Sleep(time.Second)
		waits := h.task("four 1s")
		time.Sleep(3 * time.Second)
		over := make(chan struct{})
		go func() { h.Shutdown("update"); close(over) }()
		time.Sleep(time.Second)
		if r := h.result(waits); r != "lost" {
			h.yard.Errorf("one that waits hears of the stop only at its end: %s", r)
		}
		send := func(box, command string, prep bool) (int, map[string]any) {
			c, m, _ := h.ask("mac", "POST", "/v1/box/"+box+"/exec", map[string]any{"request_id": command, "command": command, "queue": true, "wait_s": 60, "survive": true, "prep": prep})
			return c, m
		}
		if c, m := send(empty, "step 1s", true); c != 404 {
			h.yard.Error("a step of ours:", c, m)
		}
		if c, m := send(empty, "two 1s", false); c != 200 || m["id"] != empty {
			h.yard.Error(c, m)
		}
		if _, d := h.log(empty); d == nil || d.Result != "lost" || d.Began() || d.Waited.CoresWaitMS != 0 {
			h.yard.Errorf("%+v", d)
		}
		if c, m := send(runs, "three 50m", false); c != 200 || m["id"] != runs {
			h.yard.Error("asked once more:", c, m)
		}
		<-over
		for _, n := range []string{"step", "two", "four"} {
			if !h.rt.start(n).IsZero() {
				h.yard.Error(n, "ran")
			}
		}
	})
}

// A box that is called off while it is made says nothing against its server.
func TestABoxGoesWhileItIsMade(t *testing.T) {
	atHome(t, func(h *home) {
		h.rt.slow = 3 * time.Second
		b, f := h.Reserve("mac", late("x", 2))
		if f != nil {
			h.yard.Fatal(f)
		}
		code := make(chan int)
		go func() {
			c, _, _ := h.ask("mac", "GET", "/v1/box/"+b.ID+"?wait=20", nil)
			code <- c
		}()
		time.Sleep(time.Second)
		go h.Shutdown("update")
		if c := <-code; c != 404 {
			h.yard.Error(c)
		}
	})
}

// A tree on its way into a box that goes is no broken tree.
func TestABoxGoesWhileItIsFilled(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.box(late("x", 2))
		h.beat.Lock()
		h.RT = &fillRT{h.packRT, make(chan struct{})}
		h.beat.Unlock()
		code := make(chan int)
		go func() {
			c, _, _ := h.ask("mac", "PUT", "/v1/box/"+id+"/tree", nil)
			code <- c
		}()
		time.Sleep(time.Second)
		go h.Close(id, "lost", "update")
		if c := <-code; c != 404 {
			h.yard.Error(c)
		}
	})
}

// The same for files on their way out: their client hears that the box is gone, and finds what
// is kept of it.
func TestABoxGoesBeforeItsFilesArePacked(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("one 1s", "dist")
		time.Sleep(3 * time.Second)
		h.beat.Lock()
		h.RT = &fillRT{h.packRT, make(chan struct{})}
		h.beat.Unlock()
		code := make(chan int)
		go func() {
			c, _, _ := h.ask("mac", "GET", "/v1/box/"+id+"/tree?path=dist", nil)
			code <- c
		}()
		time.Sleep(time.Second)
		go h.Close(id, "lost", "update")
		if c := <-code; c != 404 {
			h.yard.Error(c)
		}
	})
}

type fillRT struct {
	*packRT
	gone chan struct{}
}

func (r *fillRT) Exec(context.Context, string, ExecSpec) (int, error) { <-r.gone; return 137, nil }
func (r *fillRT) KillAll(string) error                                { <-r.gone; return errCut }
func (r *fillRT) Destroy(id string, stopped func()) error {
	select {
	case <-r.gone:
	default:
		close(r.gone)
	}
	return r.packRT.Destroy(id, stopped)
}

// ---- whose it is ----

// The holder may change after the first look at a request. Whatever it then does asks again.
func TestTheFormerHolderIsTooLate(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("one 50m", "dist")
		time.Sleep(time.Second)
		if c, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); c != 200 {
			h.yard.Fatal(m)
		}
		h.Agent.mu.Lock()
		before := h.boxes[id].expires
		h.Agent.mu.Unlock()
		time.Sleep(time.Second)
		_, renew := h.RenewExec(id, id, "mac", 0)
		_, use := h.usable(id, "mac")
		_, start := h.Start(id, api.ExecRequest{Command: "x 1s", Queue: true, Holder: "mac"})
		for what, f := range map[string]*api.Fail{"cancel": h.Cancel(h.yard.Context(), id, id, "mac", "mac"), "renew": renew, "use": use, "start": start,
			"exclude": h.exclude(id, "mac", []string{"x"})} {
			if f == nil || f.Code != "taken" {
				h.yard.Errorf("%s: %v", what, f)
			}
		}
		h.Agent.mu.Lock()
		defer h.Agent.mu.Unlock()
		if b := h.boxes[id]; b.cur == nil || b.cur.stop != "" || b.expires != before || len(b.queue) > 0 {
			h.yard.Error("it has changed something")
		}
	})
}

// block makes the name of a holder impossible to write, for root too.
func (h *home) block(id string) {
	if err := os.MkdirAll(h.kept.path(id, "holder", "x"), 0o700); err != nil {
		h.yard.Fatal(err)
	}
}

// A new holder counts from the moment when the disk knows it. This is a result whose box is
// still there, because its client had come back while the files were packed.
func TestNoHolderWithoutTheDisk(t *testing.T) {
	atHome(t, func(h *home) {
		whole := h.pack
		h.pack = func(ctx context.Context, w io.Writer) error { time.Sleep(time.Minute); return whole(ctx, w) }
		id := h.task("one 1s", "dist")
		time.Sleep(130 * time.Second)
		renew := func(who string) int {
			c, _, _ := h.ask(who, "POST", "/v1/box/"+id+"/renew?exec="+id, nil)
			return c
		}
		renew("mac")
		time.Sleep(70 * time.Second)
		if renew("mac") != 200 || h.kept.get(id) == nil {
			h.yard.Fatal("not what this is about")
		}
		h.block(id)
		if c, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); c != 500 {
			h.yard.Error(c, m)
		}
		if c := renew("mac"); c != 200 {
			h.yard.Error("the one before has lost it:", c)
		}
		if err := os.RemoveAll(h.kept.path(id, "holder")); err != nil {
			h.yard.Fatal(err)
		}
		if c, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); c != 200 || m["live"] != true {
			h.yard.Error(c, m)
		}
		if b, _ := os.ReadFile(h.kept.path(id, "holder")); string(b) != "new" || renew("mac") != 409 || renew("new") != 200 {
			h.yard.Errorf("%q", b)
		}
	})
}

// The same for one that takes it over while it is put away: such a result is not found under
// the name of the one before.
func TestNotPutAwayForTheFormerHolder(t *testing.T) {
	atHome(t, func(h *home) {
		r := &keptRun{ID: "t-aaaaaa", Holder: "mac", UntilMS: time.Now().Add(time.Hour).UnixMilli()}
		err := h.kept.save(context.Background(), r, "", nil, func(f func()) {
			if _, err := os.Stat(h.kept.path(r.ID)); err == nil && r.Holder == "mac" {
				r.Holder = "new"
				h.block(r.ID)
			}
			f()
		})
		h.beat.Lock()
		h.keep()
		h.beat.Unlock()
		if who := h.kept.holder(r.ID); err == nil || who != "" {
			h.yard.Errorf("%v, after a restart it belongs to %q", err, who)
		}
	})
}

// ---- the room for it ----

// Output is small, and files that others are packing are no reason to lose it. Without any room
// it is still known how the command ended.
func TestTheEndIsKeptWithoutRoom(t *testing.T) {
	atHome(t, func(h *home) {
		out := filepath.Join(h.yard.TempDir(), "log")
		if err := os.WriteFile(out, make([]byte, 3000), 0o600); err != nil {
			h.yard.Fatal(err)
		}
		k := h.kept
		k.all, k.each = 1<<20, 1<<20
		save := func(id, output string, pack func(context.Context, io.Writer) error) *keptRun {
			ctx, stop := context.WithTimeout(h.yard.Context(), time.Minute)
			defer stop()
			r := &keptRun{ID: id, UntilMS: time.Now().Add(time.Hour).UnixMilli()}
			if err := k.save(ctx, r, output, pack, func(f func()) { f() }); err != nil || k.get(id) == nil {
				h.yard.Fatalf("%s: %v", id, err)
			}
			return r
		}
		k.booked = k.all // by somebody who packs
		if r := save("t-aaaaaa", out, nil); r.Output != 3000 || r.Why != "" {
			h.yard.Errorf("others pack: %+v", r)
		}
		k.booked = 0
		if r := save("t-bbbbbb", out, h.pack); r.Output != 3000 || r.Files || !strings.Contains(r.Why, "no room") {
			h.yard.Errorf("no room for files: %+v", r)
		}
		k.all = 6000
		if r := save("t-cccccc", out, nil); r.Output != 0 || !strings.Contains(r.Why, "no room for its output") {
			h.yard.Errorf("no room at all: %+v", r)
		}
		k.all = 1 << 20
		if r := save("t-dddddd", out+"x", nil); r.Output != 0 || !strings.Contains(r.Why, "could not be kept") {
			h.yard.Errorf("no output: %+v", r)
		}
		if k.booked != 0 {
			h.yard.Error(k.booked)
		}
	})
}
