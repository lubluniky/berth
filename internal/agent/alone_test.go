package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// packRT is a container engine whose boxes can pack files.
type packRT struct {
	*coreRT
	pack  func(ctx context.Context, w io.Writer) error
	packs atomic.Int32
	inBox sync.Map // *context.CancelFunc -> the box where it ends something that runs
}

// KillAll ends all that runs in the box, whoever has started it: like the real one.
func (p *packRT) KillAll(id string) error {
	p.inBox.Range(func(end, box any) bool {
		if box == id {
			(*end.(*context.CancelFunc))()
		}
		return true
	})
	return p.coreRT.KillAll(id)
}

func (p *packRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	in, end := context.WithCancel(ctx)
	defer end()
	p.inBox.Store(&end, id)
	defer p.inBox.Delete(&end)
	code, err := p.exec(in, id, e)
	if in.Err() != nil && ctx.Err() == nil {
		return 137, nil
	}
	return code, err
}

func (p *packRT) exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if e.Args[0] != "box-tar" {
		if e.Stdout != nil {
			_, _ = io.WriteString(e.Stdout, "out of "+id+"\n")
		}
		return p.coreRT.Exec(ctx, id, e)
	}
	p.packs.Add(1)
	if err := p.pack(ctx, e.Stdout); err != nil {
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		if errors.Is(err, errCut) {
			return 137, nil
		}
		_, _ = io.WriteString(e.Stderr, "berth: "+err.Error())
		return 125, nil
	}
	return 0, nil
}

// home is a yard whose tasks can be left alone.
type home struct {
	*yard
	*packRT
	dir string
}

func atHome(t *testing.T, f func(h *home)) {
	src := t.TempDir()
	for n, c := range map[string]string{"dist/app.js": "built", "dist/deep/x": strings.Repeat("x", 5000), "secret": "no"} {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(src, n)), 0o755)
		if err := os.WriteFile(filepath.Join(src, n), []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	inYard(t, 4, func(y *yard) {
		h := &home{y, &packRT{coreRT: y.rt, pack: func(_ context.Context, w io.Writer) error { return tree.Pack(w, src, []string{"dist"}) }}, dir}
		h.RT = h.packRT
		h.keep()
		f(h)
	})
}

// keep works on agents from before this feature too, so that these tests can fail there.
func (h *home) keep() {
	if k, ok := any(h.Agent).(interface{ KeepResults(string) error }); ok {
		if err := k.KeepResults(h.dir); err != nil {
			h.yard.Fatal(err)
		}
		h.kept.room = nil // or a full disk of whoever runs the tests fails them
	}
}

// ask sends a request the way a client does, in the name of a holder.
func (h *home) ask(holder, method, path string, in any) (int, map[string]any, []byte) {
	h.yard.Helper()
	b, _ := json.Marshal(in)
	r := httptest.NewRequest(method, "http://t"+path, bytes.NewReader(b))
	r.Host = "t"
	r.Header.Set(api.Header, "1")
	if holder != "" {
		r.Header.Set("Berth-Holder", holder)
	}
	w := httptest.NewRecorder()
	h.Handler(true, nil).ServeHTTP(w, r)
	m := map[string]any{}
	_ = json.Unmarshal(w.Body.Bytes(), &m)
	return w.Code, m, w.Body.Bytes()
}

// task starts a command in a box of its own, for the client called mac.
func (h *home) task(command string, collect ...string) string {
	h.yard.Helper()
	r := late(command, 2)
	id := h.box(r)
	code, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": command, "command": command, "queue": true, "wait_s": 3600, "survive": true, "collect": collect, "timeout_s": 7200})
	if code != 200 || m["id"] != id {
		h.yard.Fatal(code, m)
	}
	return id
}

// log is the whole output of a command and how it ended.
func (h *home) log(id string) (string, *api.Done) {
	_, _, b := h.ask("", "GET", "/v1/log/"+id+"?exact=1", nil)
	var out strings.Builder
	for r := bytes.NewReader(b); ; {
		k, p, err := api.ReadFrame(r)
		if err != nil {
			return out.String(), nil
		}
		if k == api.FrameExit {
			d := &api.Done{}
			_ = json.Unmarshal(p, d)
			return out.String(), d
		}
		out.Write(p)
	}
}

func (h *home) result(id string) string {
	_, d := h.log(id)
	if d == nil {
		return "nothing"
	}
	return d.Result
}

func unpacked(t *testing.T, b []byte) (names []string) {
	t.Helper()
	dir := t.TempDir()
	if err := tree.Unpack(bytes.NewReader(b), dir, tree.UnpackOptions{MaxBytes: 1 << 20, Written: func(n string, _ int64) { names = append(names, n) }}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	return
}

// The whole way: the client is killed, the command ends by itself, and code, output and files
// are there for whoever comes for them, also after a restart of the agent.
func TestACommandOutlivesItsClient(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 30m", "dist")
		time.Sleep(20 * time.Minute)
		if r := h.result(id); r != "nothing" {
			h.yard.Fatalf("the command did not outlive its client: %s", r)
		}
		time.Sleep(15 * time.Minute)
		check := func(when string) {
			h.yard.Helper()
			if h.has(id) {
				h.yard.Errorf("%s: its box still takes room", when)
			}
			code, m, _ := h.ask("other", "POST", "/v1/fetch/"+id, nil)
			if code != 200 || m["files"] != true || m["live"] != false {
				h.yard.Fatalf("%s: %d %v", when, code, m)
			}
			if out, d := h.log(id); d == nil || d.Result != "ok" || d.DurationMS != 1800000 || !strings.Contains(out, "out of "+id) {
				h.yard.Errorf("%s: %q %+v", when, out, d)
			}
			if _, _, b := h.ask("other", "GET", "/v1/kept/"+id+"/files", nil); !slices.Equal(unpacked(h.yard.T, b), []string{"dist/app.js", "dist/deep/x"}) {
				h.yard.Errorf("%s: %v", when, unpacked(h.yard.T, b))
			}
		}
		check("after the end")
		h.beat.Lock()
		h.Shutdown("restart")
		h.open(4)
		h.RT = h.packRT
		h.keep()
		h.beat.Unlock()
		check("after a restart")
	})
}

func TestAHalfWrittenResultIsNoResult(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 1s", "dist")
		time.Sleep(3 * time.Minute)
		for n, f := range map[string]func(dir string) error{
			".new-t-aaaaaa": func(d string) error { return os.WriteFile(filepath.Join(d, "files"), []byte("half"), 0o600) },
			"t-bbbbbb":      func(d string) error { return nil },
			"t-cccccc": func(d string) error {
				return os.WriteFile(filepath.Join(d, "meta.json"), []byte(`{"id":"t-cccccc","files":true,"size":9}`), 0o600)
			},
			"t-eeeeee": func(d string) error {
				return errors.Join(os.WriteFile(filepath.Join(d, "files"), []byte("half"), 0o600),
					os.WriteFile(filepath.Join(d, "meta.json"), []byte(`{"id":"t-eeeeee","files":true,"size":9}`), 0o600))
			},
			"t-dddddd": func(d string) error { return os.WriteFile(filepath.Join(d, "meta.json"), []byte(`{"id":`), 0o600) },
		} {
			d := filepath.Join(h.dir, n)
			if err := errors.Join(os.MkdirAll(d, 0o700), f(d)); err != nil {
				h.yard.Fatal(err)
			}
		}
		h.beat.Lock()
		h.keep()
		h.beat.Unlock()
		ents, _ := os.ReadDir(h.dir)
		if len(ents) != 1 || ents[0].Name() != id {
			h.yard.Errorf("%v", ents)
		}
	})
}

// A client that falls asleep right after the end has not said that it got anything.
func TestAClientFallsAsleepAfterTheEnd(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 100s", "dist")
		for range 5 {
			time.Sleep(20 * time.Second)
			h.ask("mac", "POST", "/v1/box/"+id+"/renew?exec="+id, nil)
		}
		time.Sleep(time.Minute)
		if !h.has(id) || h.packs.Load() != 0 {
			h.yard.Error("its box went before the lease was over")
		}
		time.Sleep(2 * time.Minute)
		if h.has(id) {
			h.yard.Error("its box is still there")
		}
		if code, m, _ := h.ask("mac", "POST", "/v1/fetch/"+id, nil); code != 200 || m["files"] != true {
			h.yard.Errorf("%d %v", code, m)
		}
	})
}

// Whoever got everything leaves nothing behind.
func TestADeliveredResultIsNotKept(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 1s", "dist")
		time.Sleep(10 * time.Second)
		if code, m, _ := h.ask("mac", "DELETE", "/v1/box/"+id+"?done=1", nil); code != 200 {
			h.yard.Fatal(m)
		}
		time.Sleep(5 * time.Minute)
		if ents, _ := os.ReadDir(h.dir); len(ents) != 0 || h.packs.Load() != 0 {
			h.yard.Errorf("%v, packed %d times", ents, h.packs.Load())
		}
		if s := h.Status(); !slices.Contains(s.Features, "survive") {
			h.yard.Error(s.Features)
		}
	})
}

// A client that comes back while its files are being packed takes them itself.
func TestAClientWakesUpWhilePacking(t *testing.T) {
	atHome(t, func(h *home) {
		h.pack = func(ctx context.Context, w io.Writer) error {
			select {
			case <-time.After(time.Minute):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		id := h.task("a 1s", "dist")
		time.Sleep(130 * time.Second)
		if h.packs.Load() != 1 {
			h.yard.Fatal("it is not packing")
		}
		for range 6 {
			if code, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/renew?exec="+id, nil); code != 200 {
				h.yard.Fatal(m)
			}
			time.Sleep(15 * time.Second)
		}
		if !h.has(id) {
			h.yard.Fatal("the box was taken from a client that is back")
		}
		if code, m, _ := h.ask("mac", "DELETE", "/v1/box/"+id+"?done=1", nil); code != 200 {
			h.yard.Fatal(m)
		}
		h.settle()
		if ents, _ := os.ReadDir(h.dir); len(ents) != 0 {
			h.yard.Error("a delivered result is kept", ents)
		}
	})
}

func TestACommandAloneHasAnHour(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 100m", "dist")
		time.Sleep(30 * time.Minute)
		h.ask("mac", "POST", "/v1/box/"+id+"/renew?exec="+id, nil) // it woke up for a moment
		time.Sleep(59 * time.Minute)
		if r := h.result(id); r != "nothing" {
			h.yard.Fatal("too early:", r)
		}
		time.Sleep(5 * time.Minute)
		if _, d := h.log(id); d == nil || d.Result != "client-lost" || d.ExitCode != 125 || h.has(id) {
			h.yard.Errorf("%+v", d)
		}
		if _, m, _ := h.ask("x", "POST", "/v1/fetch/"+id, nil); m["files"] != true {
			h.yard.Error("what it had made so far is gone", m)
		}
	})
}

func TestTheTimeLimitHoldsWithoutAClient(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.box(late("a", 2))
		h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": "r", "command": "a 50m", "queue": true, "survive": true, "timeout_s": 600})
		time.Sleep(11 * time.Minute)
		if _, d := h.log(id); d == nil || d.Result != "timeout" || h.has(id) {
			h.yard.Errorf("%+v", d)
		}
	})
}

// A command that has not started must not start for nobody.
func TestAWaitingCommandDiesWithItsClient(t *testing.T) {
	atHome(t, func(h *home) {
		busy := h.box(late("busy", 4))
		_, over := h.run(busy, "busy 10m", time.Hour)
		id := h.task("a 1s", "dist")
		h.settle()
		code, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/leave?exec="+id, nil)
		if code != 200 || m["state"] != "dropped" {
			h.yard.Error(code, m)
		}
		silent := h.task("b 1s")
		over()
		time.Sleep(time.Minute)
		if h.at("a") != -1 || h.at("b") != -1 || h.has(id) || h.has(silent) {
			h.yard.Error("it started for nobody")
		}
	})
}

// A goodbye spares the two minutes of a lease that nobody renews.
func TestAGoodbyeIsHeardAtOnce(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 60s", "dist")
		time.Sleep(10 * time.Second)
		if _, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/leave?exec="+id, nil); m["state"] != "running" {
			h.yard.Error(m)
		}
		time.Sleep(52 * time.Second)
		if h.has(id) {
			h.yard.Error("the box waits for a client that has left")
		}
		b := h.task("b 1s", "dist")
		time.Sleep(5 * time.Second)
		if _, m, _ := h.ask("mac", "POST", "/v1/box/"+b+"/leave?exec="+b, nil); m["state"] != "ended" {
			h.yard.Error(m)
		}
		h.settle()
		if h.has(b) || h.kept.get(b) == nil || !h.kept.get(b).Files {
			h.yard.Error("its result is not put away")
		}
	})
}

// After a fetch the one before has nothing to say, whether the command runs or has ended.
func TestTheFormerHolderIsRefused(t *testing.T) {
	atHome(t, func(h *home) {
		refused := func(id string) {
			h.yard.Helper()
			for _, q := range [][2]string{{"POST", "/v1/box/" + id + "/renew?exec=" + id}, {"POST", "/v1/box/" + id + "/renew"}, {"DELETE", "/v1/box/" + id + "?done=1"},
				{"DELETE", "/v1/box/" + id}, {"DELETE", "/v1/box/" + id + "/exec/" + id}, {"POST", "/v1/box/" + id + "/leave?exec=" + id}} {
				if code, m, _ := h.ask("mac", q[0], q[1], nil); code != 409 || m["code"] != "taken" {
					h.yard.Errorf("%s %s: %d %v", q[0], q[1], code, m)
				}
			}
		}
		id := h.task("a 10m", "dist")
		time.Sleep(3 * time.Minute)
		if _, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); m["live"] != true || m["id"] != id {
			h.yard.Fatal(m)
		}
		refused(id)
		time.Sleep(time.Minute)
		if h.result(id) != "nothing" {
			h.yard.Fatal("the former holder ended it")
		}
		if code, m, _ := h.ask("new", "POST", "/v1/box/"+id+"/renew?exec="+id, nil); code != 200 {
			h.yard.Error(m)
		}
		time.Sleep(10 * time.Minute)
		// The new one was silent too, and its result was put away in its name.
		if code, m, _ := h.ask("mac", "DELETE", "/v1/box/"+id+"?done=1", nil); code != 409 || m["code"] != "taken" {
			h.yard.Errorf("%d %v", code, m)
		}
		if code, m, _ := h.ask("mac", "GET", "/v1/kept/"+id+"/files", nil); code != 409 {
			h.yard.Errorf("%d %v", code, m)
		}
		if code, m, _ := h.ask("mac", "DELETE", "/v1/kept/"+id, nil); code != 409 {
			h.yard.Errorf("%d %v", code, m)
		}
		if code, m, _ := h.ask("new", "DELETE", "/v1/kept/"+id, nil); code != 200 {
			h.yard.Errorf("%d %v", code, m)
		}
	})
}

// A person on any Mac can still stop what goes on alone, and then there is nothing to keep.
func TestStoppedByAPerson(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 50m", "dist")
		time.Sleep(10 * time.Minute)
		if code, m, _ := h.ask("", "DELETE", "/v1/box/"+id, nil); code != 200 {
			h.yard.Fatal(m)
		}
		h.settle()
		if ents, _ := os.ReadDir(h.dir); h.result(id) != "stopped" || len(ents) != 0 {
			h.yard.Error(h.result(id), ents)
		}
	})
}

// The box goes for a reason of the server: the code and the output of what had ended stay.
func TestOutputOutlivesAnEviction(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 50s", "dist")
		time.Sleep(time.Minute)
		h.Close(id, "evicted", "no memory")
		_, m, _ := h.ask("x", "POST", "/v1/fetch/"+id, nil)
		d, _ := m["done"].(map[string]any)
		if m["files"] != false || m["why"] == nil || d["result"] != "ok" {
			h.yard.Error(m)
		}
	})
}

// An update of the server between the end and the client's thanks costs nothing.
func TestTheAgentStopsRightAfterTheEnd(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 50s", "dist")
		cut := h.task("b 50m", "dist")
		time.Sleep(61 * time.Second) // between two heartbeats: one that waits for the lock stops the clock
		h.beat.Lock()
		h.Shutdown("update")
		h.open(4)
		h.RT = h.packRT
		h.keep()
		h.beat.Unlock()
		if _, m, _ := h.ask("x", "POST", "/v1/fetch/"+id, nil); m["files"] != true || h.result(id) != "ok" {
			h.yard.Error(m)
		}
		if h.result(cut) != "lost" {
			h.yard.Error(h.result(cut))
		}
	})
}

// While the files of one task are put away for the stop, the command of another one ends. It
// is put away beside the first, which may take all the time there is.
func TestWhatEndsWhileTheAgentStops(t *testing.T) {
	for _, long := range []time.Duration{10 * time.Second, time.Hour} {
		atHome(t, func(h *home) {
			whole := h.pack
			h.pack = func(ctx context.Context, w io.Writer) error {
				if h.packs.Load() == 1 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(long):
					}
				}
				return whole(ctx, w)
			}
			h.task("a 50s", "dist")
			id := h.task("b 66s", "dist")
			cut := h.task("c 50m", "dist")
			time.Sleep(61 * time.Second)
			at := time.Now()
			over := make(chan struct{})
			go func() { h.Shutdown("update"); close(over) }()
			time.Sleep(time.Second)
			if b, f := h.Reserve("mac", late("d", 1)); f == nil || f.Code != "draining" {
				h.yard.Errorf("%v: a new box on an agent that stops: %+v %v", long, b, f)
			}
			<-over
			if took := time.Since(at); took > lastPack+5*time.Second {
				h.yard.Errorf("%v: it took %v", long, took)
			}
			h.beat.Lock()
			defer h.beat.Unlock()
			h.open(4)
			h.RT = h.packRT
			h.keep()
			if r := h.kept.get(id); r == nil || !r.Files || r.Done.Result != "ok" {
				h.yard.Errorf("%v: %+v", long, r)
			}
			if h.result(cut) != "lost" {
				h.yard.Error(h.result(cut))
			}
		})
	}
}

// Somebody takes a result over in the moment when the one before asks for it, or thanks for it.
func TestAResultHasOneOwner(t *testing.T) {
	a := &Agent{Cfg: &Config{DiskGB: 1000}, boxes: map[string]*boxState{}, logs: map[string]*execLog{}, book: &book{dir: t.TempDir()}}
	if err := a.KeepResults(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	const id, rounds = "t-aaaaaa", 100
	out := filepath.Join(t.TempDir(), "log")
	if err := os.WriteFile(out, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// A lock that somebody could not get for a millisecond goes to those who wait in their order.
	// So the two take turns, and of whoever looks first and acts later the other gets ahead.
	beside := func(old func()) (got bool) {
		k := a.kept
		if k.get(id) == nil {
			r := &keptRun{ID: id, UntilMS: time.Now().Add(time.Hour).UnixMilli()}
			if err := k.save(t.Context(), r, out, nil, func(f func()) { f() }); err != nil {
				t.Fatal(err)
			}
		}
		_, _ = a.Fetch(t.Context(), id, "old", false)
		var all sync.WaitGroup
		queue := func(f func()) {
			all.Go(f)
			time.Sleep(200 * time.Microsecond)
		}
		slow := func() {
			k.mu.Lock()
			time.Sleep(200 * time.Microsecond)
			k.mu.Unlock()
		}
		k.mu.Lock()
		queue(slow)
		queue(old)
		queue(func() {
			k.get(id)
			_, f := a.Fetch(t.Context(), id, "new", false)
			got = f == nil
		})
		for range 8 {
			queue(slow)
		}
		k.mu.Unlock()
		slow()
		all.Wait()
		return
	}
	back, erased := 0, 0
	for range rounds {
		if beside(func() { _, _ = a.Fetch(t.Context(), id, "old", true) }); a.kept.holder(id) != "new" {
			back++
		}
		if beside(func() { a.Drop(id, "old", "ok", "") }) && a.kept.get(id) == nil {
			erased++
		}
	}
	if back+erased > 0 {
		t.Errorf("of %d the old one took %d back, and erased %d", rounds, back, erased)
	}
}

// ---- the room for it ----

func bytesOf(n int) func(context.Context, io.Writer) error {
	return func(ctx context.Context, w io.Writer) error {
		b := make([]byte, 1<<10)
		for range n / len(b) {
			if _, err := w.Write(b); err != nil {
				<-ctx.Done() // podman goes on until it is ended
				return err
			}
			time.Sleep(time.Millisecond)
		}
		return nil
	}
}

func (h *home) used() (n int64) {
	_ = filepath.Walk(h.dir, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() && fi.Name() != "meta.json" {
			n += fi.Size()
		}
		return nil
	})
	return
}

func TestResultsHaveALimit(t *testing.T) {
	atHome(t, func(h *home) {
		h.kept.all, h.kept.each = 5<<20, 2<<20
		h.pack = bytesOf(3 << 20)
		big := h.task("big 1s", "dist")
		time.Sleep(3 * time.Minute)
		r := h.kept.get(big)
		if r == nil || r.Files || !strings.Contains(r.Why, "too many to keep") || h.used() > 1<<20 {
			h.yard.Fatalf("%+v, %d bytes", r, h.used())
		}
		h.pack = bytesOf(3 << 19)
		var l []string
		for _, n := range []string{"a", "b", "c", "d"} {
			l = append(l, h.task(n+" 1s", "dist"))
			time.Sleep(3 * time.Minute)
			if h.used() > 5<<20 {
				h.yard.Errorf("%d bytes after %s", h.used(), n)
			}
		}
		for i, want := range []bool{true, true, true, false} {
			if r := h.kept.get(l[i]); r == nil || r.Files != want || !want && !strings.Contains(r.Why, "no room") {
				h.yard.Errorf("%d: %+v", i, r)
			}
			if out, d := h.log(l[i]); d == nil || out == "" && want {
				h.yard.Errorf("%d: no output", i)
			}
		}
		// What somebody has already makes room for the next.
		h.ask("x", "POST", "/v1/fetch/"+l[1], nil)
		h.ask("x", "DELETE", "/v1/kept/"+l[1], nil)
		e := h.task("e 1s", "dist")
		time.Sleep(3 * time.Minute)
		if h.kept.get(l[1]) != nil || h.kept.get(l[0]) == nil || !h.kept.get(e).Files || h.used() > 5<<20 {
			h.yard.Errorf("%+v, %d bytes", h.kept.get(e), h.used())
		}
	})
}

// Many end at once: together they never write more than there is, and those that need little
// all get their place.
func TestRoomIsBookedBeforeItIsUsed(t *testing.T) {
	atHome(t, func(h *home) {
		h.kept.all, h.kept.each = 5<<20, 2<<20
		var now, most atomic.Int32
		h.pack = func(ctx context.Context, w io.Writer) error {
			most.Store(max(most.Load(), now.Add(1)))
			defer now.Add(-1)
			time.Sleep(20 * time.Second)
			return bytesOf(100<<10)(ctx, w)
		}
		var l []string
		for i := range 12 {
			l = append(l, h.task(string(rune('a'+i))+" 1s", "dist"))
			time.Sleep(3 * time.Second)
		}
		time.Sleep(5 * time.Minute)
		for _, id := range l {
			if r := h.kept.get(id); r == nil || !r.Files {
				h.yard.Errorf("%s: %+v", id, r)
			}
		}
		if most.Load() != 2 {
			h.yard.Errorf("%d at once in the room of 2", most.Load())
		}
	})
}

// A box cannot hold its memory for ever by packing slowly.
func TestPackingHasALimitOfTime(t *testing.T) {
	atHome(t, func(h *home) {
		h.pack = func(ctx context.Context, w io.Writer) error { <-ctx.Done(); return ctx.Err() }
		id := h.task("a 1s", "dist")
		time.Sleep(8 * time.Minute)
		if h.has(id) || h.result(id) != "ok" || !strings.Contains(h.kept.get(id).Why, "longer") {
			h.yard.Errorf("%+v", h.kept.get(id))
		}
	})
}

// The disk hangs. That must not hold up anybody who wants room.
func TestPackingHoldsUpNobody(t *testing.T) {
	atHome(t, func(h *home) {
		go1 := make(chan struct{})
		h.pack = func(context.Context, io.Writer) error { <-go1; return nil }
		h.task("a 1s", "dist")
		time.Sleep(130 * time.Second)
		if h.packs.Load() != 1 {
			h.yard.Fatal("it is not packing")
		}
		at := time.Now()
		h.box(late("next", 4))
		_, done := h.run(h.box(late("more", 4)), "more 1s", time.Minute)
		done()
		if d := time.Since(at); d > 5*time.Second {
			h.yard.Errorf("others waited %s", d)
		}
		close(go1)
	})
}

// Nor may it when it hangs before the packing, where the room on it is asked for.
func TestAskingTheDiskHoldsUpNobody(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 1s")
		time.Sleep(3 * time.Minute)
		hangs, asked := make(chan struct{}), make(chan struct{}, 9)
		h.beat.Lock()
		h.kept.room = func() int64 { asked <- struct{}{}; <-hangs; return 1 << 30 }
		h.beat.Unlock()
		h.task("b 1s", "dist")
		<-asked
		if !h.kept.mu.TryLock() {
			h.yard.Error("whoever asks for a result waits for the disk")
		} else {
			h.kept.mu.Unlock()
		}
		close(hangs)
		time.Sleep(time.Minute)
		if h.kept.get(id) == nil {
			h.yard.Error("the first result is gone")
		}
	})
}

// A client that sleeps in the middle of its files must not hold the box by not reading: it gets
// a broken connection, and finds the files where they were put away.
func TestABoxDoesNotWaitForASleepingReader(t *testing.T) {
	atHome(t, func(h *home) {
		whole := h.pack
		h.pack = func(ctx context.Context, w io.Writer) error {
			if h.packs.Load() == 1 { // the one that nobody reads
				<-ctx.Done()
				return ctx.Err()
			}
			return whole(ctx, w)
		}
		id := h.task("a 1s", "dist")
		time.Sleep(10 * time.Second)
		over := make(chan any, 1)
		go func() {
			defer func() { over <- recover() }()
			h.ask("mac", "GET", "/v1/box/"+id+"/tree?path=dist", nil)
		}()
		time.Sleep(130 * time.Second)
		select {
		case how := <-over:
			if how != http.ErrAbortHandler {
				h.yard.Errorf("the reader was told that this is all: %v", how)
			}
		default:
			h.yard.Error("the box is gone, and its files are still being sent")
		}
		if r := h.kept.get(id); r == nil || !r.Files {
			h.yard.Errorf("%+v", r)
		}
	})
}

// Whoever packs first ends what the command left running. Nobody after that ends the packing
// for somebody else: not another reader, and not the one that puts the result away.
func TestNobodyEndsThePackingOfAnother(t *testing.T) {
	atHome(t, func(h *home) {
		whole := h.pack
		var cut atomic.Int32
		h.pack = func(ctx context.Context, w io.Writer) error {
			long := 10 * time.Second
			if h.packs.Load() == 3 { // for the shelf: the box goes after it
				long *= 2
			}
			select {
			case <-ctx.Done():
				cut.Add(1)
				return ctx.Err()
			case <-time.After(long):
				return whole(ctx, w)
			}
		}
		id := h.task("a 1s", "dist")
		time.Sleep(3 * time.Second)
		read := func() {
			defer func() { _ = recover() }()
			h.ask("mac", "GET", "/v1/box/"+id+"/tree?path=dist", nil)
		}
		go read()
		time.Sleep(time.Second)
		go read()
		time.Sleep(time.Second)
		h.ask("mac", "POST", "/v1/box/"+id+"/leave?exec="+id, nil)
		time.Sleep(time.Second)
		go read()
		time.Sleep(time.Minute)
		if n := cut.Load(); n != 0 || h.packs.Load() != 4 {
			h.yard.Errorf("%d of %d were ended by another", n, h.packs.Load())
		}
		if r := h.kept.get(id); r == nil || !r.Files {
			h.yard.Errorf("%+v", r)
		}
	})
}

// Who began to read while the command still ran loses that packing when the result is put away.
func TestAnEarlyReaderIsNotToldThatThisIsAll(t *testing.T) {
	atHome(t, func(h *home) {
		whole := h.pack
		h.pack = func(ctx context.Context, w io.Writer) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Second):
				return whole(ctx, w)
			}
		}
		id := h.task("a 6s", "dist")
		time.Sleep(3 * time.Second)
		over := make(chan any, 1)
		go func() {
			defer func() { over <- recover() }()
			h.ask("mac", "GET", "/v1/box/"+id+"/tree?path=dist", nil)
		}()
		time.Sleep(time.Second)
		h.ask("mac", "POST", "/v1/box/"+id+"/leave?exec="+id, nil)
		time.Sleep(4 * time.Second)
		if !h.has(id) {
			h.yard.Fatal("the box is gone too early for this test")
		}
		select {
		case how := <-over:
			if how != http.ErrAbortHandler {
				h.yard.Errorf("the reader was told that this is all: %v", how)
			}
		default:
			h.yard.Error("it still reads")
		}
		time.Sleep(time.Minute)
		if r := h.kept.get(id); r == nil || !r.Files {
			h.yard.Errorf("%+v", r)
		}
	})
}

// Other commands end while the client of this one still reads. Its output is all that says how
// it ended, so it stays until the result is put away or delivered.
func TestNobodyDropsWhatIsNotDelivered(t *testing.T) {
	for name, press := range map[string]func(a *Agent){
		"many commands": func(a *Agent) {
			for i := range historyKept + 5 {
				a.addHistoryLocked(api.Done{ID: fmt.Sprintf("t-x%05d", i), Result: "ok"})
			}
		},
		"much output": func(a *Agent) {
			a.logs["t-xxxxxx"] = &execLog{size: 3 << 30, change: make(chan struct{})}
			a.trimLogsLocked()
			delete(a.logs, "t-xxxxxx")
		},
	} {
		atHome(t, func(h *home) {
			id := h.task("a 1s", "dist")
			time.Sleep(10 * time.Second)
			h.Agent.mu.Lock()
			press(h.Agent)
			h.Agent.mu.Unlock()
			if out, d := h.log(id); d == nil || !strings.Contains(out, "out of") {
				h.yard.Errorf("%s: its output is gone: %q %+v", name, out, d)
			}
			if _, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/leave?exec="+id, nil); m["state"] != "ended" {
				h.yard.Errorf("%s: it is taken for one that never began: %v", name, m)
			}
			h.settle()
			if out, d := h.log(id); d == nil || d.Result != "ok" || !strings.Contains(out, "out of") || h.has(id) {
				h.yard.Errorf("%s: kept without its output: %q %+v", name, out, d)
			}
			h.Agent.mu.Lock()
			press(h.Agent)
			if h.logs[id] != nil {
				h.yard.Errorf("%s: the log outlives its box and the history", name)
			}
			h.Agent.mu.Unlock()
		})
	}
}

// The box takes long to go, but the result is there.
func TestAResultDoesNotWaitForItsBox(t *testing.T) {
	atHome(t, func(h *home) {
		whole := h.pack
		h.pack = func(ctx context.Context, w io.Writer) error {
			h.rt.take = time.Minute // from now on
			return whole(ctx, w)
		}
		id := h.task("a 1s", "dist")
		time.Sleep(125 * time.Second)
		at := time.Now()
		code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil)
		if d := time.Since(at); !h.has(id) || code != 200 || m["files"] != true || d > time.Second {
			h.yard.Errorf("after %s: %d %v", d, code, m)
		}
	})
}

// Somebody takes the command over while its result is being put away.
func TestTakenOverWhileItIsPutAway(t *testing.T) {
	atHome(t, func(h *home) {
		whole, ids, fetched, goOn := h.pack, make(chan string, 1), make(chan struct{}), make(chan struct{})
		h.pack = func(ctx context.Context, w io.Writer) error {
			id := <-ids
			if code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); code != 200 {
				h.yard.Error(m)
			}
			close(fetched)
			<-goOn
			return whole(ctx, w)
		}
		id := h.task("a 1s", "dist")
		ids <- id
		<-fetched
		close(goOn)
		h.settle()
		h.beat.Lock()
		h.keep() // as after a restart
		h.beat.Unlock()
		if who := h.kept.holder(id); who != "new" {
			h.yard.Errorf("after a restart it belongs to %q", who)
		}
	})
}

// The same between the last byte on the disk and the moment when the result can be found.
func TestTakenOverBeforeItCanBeFound(t *testing.T) {
	atHome(t, func(h *home) {
		out := filepath.Join(h.yard.TempDir(), "log")
		if err := os.WriteFile(out, nil, 0o600); err != nil {
			h.yard.Fatal(err)
		}
		r := &keptRun{ID: "t-aaaaaa", Holder: "mac", UntilMS: time.Now().Add(time.Hour).UnixMilli()}
		err := h.kept.save(context.Background(), r, out, nil, func(f func()) {
			if _, err := os.Stat(filepath.Join(h.dir, r.ID)); err == nil {
				r.Holder = "new"
			}
			f()
		})
		if err != nil || h.kept.holder(r.ID) != "new" {
			h.yard.Errorf("%v, found by %q", err, h.kept.holder(r.ID))
		}
		h.beat.Lock()
		h.keep()
		h.beat.Unlock()
		if who := h.kept.holder(r.ID); who != "new" {
			h.yard.Errorf("after a restart it belongs to %q", who)
		}
	})
}

// The id of a kept box means its latest command, also while that waits for cores.
func TestAKeptBoxMeansItsLatestCommand(t *testing.T) {
	atHome(t, func(h *home) {
		r := late("long", 2)
		r.Keep, r.HoldS = true, 3600
		id := h.box(r)
		send := func(n string) any {
			_, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": n, "command": n + " 1s", "queue": true, "wait_s": 9999, "survive": true})
			return m["id"]
		}
		first := send("one")
		time.Sleep(5 * time.Second)
		_, over := h.run(h.box(late("busy", 4)), "busy 10m", time.Hour)
		defer over()
		time.Sleep(5 * time.Second)
		second := send("two")
		time.Sleep(time.Second)
		h.Agent.mu.Lock()
		waits := len(h.boxes[id].queue)
		h.Agent.mu.Unlock()
		if waits != 1 {
			h.yard.Fatal("it does not wait, so this shows nothing")
		}
		if _, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); first == second || m["id"] != second || h.result(fmt.Sprint(second)) != "nothing" {
			h.yard.Errorf("%v, %v: %v", first, second, m)
		}
	})
}

// What berth did to fill a kept box is no command of anybody.
func TestNothingToFetchFromABoxWithoutACommand(t *testing.T) {
	atHome(t, func(h *home) {
		r := late("long", 2)
		r.Keep, r.HoldS = true, 3600
		id := h.box(r)
		h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": "0", "command": "own 1s", "prep": true})
		time.Sleep(5 * time.Second)
		if code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); code != 409 || !strings.Contains(fmt.Sprint(m["error"]), "no command yet") {
			h.yard.Errorf("%d %v", code, m)
		}
		if code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id+".0", nil); code == 200 {
			h.yard.Errorf("%d %v", code, m)
		}
		h.box(late("busy", 4)) // nothing runs there, it only shows that a queued command is one
		h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": "1", "command": "one 20m", "queue": true, "wait_s": 9999, "survive": true})
		if code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); code != 200 || m["id"] != id {
			h.yard.Errorf("%d %v", code, m)
		}
	})
}

func TestResultsGoAfterADay(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("a 1s", "dist")
		time.Sleep(23 * time.Hour)
		if h.result(id) != "ok" || h.kept.get(id) == nil {
			h.yard.Fatal("it went too early")
		}
		time.Sleep(70 * time.Minute)
		synctest.Wait()
		if ents, _ := os.ReadDir(h.dir); len(ents) != 0 || h.kept.get(id) != nil {
			h.yard.Error(ents)
		}
	})
}

// ---- who does not take part ----

func TestSurvivalIsAnOffer(t *testing.T) {
	atHome(t, func(h *home) {
		// An old client does not ask for it.
		id := h.box(late("old", 2))
		h.ask("", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": "r", "command": "old 50m"})
		time.Sleep(3 * time.Minute)
		if h.result(id) != "client-lost" || h.has(id) {
			h.yard.Error("a client that did not ask for it left a task behind:", h.result(id))
		}
		// A spare server does not offer it.
		synctest.Wait() // a tick may still be reading it
		h.Cfg.Class = "guest"
		h.host.has(60000, 1000)
		g := h.box(req("g", 2, 1024))
		_, m, _ := h.ask("mac", "POST", "/v1/box/"+g+"/exec", map[string]any{"request_id": "r", "command": "g 50m", "survive": true, "collect": []string{"dist"}})
		time.Sleep(3 * time.Minute)
		if m["survives"] != nil || h.result(g) != "client-lost" || slices.Contains(h.Status().Features, "survive") {
			h.yard.Error(m, h.result(g))
		}
		if ents, _ := os.ReadDir(h.dir); len(ents) != 0 {
			h.yard.Error(ents)
		}
		synctest.Wait()
		h.Cfg.Class = "primary"
		for _, p := range []string{"../x", "/etc", "a\x00b", ""} {
			if code, _, _ := h.ask("mac", "POST", "/v1/box/"+h.box(late("p"+p, 1))+"/exec", map[string]any{"command": "x 1s", "survive": true, "collect": []string{p}}); code != http.StatusBadRequest {
				h.yard.Errorf("%q: %d", p, code)
			}
		}
	})
}

// In a kept box the command goes on as well. Its files stay where they are.
func TestAKeptBoxGoesOnToo(t *testing.T) {
	atHome(t, func(h *home) {
		r := late("long", 2)
		r.Keep, r.HoldS = true, 3600
		id := h.box(r)
		h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": "1", "command": "one 20m", "queue": true, "wait_s": 9999, "survive": true})
		time.Sleep(10 * time.Minute)
		if h.result(id) != "nothing" {
			h.yard.Fatal("it died with its client")
		}
		if _, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); m["live"] != true || m["keep"] != true || m["id"] != id {
			h.yard.Error(m)
		}
		if code, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/renew?exec="+id, nil); code != 409 {
			h.yard.Error(m)
		}
		time.Sleep(15 * time.Minute)
		if h.result(id) != "ok" || !h.has(id) || h.packs.Load() != 0 {
			h.yard.Error(h.result(id), h.has(id))
		}
	})
}
