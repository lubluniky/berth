package agent

import (
	"context"
	"io"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestFreshHolderWriteFailed(t *testing.T) {
	atHome(t, func(h *home) {
		id := h.task("one 1s", "dist")
		time.Sleep(3 * time.Minute)
		h.beat.Lock()
		defer h.beat.Unlock()
		dir := h.kept.path(id)
		if err := os.Chmod(dir, 0500); err != nil {
			h.yard.Fatal(err)
		}
		code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil)
		if err := os.Chmod(dir, 0700); err != nil {
			h.yard.Fatal(err)
		}
		if code != 200 {
			h.yard.Logf("explicit failure: %v", m)
			return
		}
		if m["files"] != true || h.kept.holder(id) != "new" {
			h.yard.Fatal(m)
		}
		h.Shutdown("update")
		h.open(4)
		h.RT = h.packRT
		h.keep()
		who := h.kept.holder(id)
		old, _, _ := h.ask("mac", "DELETE", "/v1/box/"+id+"?done=1", nil)
		if old == 200 || h.kept.get(id) == nil {
			h.yard.Errorf("new fetch=%d holder after restart=%q old DELETE=%d remains=%t", code, who, old, h.kept.get(id) != nil)
		}
	})
}

// A started task ends and frees cores as Shutdown packs another result.
// No client has retried: the queued command is dispatched by the dying agent.
func TestFreshDispatchWhileEnding(t *testing.T) {
	atHome(t, func(h *home) {
		whole := h.pack
		h.pack = func(ctx context.Context, w io.Writer) error {
			time.Sleep(1500 * time.Millisecond)
			return whole(ctx, w)
		}
		h.task("pack 1s", "dist")
		time.Sleep(2 * time.Second)
		h.task("one 2500ms")
		h.task("two 1m")
		time.Sleep(time.Second)
		id := h.task("queued 30s")
		time.Sleep(time.Second)
		h.Agent.mu.Lock()
		waits := len(h.boxes[id].queue)
		h.Agent.mu.Unlock()
		if waits != 1 || !h.rt.start("queued").IsZero() {
			h.yard.Fatal("not waiting")
		}
		start := time.Now()
		h.Shutdown("update")
		if when := h.rt.start("queued"); !when.IsZero() {
			_, d := h.log(id)
			h.yard.Errorf("ran %v into Shutdown: result=%v, CPUs=%v", when.Sub(start), d.Result, d.CPUs)
		}
	})
}

// The cancel request gets through the handler's only holder check, then its
// goroutine is preempted before calling Agent.Cancel. Fetch runs in between.
func TestFreshFormerCancel(t *testing.T) {
	atHome(t, func(h *home) {
		r := late("long", 2)
		r.Keep = true
		r.HoldS = 3600
		id := h.box(r)
		c, _, _ := h.ask("old", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": "one", "command": "one 1m", "queue": true, "wait_s": 3600, "survive": true})
		if c != 200 {
			h.yard.Fatal(c)
		}
		time.Sleep(time.Second)
		req := httptest.NewRequest("DELETE", "http://t/v1/box/"+id+"/exec/"+id, nil)
		req.SetPathValue("id", id)
		req.SetPathValue("exec", id)
		req.Header.Set("Berth-Holder", "old")
		if f := h.stranger(req); f != nil {
			h.yard.Fatal(f)
		}
		c, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil)
		if c != 200 || m["live"] != true {
			h.yard.Fatal(c, m)
		}
		if f := h.Cancel(req.Context(), id, id, "old", "mac"); f == nil && h.result(id) == "stopped" {
			h.yard.Errorf("new fetch=%d, old Cancel succeeded, result=%s", c, h.result(id))
		}
	})
}

// A cancelled Podman packing can need up to 20 seconds to finish KillPack.
// A second result does not need that reservation to retain its exit status.
type freshSlowKill struct{ *packRT }

func (r *freshSlowKill) KillPack(id, key string) error { time.Sleep(15 * time.Second); return nil }
func TestFreshLastWord(t *testing.T) {
	atHome(t, func(h *home) {
		h.beat.Lock()
		h.Cfg.DiskGB = 30
		h.keep()
		h.RT = &freshSlowKill{h.packRT}
		h.beat.Unlock()
		h.pack = func(ctx context.Context, w io.Writer) error { <-ctx.Done(); return ctx.Err() }
		ids := []string{h.task("one 1s", "dist"), h.task("two 1s", "dist")}
		time.Sleep(3 * time.Second)
		for _, id := range ids {
			if h.result(id) != "ok" {
				h.yard.Fatal("not done")
			}
		}
		at := time.Now()
		h.Shutdown("update")
		h.beat.Lock()
		defer h.beat.Unlock()
		h.open(4)
		h.RT = h.packRT
		h.keep()
		for _, id := range ids {
			out, done := h.log(id)
			if done == nil || out == "" {
				h.yard.Errorf("%s lost exit and output after %v; packs=%d, result=%+v", id, time.Since(at), h.packs.Load(), h.kept.get(id))
			}
		}
	})
}

func TestFreshPackTries(t *testing.T) {
	for _, failures := range []int32{1, 2} {
		atHome(t, func(h *home) {
			whole := h.pack
			h.pack = func(ctx context.Context, w io.Writer) error {
				if h.packs.Load() <= failures {
					return errCut
				}
				return whole(ctx, w)
			}
			id := h.task("one 1s", "dist")
			time.Sleep(3 * time.Second)
			at := time.Now()
			h.Shutdown("update")
			r := h.kept.get(id)
			h.yard.Logf("cuts=%d attempts=%d elapsed=%v files=%t why=%s", failures, h.packs.Load(), time.Since(at), r.Files, r.Why)
			if h.packs.Load() != 2 || r.Files != (failures == 1) || r.Done.Result != "ok" || r.Output == 0 {
				h.yard.Error("wrong outcome")
			}
		})
	}
}
