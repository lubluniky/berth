package agent

import (
	"bufio"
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
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// These tests talk to the agent as a client does and read plain JSON, so they also run,
// and fail, against an agent that keeps no book.

// workRT takes what is sent, and its commands last and cost something.
type workRT struct {
	*fakeRT
	clock *clock
	took  time.Duration
	use   Usage
	kill  bool // the next command runs out of memory
}

func (w *workRT) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if e.Stdin != nil {
		_, _ = io.Copy(io.Discard, e.Stdin)
	}
	w.clock.add(w.took)
	if e.Args[0] == "box-exec" {
		w.use.CPUSeconds += w.took.Seconds() * 1.8
		if w.kill {
			w.use.OOMKills++
		}
	}
	return w.fakeRT.Exec(ctx, id, e)
}
func (w *workRT) Usage(string) Usage { return w.use }

type web struct {
	t *testing.T
	h http.Handler
}

func (w web) ask(method, path string, in any) (int, []byte) {
	w.t.Helper()
	var body io.Reader
	switch v := in.(type) {
	case nil:
	case string:
		body = strings.NewReader(v)
	default:
		b, _ := json.Marshal(v)
		body = bytes.NewReader(b)
	}
	r := httptest.NewRequest(method, "http://t"+path, body)
	r.Host = "t"
	r.Header.Set(api.Header, "1")
	r.Header.Set(api.ClientHeader, "desk")
	rec := httptest.NewRecorder()
	w.h.ServeHTTP(rec, r)
	return rec.Code, rec.Body.Bytes()
}

// room asks for a box until it gets one, a try every step.
func (w web) room(c *clock, step time.Duration, q api.BoxRequest, between func(try int)) string {
	w.t.Helper()
	for i := range 100 {
		code, b := w.ask("POST", "/v1/box", q)
		if code == 200 {
			var box api.Box
			_ = json.Unmarshal(b, &box)
			w.ask("GET", "/v1/box/"+box.ID+"?wait=5", nil)
			return box.ID
		}
		if between == nil {
			w.t.Fatalf("no room: %s", b)
		}
		between(i)
		c.add(step)
	}
	w.t.Fatal("never got room")
	return ""
}

func (w web) run(a *Agent, id, command string) {
	w.t.Helper()
	if code, b := w.ask("POST", "/v1/box/"+id+"/exec", api.ExecRequest{Command: command}); code != 200 {
		w.t.Fatalf("%s", b)
	}
	idle(w.t, a, id)
}

func (w web) history() (l []map[string]any) {
	_, b := w.ask("GET", "/v1/status", nil)
	var s struct{ History []map[string]any }
	_ = json.Unmarshal(b, &s)
	return s.History
}

func (w web) record(since int64) (l []map[string]any) {
	w.t.Helper()
	code, b := w.ask("GET", fmt.Sprintf("/v1/record?since=%d", since), nil)
	if code != 200 {
		w.t.Fatalf("no record: %d %s", code, b)
	}
	for line := range bytes.Lines(b) {
		m := map[string]any{}
		if err := json.Unmarshal(line, &m); err != nil {
			w.t.Fatalf("%q: %v", line, err)
		}
		l = append(l, m)
	}
	return
}

func kinds(l []map[string]any, kind string) (out []map[string]any) {
	for _, m := range l {
		if m["kind"] == kind {
			v, _ := m[kind].(map[string]any)
			out = append(out, v)
		}
	}
	return
}

func working(t *testing.T) (*Agent, web, *clock, *workRT) {
	a, _, c := setup(t, newRT())
	rt := &workRT{fakeRT: a.RT.(*fakeRT), clock: c, took: 10 * time.Second, use: Usage{CPUSeconds: 1, MemMB: 700, PeakMB: 1100}}
	a.RT, c.t = rt, time.Now()
	return a, web{t, a.Handler(true, nil)}, c, rt
}

func again(t *testing.T, a *Agent) (*Agent, web) {
	t.Helper()
	cores := []int{0, 1, 2, 3, 4, 5, 6, 7}
	b, err := New(a.Cfg, newRT(), &fakeHost{}, a.Dir, a.LogDir, cores)
	if err != nil {
		t.Fatal(err)
	}
	b.Now = a.Now
	return b, web{t, b.Handler(true, nil)}
}

func TestHistoryTellsTheWaitAndTheSending(t *testing.T) {
	a, w, c, _ := working(t)
	onDisk := func(id string, cpu, mem int) api.BoxRequest {
		q := req(id, cpu, mem)
		q.Files = "disk"
		return q
	}
	hog := w.room(c, 0, onDisk("hog", 5, 9*1024), nil)
	thin := w.room(c, 0, onDisk("thin", 2, 256), nil)
	// It lacks cores for 70 s, then for 20 s only memory.
	id := w.room(c, 10*time.Second, onDisk("q", 2, 6*1024), func(try int) {
		switch try {
		case 6:
			w.ask("DELETE", "/v1/box/"+thin+"?done=1", nil)
			gone(t, a, thin)
			w.room(c, 0, onDisk("fat", 1, 2048), nil)
		case 8:
			w.ask("DELETE", "/v1/box/"+hog+"?done=1", nil)
			gone(t, a, hog)
		}
	})
	before := c.now().UnixMilli()
	if code, b := w.ask("PUT", "/v1/box/"+id+"/tree", strings.Repeat("x", 5000)); code != 200 {
		t.Fatalf("%s", b)
	}
	w.ask("PUT", "/v1/box/"+id+"/tree", strings.Repeat("x", 70))
	w.run(a, id, "make")
	w.run(a, id, "make again")
	h := w.history()
	second, first := h[0], h[1]
	if first["wait_ms"] != 90000.0 || first["wait_for"] != "cores" {
		t.Errorf("wait: %v for %v", first["wait_ms"], first["wait_for"])
	}
	if first["send_bytes"] != 5070.0 || first["send_from_ms"] != float64(before) || first["send_to_ms"] != float64(before+20000) {
		t.Errorf("sending: %v bytes from %v to %v", first["send_bytes"], first["send_from_ms"], first["send_to_ms"])
	}
	for _, k := range []string{"wait_ms", "wait_for", "send_bytes", "send_from_ms", "cores_wait_ms"} {
		if v, ok := second[k]; ok {
			t.Errorf("the second command has the first one's %s: %v", k, v)
		}
	}
	for _, d := range h[2:] {
		if d["wait_ms"] != nil || d["wait_for"] != nil {
			t.Error("one that got room at once has waited:", d)
		}
	}
}

func TestRecordOutlivesTheHistoryAndARestart(t *testing.T) {
	a, w, c, _ := working(t)
	from := c.now().UnixMilli()
	a.Tick()
	for range 5 { // an empty server says so once
		c.add(time.Minute)
		a.Tick()
	}
	id := w.room(c, 0, req("r", 6, 1024), nil)
	w.ask("POST", "/v1/box", req("late", 4, 1024))
	c.add(20 * time.Second)
	a.Tick() // too soon
	c.add(40 * time.Second)
	w.ask("POST", "/v1/box/"+id+"/renew", nil)
	w.ask("POST", "/v1/box", req("late", 4, 1024))
	a.Tick()
	w.run(a, id, "make")
	w.ask("DELETE", "/v1/box/"+id+"?done=1", nil)
	gone(t, a, id)
	w.ask("DELETE", "/v1/wait/late", nil)
	c.add(time.Minute)
	a.Tick()

	// Its mark goes once its end is on the disk. While it is there, the next agent would look
	// for that end in the history, and what follows pushes it out.
	for i := 0; ; i++ {
		if l, _ := os.ReadDir(filepath.Dir(a.markPath("x"))); len(l) == 0 {
			break
		} else if i == 500 {
			t.Fatal("the mark of a command that has ended stays:", l)
		}
		time.Sleep(10 * time.Millisecond)
	}

	const many = 5*historyKept + 300
	a.mu.Lock()
	for i := range many {
		c.add(time.Second)
		a.addHistoryLocked(api.Done{ID: fmt.Sprintf("t-%06d", i), Machine: "t", Command: "x", Result: "ok", FinishedMS: c.now().UnixMilli()})
	}
	a.mu.Unlock()
	a.Shutdown("the agent is updated") // writes the rest down
	_, w = again(t, a)
	_, w = again(t, a)

	l := w.record(from)
	if n := len(kinds(l, "done")); n != many+1 {
		t.Errorf("%d commands of %d are left", n, many+1)
	}
	if b := kinds(l, "box"); len(b) != 1 || b[0]["id"] != id || b[0]["commands"] != 1.0 || b[0]["stopped_ms"].(float64) <= b[0]["created_ms"].(float64) {
		t.Errorf("boxes: %v", b)
	}
	loads := kinds(l, "load")
	if len(loads) != 3 {
		t.Fatalf("%d looks at the load, want empty, busy, empty: %v", len(loads), loads)
	}
	busy := loads[1]
	box, _ := busy["boxes"].([]any)
	queue, _ := busy["queue"].([]any)
	if busy["cpu_reserved"] != 6.0 || len(box) != 1 || len(queue) != 1 {
		t.Fatalf("busy: %v", busy)
	}
	if q := queue[0].(map[string]any); q["request_id"] != "late" || q["cpu"] != 4.0 || fmt.Sprint(q["for"]) != "[cores]" {
		t.Errorf("queue: %v", q)
	}
	if b := box[0].(map[string]any); b["id"] != id || b["cpu"] != 6.0 || b["created_ms"] == nil || b["state"] != "idle" {
		t.Errorf("box: %v", b)
	}
	if n := len(w.record(c.now().UnixMilli() - 9000)); n != 10 {
		t.Errorf("%d lines since 9 s ago", n)
	}
}

func hintOf(t *testing.T, w web, id string) string {
	t.Helper()
	_, b := w.ask("GET", "/v1/log/"+id+"?follow=1", nil) // the box is idle a moment before the end is written
	for r := bytes.NewReader(b); ; {
		k, p, err := api.ReadFrame(r)
		if err != nil {
			t.Fatal("no end:", err)
		}
		if k == api.FrameExit {
			var d map[string]any
			_ = json.Unmarshal(p, &d)
			s, _ := d["hint"].(string)
			return s
		}
	}
}

// once is a whole berth run; it returns the hint at its end.
func (w web) once(a *Agent, c *clock, q api.BoxRequest, e api.ExecRequest) string {
	w.t.Helper()
	q.RequestID, q.Project = fmt.Sprint(c.now().UnixNano()), "site"
	id := w.room(c, 0, q, nil)
	if code, b := w.ask("POST", "/v1/box/"+id+"/exec", e); code != 200 {
		w.t.Fatalf("%s", b)
	}
	idle(w.t, a, id)
	h := hintOf(w.t, w, id)
	w.ask("DELETE", "/v1/box/"+id+"?done=1", nil)
	gone(w.t, a, id)
	return h
}

func TestHintAfterThreeGoodRuns(t *testing.T) {
	a, w, c, rt := working(t)
	once := func(command string, cpu, mem int, keep bool) string {
		t.Helper()
		q := req("", cpu, mem)
		q.Keep = keep
		return w.once(a, c, q, api.ExecRequest{Command: command})
	}
	check := func(got, want string) {
		t.Helper()
		if got != want {
			t.Errorf("got  %q\nwant %q", got, want)
		}
	}
	check(once("fetch 81900097a8d6-55885 && make", 6, 8192, false), "")
	check(once("fetch 5adb44963bfa-20250 && make", 6, 8192, false), "")
	check(once("other", 6, 8192, false), "")
	check(once("fetch 04c54c4fb291-178 &&  make", 6, 8192, false), "last 3 good runs of this: peak 1.1 GB with files, up to 1.8 cores on average; --cpu 2 --mem 2 would do")
	check(once("fetch 04c54c4fb291-179 && make", 3, 8192, false), "last 4 good runs of this: peak 1.1 GB with files, up to 1.8 cores on average; --mem 2 would do")
	check(once("fetch 04c54c4fb291-180 && make", 2, 2560, false), "")
	check(once("fetch 04c54c4fb291-181 && make", 6, 8192, true), "") // a box for many commands
	for _, h := range w.history() {
		if h["hint"] != nil {
			t.Error("the history keeps a hint")
		}
	}
	rt.use.PeakMB = 6000 // one that needed more
	check(once("fetch 04c54c4fb291-182 && make", 2, 8192, false), "")
	rt.use.PeakMB = 0 // gone before anybody measured
	for range 4 {
		check(once("quick", 6, 8192, false), "")
	}
}

func TestHintIsNeverLessThanWasNeeded(t *testing.T) {
	disk := func(mem int) api.BoxRequest {
		q := req("", 2, mem)
		q.Files = "disk"
		return q
	}
	make := api.ExecRequest{Command: "make"}
	last := func(w web, a *Agent, c *clock, n int) (h string) {
		for range n {
			h = w.once(a, c, disk(8192), make)
		}
		return
	}
	t.Run("killed long ago", func(t *testing.T) {
		a, w, c, rt := working(t)
		rt.use.PeakMB, rt.kill, rt.code = 4096, true, 137
		w.once(a, c, disk(4096), make)
		if h := w.history()[0]; h["result"] != "oom" {
			t.Fatal(h)
		}
		rt.use.PeakMB, rt.kill, rt.code = 100, false, 1
		last(w, a, c, 7)
		rt.use.PeakMB, rt.code = 1100, 0
		if h := last(w, a, c, 3); h != "" {
			t.Error(h)
		}
	})
	t.Run("more, and failed", func(t *testing.T) {
		a, w, c, rt := working(t)
		rt.use.PeakMB, rt.code = 3000, 1
		w.once(a, c, disk(8192), make)
		rt.use.PeakMB, rt.code = 1100, 0
		if h := last(w, a, c, 11); h != "" {
			t.Error(h)
		}
	})
	t.Run("killed, yet it returned 0", func(t *testing.T) {
		a, w, c, rt := working(t)
		rt.use.PeakMB, rt.kill = 2048, true
		w.once(a, c, disk(2048), make)
		if h := w.history()[0]; h["result"] != "ok" || h["reason"] == nil {
			t.Fatal(h)
		}
		rt.use.PeakMB, rt.kill = 1100, false
		if h := last(w, a, c, 4); h != "" {
			t.Error(h)
		}
	})
	t.Run("nobody measured", func(t *testing.T) {
		a, w, c, rt := working(t)
		rt.use.PeakMB = -1
		if h := last(w, a, c, 4); h != "" {
			t.Error(h)
		}
	})
}

func TestHintTellsPlacesApart(t *testing.T) {
	for name, change := range map[string]func(*api.BoxRequest, *api.ExecRequest){
		"directory": func(_ *api.BoxRequest, e *api.ExecRequest) { e.Cwd = "big" },
		"root":      func(_ *api.BoxRequest, e *api.ExecRequest) { e.Root = true },
		"variables": func(_ *api.BoxRequest, e *api.ExecRequest) { e.Env = map[string]string{"SIZE": "zebra"} },
		"image":     func(q *api.BoxRequest, _ *api.ExecRequest) { q.Image = "docker.io/library/node" },
	} {
		t.Run(name, func(t *testing.T) {
			a, w, c, _ := working(t)
			a.Cfg.Images = []string{"docker.io/library/"}
			run := func(changed bool) string {
				q, e := req("", 2, 8192), api.ExecRequest{Command: "go test ./...", Env: map[string]string{"SIZE": "small", "CI": "1"}}
				if changed {
					change(&q, &e)
				}
				return w.once(a, c, q, e)
			}
			for range 2 {
				run(false)
			}
			if run(false) == "" {
				t.Fatal("no hint at all")
			}
			if h := run(true); h != "" {
				t.Error("other runs speak for it:", h)
			}
			if _, b := w.ask("GET", "/v1/record?since=0", nil); bytes.Contains(b, []byte("zebra")) {
				t.Error("the record holds the value of a variable")
			}
		})
	}
}

// The day's file becomes a pipe that nobody reads: opening it hangs as a dead disk does.
func TestStuckDiskHoldsNobodyUp(t *testing.T) {
	a, w, c, _ := working(t)
	id := w.room(c, 0, req("r", 1, 1024), nil)
	other := w.room(c, 0, req("other", 1, 1024), nil)
	w.ask("POST", "/v1/box", req("waits", 8, 1024))
	w.record(0) // all before is written
	files, _ := filepath.Glob(filepath.Join(a.Dir, "record", "*.jsonl"))
	path := files[len(files)-1]
	if err := errors.Join(os.Remove(path), syscall.Mkfifo(path, 0o600)); err != nil {
		t.Fatal(err)
	}
	from := c.now().UnixMilli()
	served := make(chan struct{})
	go func() {
		defer close(served)
		w.ask("DELETE", "/v1/wait/waits", nil)
		w.run(a, id, "make")
		w.ask("DELETE", "/v1/box/"+id+"?done=1", nil)
		gone(t, a, id)
		w.ask("POST", "/v1/box/"+other+"/renew", nil)
		w.ask("POST", "/v1/box", req("new", 1, 1024))
	}()
	select {
	case <-served:
	case <-time.After(3 * time.Second):
		t.Error("the agent waits for the disk")
	}
	pipe, err := os.OpenFile(path, os.O_RDWR, 0) // the disk is back
	if err != nil {
		t.Fatal(err)
	}
	defer pipe.Close()
	<-served
	br, got := bufio.NewReader(pipe), []string{}
	for range 3 {
		l, err := br.ReadBytes('\n')
		var r api.Record
		if err != nil || json.Unmarshal(l, &r) != nil || r.TimeMS < from {
			t.Fatalf("%q %v", l, err)
		}
		got = append(got, r.Kind)
	}
	if fmt.Sprint(got) != "[left done box]" {
		t.Error("out of order:", got)
	}
}

func TestRecordTellsWhoLeftWithoutRoom(t *testing.T) {
	a, w, c, _ := working(t)
	start := c.now().UnixMilli()
	hog := w.room(c, 0, req("hog", 7, 1024), nil)
	ask := func(id string) { t.Helper(); w.ask("POST", "/v1/box", req(id, 4, 2048)) }
	ask("gives-up")
	ask("dies")
	c.add(20 * time.Second)
	ask("gives-up")
	ask("dies")
	c.add(10 * time.Second)
	w.ask("DELETE", "/v1/wait/gives-up", nil)
	w.ask("DELETE", "/v1/wait/gives-up", nil) // a repeated goodbye is no second one
	w.ask("DELETE", "/v1/wait/nobody", nil)
	w.ask("POST", "/v1/box/"+hog+"/renew", nil)
	c.add(50 * time.Second)
	a.Tick() // nobody else asks: the server notices by itself
	w.ask("GET", "/v1/status", nil)
	w.ask("DELETE", "/v1/box/"+hog+"?done=1", nil)
	gone(t, a, hog)
	ask("gets-room")
	l := kinds(w.record(start), "left")
	if len(l) != 2 {
		t.Fatalf("%d left, want 2: %v", len(l), l)
	}
	for i, want := range []map[string]any{
		{"request_id": "gives-up", "how": "withdrawn", "wait_ms": 30000.0},
		{"request_id": "dies", "how": "silent", "wait_ms": 20000.0}, // what came after its last word is no wait
	} {
		want["wait_for"], want["cpu"], want["mem_mb"], want["disk_gb"] = "cores", 4.0, 2048.0, 5.0
		want["since_ms"], want["last_ms"] = float64(start), float64(start+20000)
		for k, v := range want {
			if l[i][k] != v {
				t.Errorf("%s: %s is %v, want %v", want["request_id"], k, l[i][k], v)
			}
		}
	}
	for _, d := range w.history() {
		if d["agent"] == "x" && d["id"] != hog {
			t.Error("the history shows a request that never ran:", d)
		}
	}
}

// What the replay of a day needs: how busy each core was, without a hole and without a moment
// told twice, and one number for a task on all servers.
func TestRecordTellsTheCoresAndTheRequest(t *testing.T) {
	a, w, c, _ := working(t)
	start := c.now().UnixMilli()
	slot := slotOf(start)
	feel := func(n int) { // n readings of two seconds, each with another load
		for range n {
			c.add(beat)
			slot++
			a.rec.mu.Lock()
			a.rec.own.Put(slot, int16(slot%50), []byte{'a' + byte(slot%11), 'k'})
			a.rec.mu.Unlock()
		}
	}
	feel(300)
	id := w.room(c, 0, req("number", 2, 1024), nil)
	var from []int64
	for range 3 {
		feel(30)
		w.ask("POST", "/v1/box/"+id+"/renew", nil)
		a.Tick()
		from = append(from, slot)
	}
	off := filepath.Join(a.Dir, "track-off")
	if err := os.WriteFile(off, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	feel(30)
	w.ask("POST", "/v1/box/"+id+"/renew", nil)
	a.Tick()
	if err := os.Remove(off); err != nil {
		t.Fatal(err)
	}
	w.ask("DELETE", "/v1/box/"+id+"?done=1", nil)
	gone(t, a, id)
	feel(30)
	a.Tick()

	l := kinds(w.record(start), "load")
	if len(l) != 5 {
		t.Fatalf("%d lines, want 5: %v", len(l), l)
	}
	for i, want := range []struct{ first, last int64 }{{from[0] - 44, from[0]}, {from[0] + 1, from[1]}, {from[1] + 1, from[2]}, {}, {slot - 44, slot}} {
		tr, _ := l[i]["track"].(map[string]any)
		if want.last == 0 {
			if tr != nil {
				t.Errorf("line %d has a track, switched off", i)
			}
			continue
		}
		var cores strings.Builder
		for s := want.first; s <= want.last; s++ {
			cores.WriteByte('a' + byte(s%11))
		}
		if tr == nil || tr["from_ms"] != float64(want.first*api.TrackStepMS) || len(tr["total"].([]any)) != cores.Len() || fmt.Sprint(tr["cores"]) != fmt.Sprintf("[%s %s]", &cores, strings.Repeat("k", cores.Len())) {
			t.Errorf("line %d: %v\nwant from %d: %s", i, tr, want.first*api.TrackStepMS, &cores)
		}
	}
	if b := l[1]["boxes"].([]any); len(b) != 1 || b[0].(map[string]any)["request_id"] != "number" {
		t.Error("the box in the load has no number:", b)
	}
	if b := kinds(w.record(start), "box"); len(b) != 1 || b[0]["request_id"] != "number" {
		t.Error("the box has no number:", b)
	}
}

func TestLatelyAfterTheClockWasSetBack(t *testing.T) {
	r, m := newRecorder(true), newMachine(1)
	read := func(n int) {
		for range n {
			m.run(beat, .5)
			m.read(t, r)
		}
	}
	m.read(t, r)
	read(30)
	tr, at := r.lately("t", told{})
	if tr == nil || len(tr.Total) != 30 {
		t.Fatal(tr)
	}
	if tr, again := r.lately("t", at); tr != nil || again != at {
		t.Fatal("nothing is new", tr, again)
	}
	// Half a minute back, and on past the moment that was told of last.
	m.wall -= 30_000
	read(30)
	tr, _ = r.lately("t", at)
	if tr == nil || tr.FromMS+int64(len(tr.Total)-1)*api.TrackStepMS != r.own.last*api.TrackStepMS || tr.FromMS > (r.own.last-28)*api.TrackStepMS {
		t.Fatalf("a part is missing: %v, the last slot is %d", tr, r.own.last)
	}
	if tr, at := newRecorder(true).lately("t", told{}); tr != nil || at.slot != 0 {
		t.Fatal(tr, at)
	}
}
