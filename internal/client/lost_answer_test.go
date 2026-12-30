package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// lostAnswer is a task for two servers of which A, the better one, is late with its answer.
type lostAnswer struct {
	pair string // which of them are spare ones: "", "b" or "ab"
	a    string // "8s" and "16s" late with the first box, the answer "lost", or it is "mute" for ever
	any  bool   // the first answer is the one that is late, also when it is only about the files
	b    string // "well", with a "slow" status, says "gone" or "drain"s once A has a box, or "silent"
	flag string // "on" or "only" A
	wait int    // seconds
	off  bool   // neither takes files before a task
}

func (l lostAnswer) String() string {
	s := fmt.Sprintf("spare=%s,a=%s,b=%s,flag=%s,wait=%d", l.pair, l.a, l.b, l.flag, l.wait)
	if l.any {
		s += ",any"
	}
	if l.off {
		s += ",off"
	}
	return s
}

type lostEnd struct {
	Name        string
	Err         string
	S           float64
	Boxes, Runs int
	AskedA      int32
	AskedB      int32
	ID          string
	Missing     int // files that are not in the box as they were
}

func (l lostAnswer) run(t *testing.T) (end lostEnd) {
	a, b := newWire(t), newWire(t)
	b.a.Cfg.MemMB = 4096
	var asked [2]atomic.Int32
	var late sync.Once
	for i, w := range []*wire{a, b} {
		n := []string{"a", "b"}[i]
		w.a.Cfg.Name, w.cfg.Servers[0].Name = n, n
		if strings.Contains(l.pair, n) {
			w.a.Cfg.Class = "guest"
		}
		if l.off {
			if err := os.WriteFile(filepath.Join(w.a.Dir, "files-first-off"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		target := w.a.Handler(true, nil)
		box := func(rw http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			asked[i].Add(1)
			if i == 1 && l.b == "silent" || i == 0 && l.a == "mute" && (l.any || !bytes.Contains(body, []byte(`"coming":true`))) {
				if i == 0 && l.b == "drain" {
					b.a.SetDrain(true)
				}
				<-r.Context().Done()
				return
			}
			if i == 1 && l.b == "gone" && len(a.rt.made()) > 0 {
				http.Error(rw, "gone", 503)
				return
			}
			out := httptest.NewRecorder()
			target.ServeHTTP(out, r)
			if i == 0 && (l.any || out.Code == 200) {
				if l.b == "drain" {
					b.a.SetDrain(true)
				}
				late.Do(func() {
					for0 := map[string]time.Duration{"8s": 8 * time.Second, "16s": 16 * time.Second, "lost": time.Hour}[l.a]
					select {
					case <-time.After(for0):
					case <-r.Context().Done():
					}
				})
			}
			for k, v := range out.Header() {
				rw.Header()[k] = v
			}
			rw.WriteHeader(out.Code)
			_, _ = rw.Write(out.Body.Bytes())
		}
		s := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == "POST" && r.URL.Path == "/v1/box":
				box(rw, r)
				return
			case i == 1 && l.b == "slow" && r.URL.Path == "/v1/status":
				time.Sleep(100 * time.Millisecond)
			}
			target.ServeHTTP(rw, r)
		}))
		t.Cleanup(s.Close)
		w.cfg.Servers[0].Addr = strings.TrimPrefix(s.URL, "http://")
	}
	cfg := *a.cfg
	cfg.Servers = append(cfg.Servers, b.cfg.Servers...)
	o := &RunOptions{As: "x", CPU: 1, Command: "true", MemMB: 512, DiskGB: 1, Files: api.FilesDisk, Image: "base", Wait: time.Duration(l.wait) * time.Second,
		Timeout: time.Minute, Cwd: a.repo(t), Boat: "never", Quiet: true, OnBox: func(id string) { end.ID = id }}
	switch l.flag {
	case "on":
		o.Prefer = []string{"a"}
	case "only":
		o.Only = []string{"a"}
	}
	began := time.Now()
	err := Run(t.Context(), &cfg, o)
	end.Name, end.S = l.String(), time.Since(began).Seconds()
	end.Boxes, end.Runs = len(a.rt.made())+len(b.rt.made()), len(a.rt.began())+len(b.rt.began())
	end.AskedA, end.AskedB = asked[0].Load(), asked[1].Load()
	if err != nil {
		end.Err = err.Error()
		return end
	}
	got := a
	if strings.HasPrefix(end.ID, "b-") {
		got = b
	}
	for i := range 12 {
		if p, err := os.ReadFile(filepath.Join(got.rt.work(end.ID), string(rune('a'+i)))); err != nil || string(p) != big(byte(i), 1<<20) {
			end.Missing++
		}
	}
	return end
}

// A box may be there and only the answer is lost, or the server is not there any more. Sending
// the files first may cost no task that would have run without it, whoever is silent for however
// long. The cases are some of a grid; BERTH_TEST_GRID=1 takes all of it and says how each ended,
// to be compared with a client that sends no files first.
func TestALostAnswerLosesNoTask(t *testing.T) {
	beside, wait := together(t)
	all := os.Getenv("BERTH_TEST_GRID") != ""
	try := func(l lostAnswer) {
		beside(l.String(), func(t *testing.T) {
			end := l.run(t)
			if all {
				line, _ := json.Marshal(end)
				fmt.Printf("CELL %s\n", line)
			}
			if end.Err == "" && (end.Runs != 1 || end.Missing > 0) || end.Err != "" && end.Runs > 0 {
				t.Errorf("%+v", end)
			}
			if !all && (end.Err != "" || end.Boxes != 1) {
				t.Errorf("%+v", end)
			}
		})
	}
	if !all {
		for _, l := range []lostAnswer{
			{a: "8s", b: "gone", wait: 3},
			{a: "8s", b: "drain", wait: 3, pair: "b"},
			{a: "8s", b: "drain", wait: 3, pair: "ab"},
			{a: "16s", b: "drain", wait: 17},
			{a: "16s", b: "drain", wait: 17, pair: "b"},
			{a: "16s", b: "drain", wait: 17, pair: "ab"},
			{a: "16s", b: "drain", wait: 10},
			{a: "16s", b: "drain", wait: 10, flag: "on"},
			{a: "16s", b: "drain", wait: 10, flag: "only"},
			{a: "16s", b: "drain", wait: 17, off: true},
			{a: "mute", b: "slow", wait: 45, flag: "on"},
			{a: "mute", b: "well", wait: 45, flag: "on"},
			{a: "mute", b: "slow", wait: 3},
			{a: "lost", b: "silent", wait: 45, flag: "on"},
		} {
			try(l)
		}
	} else {
		for _, off := range []bool{false, true} {
			for _, pair := range []string{"", "b", "ab"} {
				for _, a := range []string{"8s", "16s", "lost", "mute"} {
					for _, any := range []bool{false, true} {
						for _, b := range []string{"silent", "drain", "slow"} {
							for _, flag := range []string{"", "on", "only"} {
								for _, w := range []int{3, 10, 17, 45} {
									if any && off {
										continue // the same: there is only one answer
									}
									try(lostAnswer{pair: pair, a: a, any: any, b: b, flag: flag, wait: w, off: off})
								}
							}
						}
					}
				}
			}
		}
	}
	wait()
}
