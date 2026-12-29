package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func piece(name string, slot int64, total ...int16) api.Track {
	return api.Track{Machine: name, FromMS: slot * api.TrackStepMS, StepMS: api.TrackStepMS, Total: total}
}

func TestRecordOfSeveralServers(t *testing.T) {
	now := time.Now().UnixMilli() / api.TrackStepMS
	mac := func(n string) bool { return n == "desk" }
	r := newRecord()
	bad := piece("bear", now, 1)
	bad.Cores = []string{"z"}
	long := piece("bear", now, 1)
	long.Cores = []string{"aa"}
	r.take("bear", &api.ServerStatus{TracksNext: "x.1", Tracks: []api.Track{
		piece("bear", now-1, 5, 6), piece("desk", now-3, 10, -1, -1, 13), piece("vps", now, 99), piece("Bad name", now, 1), bad, long,
		piece("bear", now, -7), {Machine: "bear", FromMS: 1, StepMS: 2000, Total: []int16{1}}, {Machine: "bear", FromMS: 2000, StepMS: 1, Total: []int16{1}}}})
	r.take("vps", &api.ServerStatus{TracksNext: "y.7", Tracks: []api.Track{piece("desk", now-4, 20, 21, 22, -1, -1), piece("desk", now+5000, 1)}})
	if r.moment("bear") != "x.1" || r.moment("vps") != "y.7" || r.moment("new") != "" {
		t.Fatal(r.next)
	}
	got := r.news(mac)
	want := []api.Track{piece("bear", now-1, 5, 6), piece("desk", now-4, 20, 10, 22, -1, 13)}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("\n%v\n%v", got, want)
	}
	if got := r.news(mac); got != nil {
		t.Fatal("printed twice", got)
	}
	// A repeated piece is no news, and a hole in it takes nothing away.
	r.take("vps", &api.ServerStatus{Tracks: []api.Track{piece("desk", now-4, -1, 21, 22, 23, -1)}})
	if got := r.news(mac); fmt.Sprint(got) != fmt.Sprint([]api.Track{piece("desk", now-1, 23)}) {
		t.Fatal(got)
	}
}

func TestSnapshotAsksForNoTracks(t *testing.T) {
	asked := make(chan string, 20)
	c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		asked <- r.URL.RawQuery
		fmt.Fprint(w, `{"machine":{"cpu_total":4},"tracks_next":"e.5","tracks":[{"machine":"bear","from_ms":2000,"step_ms":2000,"cores":["a"],"total":[0]}]}`)
	})
	c.Server.Name = "bear"
	cfg := &Config{Client: "desk", Servers: []Server{c.Server}}
	v := newView(cfg)
	v.poll(context.Background(), c, time.Second)
	if q := <-asked; strings.Contains(q, "tracks") {
		t.Fatal(q)
	}
	if b, _ := json.Marshal(v.snapshot(cfg, api.Machine{}, nil, 0)); strings.Contains(string(b), "tracks") {
		t.Fatal(string(b))
	}
	v.rec = newRecord()
	for _, want := range []string{"tracks=all", "tracks=e.5"} {
		v.poll(context.Background(), c, time.Second)
		if q := <-asked; q != want {
			t.Fatal(q, want)
		}
	}
	if got := v.rec.news(func(string) bool { return false }); len(got) != 2 || !slices.Equal(got[0].Cores, []string{"a"}) {
		t.Fatal(got)
	}
}

func TestPs(t *testing.T) {
	n := 0
	c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		if n++; n > 2 {
			w.WriteHeader(404)
			fmt.Fprint(w, `{"code":"not-found","error":"gone"}`)
			return
		}
		fmt.Fprint(w, `{"id":"other","time_ms":7,"procs":[{"pid":5,"command":"sh -c \u001b[2Jx"},{"pid":6,"ppid":5,"cpu_pct":102,"command":"make <a> & b"}]}`)
	})
	var out bytes.Buffer
	if err := Ps(context.Background(), c, "bear-abcdef", true, time.Millisecond, &out); err != nil {
		t.Fatal("the end of the task is no error:", err)
	}
	line := `{"id":"bear-abcdef","time_ms":7,"more":0,"procs":[{"pid":5,"ppid":0,"core":0,"cpu_pct":0,"rss_mb":0,"seconds":0,"command":"sh -c [2Jx"},{"pid":6,"ppid":5,"core":0,"cpu_pct":102,"rss_mb":0,"seconds":0,"command":"make <a> & b"}]}` + "\n"
	if out.String() != line+line {
		t.Fatal(out.String())
	}
	if err := Ps(context.Background(), c, "bear-abcdef", true, 0, &out); api.CodeOf(err) != "not-found" {
		t.Fatal(err)
	}
	n = 0
	out.Reset()
	if err := Ps(context.Background(), c, "bear-abcdef", false, 0, &out); err != nil || !strings.Contains(out.String(), "102%") || !strings.Contains(out.String(), "  make") || strings.Contains(out.String(), "\x1b") {
		t.Fatal(err, out.String())
	}
	old := fakeServer(t, http.NotFound)
	if err := Ps(context.Background(), old, "bear-abcdef", true, time.Millisecond, &out); api.CodeOf(err) != "unsupported" {
		t.Fatal(err)
	}
}
