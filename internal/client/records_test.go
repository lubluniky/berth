package client

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRecordsOfAllServers(t *testing.T) {
	line := `{"time_ms":1,"kind":"start","machine":"good"}` + "\n"
	serve := func(h http.HandlerFunc) Server { return fakeServer(t, h).Server }
	good := serve(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/record" || r.URL.Query().Get("since") != "5000" {
			t.Error(r.URL)
		}
		_, _ = w.Write([]byte(line + line))
	})
	old := serve(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	cut := serve(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Replace(line, "good", "cut", 1) + `{"time_`))
		_ = http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	})
	good.Name, old.Name, cut.Name = "good", "old", "cut"
	cfg := &Config{Client: "me", Servers: []Server{old, cut, good}}
	var out strings.Builder
	err := Records(context.Background(), cfg, nil, time.UnixMilli(5000), &out)
	var x *ExitError
	if !errors.As(err, &x) || x.Code != ExitBerth || !strings.Contains(err.Error(), "2 of 3") {
		t.Error("nobody says that two servers are missing:", err)
	}
	if out.String() != strings.Replace(line, "good", "cut", 1)+line+line {
		t.Errorf("%q", out.String())
	}
	out.Reset()
	if err := Records(context.Background(), cfg, []string{"good"}, time.UnixMilli(5000), &out); err != nil || out.String() != line+line {
		t.Errorf("%v %q", err, out.String())
	}
	if err := Records(context.Background(), cfg, []string{"nobody"}, time.Time{}, &out); err == nil {
		t.Error("an unknown server")
	}
}

func TestRecordsTakeOnlyWhatAServerMaySay(t *testing.T) {
	good := `{"time_ms":1,"kind":"start","machine":"s"}` + "\n"
	for name, bad := range map[string]string{
		"another server": strings.Replace(good, `"s"`, `"other"`, 1),
		"no server":      `{"time_ms":1}` + "\n",
		"endless line":   `{"machine":"s","kind":"` + strings.Repeat("x", 5<<20) + `"}` + "\n",
	} {
		s := fakeServer(t, func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(good + bad + good)) }).Server
		var out strings.Builder
		if err := Records(context.Background(), &Config{Client: "me", Servers: []Server{s}}, nil, time.Time{}, &out); err == nil || out.String() != good {
			t.Errorf("%s: %v, %d bytes", name, err, out.Len())
		}
	}
}
