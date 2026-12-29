package client

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func TestCheckLabel(t *testing.T) {
	for _, l := range []string{"Desk", "Мой мак", "bear 2", strings.Repeat("ж", 24)} {
		if err := checkLabel(l); err != nil {
			t.Errorf("%q: %v", l, err)
		}
	}
	for _, l := range []string{"", "  ", strings.Repeat("ж", 25), "a\nb", "a\x1b[31mb", "a\u202eb", "a\u200bb", "a\u2028b", "\xff"} {
		if checkLabel(l) == nil {
			t.Errorf("%q passes", l)
		}
	}
}

// emptyHome keeps a test away from the real settings and caches.
func emptyHome(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	t.Setenv("HOME", d)
	t.Setenv("BERTH_CONFIG_DIR", d)
	return d
}

func TestSetLabel(t *testing.T) {
	d := emptyHome(t)
	// A file from before there were labels.
	old := `{"client":"long-laptop-name","servers":[{"name":"bear","addr":"192.0.2.9:7733"}]}`
	if err := os.WriteFile(filepath.Join(d, "config.json"), []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	set := func(name, label string) error {
		t.Helper()
		cfg, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		return SetLabel(t.Context(), cfg, name, label)
	}
	if err := set("long-laptop-name", " Мой мак "); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load()
	if err != nil || cfg.label("long-laptop-name") != "Мой мак" || cfg.label("bear") != "" || cfg.Server("bear") == nil {
		t.Fatal(err, cfg)
	}
	for name, label := range map[string]string{"bear": "мой мак", "--all": "x", "Bear": "x", "long-laptop-name": "a\nb"} {
		if set(name, label) == nil {
			t.Errorf("%s as %q passes", name, label)
		}
	}
	if cfg, _ = Load(); len(cfg.Labels) != 1 || cfg.label("long-laptop-name") != "Мой мак" {
		t.Error(cfg.Labels)
	}
	if err := set("long-laptop-name", ""); err != nil {
		t.Error(err)
	}
	if err := set("bear", ""); err != nil { // there is none
		t.Error(err)
	}
	if b, _ := os.ReadFile(filepath.Join(d, "config.json")); strings.Contains(string(b), "labels") {
		t.Errorf("%s", b)
	}
}

func TestLabelOfAnotherName(t *testing.T) {
	emptyHome(t)
	cfg := &Config{Client: "mac", Watched: []Watched{{Name: "barn", SSH: "barn"}, {Name: "mill", SSH: "mill"}}}
	fakeSSH(t, `exit 255`)
	if err := SetLabel(t.Context(), cfg, "barn", "Mill"); err == nil || !strings.Contains(err.Error(), "another machine") {
		t.Error(err)
	}
	if err := SetLabel(t.Context(), cfg, "not-seen-yet", "Laptop"); err != nil || cfg.label("not-seen-yet") != "Laptop" {
		t.Error(err)
	}
}

func TestSnapshotLabels(t *testing.T) {
	emptyHome(t)
	cfg := &Config{Client: "me", Servers: []Server{{Name: "bear", Addr: "x:1"}, {Name: "fox", Addr: "x:2"}},
		Labels: map[string]string{"bear": "Медведь", "me": "bad\nlabel", "laptop": "Laptop"}}
	v := newView(cfg)
	v.last["bear"] = &api.ServerStatus{Clients: []api.Machine{{Name: "laptop", Kind: "launcher", LastSeenMS: time.Now().UnixMilli()}}}
	v.seen["fox"] = api.Machine{Name: "fox", Kind: "server", State: "online", Label: "said by the server"}
	got := map[string]string{}
	for _, m := range v.snapshot(cfg, api.Machine{Name: "me", Kind: "launcher"}, nil, 0).Machines {
		got[m.Name] = m.Label
	}
	if len(got) != 4 || got["bear"] != "Медведь" || got["laptop"] != "Laptop" || got["fox"] != "" || got["me"] != "" {
		t.Error(got)
	}
	if b, _ := json.Marshal(v.seen["bear"]); strings.Contains(string(b), "label") {
		t.Errorf("kept in the cache: %s", b)
	}
	var out strings.Builder
	// Agents read this table: the disk is what a task can ask for, not the machine's own.
	v.seen["fox"] = api.Machine{Name: "fox", Kind: "server", State: "online", DiskTotalGB: 930, DiskUsedGB: 210, DiskLimitGB: 64}
	Print(&out, v.snapshot(cfg, api.Machine{}, nil, 0), 0)
	if !strings.Contains(out.String(), "bear (Медведь)") || !strings.Contains(out.String(), "64 of 64 GB") {
		t.Error(out.String())
	}
}

// A label given while the app looks on is in the next picture.
func TestWatchTakesNewLabels(t *testing.T) {
	emptyHome(t)
	cfg := &Config{Client: "me"}
	if err := cfg.Save(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	lines := make(writes, 100)
	go func() { _ = Watch(ctx, cfg, lines, 200*time.Millisecond) }()
	<-lines
	other, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if err := SetLabel(t.Context(), other, "me", "Мой мак"); err != nil {
		t.Fatal(err)
	}
	for end := time.After(5 * time.Second); ; {
		select {
		case l := <-lines:
			if strings.Contains(l, `"label":"Мой мак"`) {
				return
			}
		case <-end:
			t.Fatal("the label never came")
		}
	}
}

func TestSilentMacStaysOnTheList(t *testing.T) {
	emptyHome(t)
	cfg := &Config{Client: "me", Servers: []Server{{Name: "bear", Addr: "x:1"}}}
	now := time.Now()
	ago := func(d time.Duration) int64 { return now.Add(-d).UnixMilli() }
	v := newView(cfg)
	v.last["bear"] = &api.ServerStatus{Clients: []api.Machine{
		{Name: "well", Node: "a", State: "online", LastSeenMS: ago(20 * time.Second)},
		{Name: "stuck", Node: "b", State: "online", LastSeenMS: ago(time.Hour)}, // up, says nothing
		{Name: "asleep", Node: "c", State: "online", LastSeenMS: ago(48 * time.Hour)},
		{Name: "unknown", Node: "d", State: "online", LastSeenMS: ago(time.Hour)},
	}}
	got := map[string]string{}
	for _, m := range v.snapshot(cfg, api.Machine{}, map[string]bool{"a": true, "b": true, "c": false}, 0).Machines {
		got[m.Name] = m.State + " " + m.ErrorCode
	}
	for n, want := range map[string]string{"well": "online ", "stuck": "offline silent", "asleep": "offline asleep", "unknown": "offline silent"} {
		if got[n] != want {
			t.Errorf("%s: %q instead of %q", n, got[n], want)
		}
	}
	old := atTerminal
	defer func() { atTerminal = old }()
	atTerminal = func() bool { return false }
	if err := ForgetMac(t.Context(), cfg, "stuck"); err == nil || !strings.Contains(err.Error(), "only a person") {
		t.Error(err)
	}
}
