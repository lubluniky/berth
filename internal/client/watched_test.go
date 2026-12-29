package client

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func TestReading(t *testing.T) {
	a, ok := parseReading("berth 7 4 8000000 6000000 100000000 40000000 100 0 100 1000 0 0 0 0 0 0")
	if !ok {
		t.Fatal("a good line is refused")
	}
	b, _ := parseReading("berth 7 4 8000000 5000000 100000000 40000000 150 0 150 1100 0 0 0 0 50 0")
	m := b.machine(a, "x")
	if m.Kind != "watched" || m.CPUUsed != 2 || m.CPUTotal != 4 || m.CPULimit != 0 || m.MemLimitMB != 0 || m.MemUsedMB != 2929 || m.DiskUsedGB != 57 {
		t.Errorf("%+v", m)
	}
	if m := a.machine(b, "x"); m.CPUUsed != 0 { // it was restarted in between
		t.Error(m.CPUUsed)
	}
	for _, l := range []string{"", "berth", "berth 7 0 1 1 1 1 1 1 1 1 1 1 1 1", "berth 7 4 1 2 1 1 1 1 1 1 1 1 1 1", "berth 7 4 9 -2 1 1 1 1 1 1 1 1 1 1",
		"berth 7 4 9 2 1 1 nginx 1 1 1 1 1 1 1", "berth 7 4 9 2 1 1 1 1 1", "root 7 4 9 2 1 1 1 1 1 1 1 1 1 1"} {
		if _, ok := parseReading(l); ok {
			t.Errorf("%q passes", l)
		}
	}
}

// fakeSSH stands in for ssh: body sees the destination in $dest and the command in $cmd.
func fakeSSH(t *testing.T, body string) (starts func() int) {
	t.Helper()
	d := t.TempDir()
	t.Setenv("HOME", d)
	t.Setenv("BERTH_CONFIG_DIR", d)
	log, bin := filepath.Join(d, "log"), filepath.Join(d, "ssh")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n[ \"$1\" = -G ] && { echo \"hostname ${3#*@}\"; exit; }\necho x >> "+log+"\nwhile [ \"$1\" != -- ]; do shift; done; dest=$2; cmd=$3\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	old := sshBin
	sshBin = bin
	t.Cleanup(func() { sshBin = old })
	return func() int { b, _ := os.ReadFile(log); return strings.Count(string(b), "x") }
}

const fakeAnswers = `echo "Welcome to nginx.example"; i=0; while read -r q; do i=$((i+100)); echo "berth $q 4 8000000 6000000 100000000 40000000 $i 0 0 $i 0 0 0 0 0 0"; done`

func TestGlance(t *testing.T) {
	starts := fakeSSH(t, fakeAnswers)
	w := Watched{Name: "barn", SSH: "barn"}
	for range 3 {
		if m := glance(t.Context(), w); m.State != "online" || m.CPUUsed != 2 || m.Error != "" {
			t.Fatalf("%+v", m)
		}
	}
	if n := starts(); n != 1 {
		t.Errorf("%d connections for three looks in a row", n)
	}
}

func TestWatchedRefusal(t *testing.T) {
	starts := fakeSSH(t, `echo "root@13.14.15.16: Permission denied (publickey)." >&2; exit 255`)
	w := Watched{Name: "barn", SSH: "barn"}
	for range 3 {
		m := glance(t.Context(), w)
		if m.State != "offline" || m.ErrorCode != "denied" || strings.Contains(m.Error, "13.14") {
			t.Fatalf("%+v", m)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	keepWatching(ctx, w, func(api.Machine) {})
	if n := starts(); n != 1 {
		t.Errorf("knocked %d times", n)
	}
	s := sight{Fails: 1}
	if s.rest() != watchRetry {
		t.Error(s.rest())
	}
	if s.Fails = 99; s.rest() != watchRetryMax {
		t.Error(s.rest())
	}
}

// A watched machine must not become a place for tasks, whatever is asked for.
func TestWatchedIsNoServer(t *testing.T) {
	starts := fakeSSH(t, fakeAnswers)
	cfg := &Config{Client: "me"}
	if err := AddWatched(t.Context(), cfg, "barn", "barn"); err != nil {
		t.Fatal(err)
	}
	n := starts()
	cfg, err := Load()
	if err != nil || cfg.watched("barn") == nil || len(cfg.Servers) != 0 {
		t.Fatal(err, cfg)
	}
	r := newRunner(t.Context(), cfg, &RunOptions{Only: []string{"barn"}})
	defer r.close()
	if len(r.conns) != 0 {
		t.Error("the runner knows it")
	}
	_, idErr := cfg.ServerOf("barn-abc123")
	for what, err := range map[string]error{
		"run":        Run(t.Context(), cfg, &RunOptions{Only: []string{"barn"}, Command: "true", NoTree: true}),
		"drain":      Drain(t.Context(), cfg, "barn", true, ""),
		"stop":       Stop(t.Context(), cfg, "barn-abc123", ""),
		"exec":       idErr,
		"link":       Link(t.Context(), cfg, "barn", "ssh"),
		"add":        AddServer(t.Context(), cfg, AddOptions{Name: "barn", Shell: []string{sshBin, "barn"}}),
		"remove":     RemoveServer(t.Context(), cfg, "barn", nil, true, false, false),
		"forget":     RemoveServer(t.Context(), cfg, "barn", nil, true, false, true),
		"remove as":  RemoveServer(t.Context(), cfg, "worker", []string{sshBin, "root@barn"}, true, false, false),
		"import":     cfg.Import([]byte(`{"servers":[{"name":"barn","addr":"100.64.0.9:7733"}]}`)),
		"other name": AddServer(t.Context(), cfg, AddOptions{Name: "worker", NoTailscale: true, Shell: []string{sshBin, "root@barn"}}),
	} {
		if err == nil || !strings.Contains(err.Error(), "only watched") {
			t.Errorf("%s: %v", what, err)
		}
	}
	if starts() != n {
		t.Error("one of them connected")
	}
	for _, ssh := range []string{"", "-oProxyCommand=x", "a b", "a;b", "a\nb"} {
		if AddWatched(t.Context(), cfg, "other", ssh) == nil {
			t.Errorf("%q passes", ssh)
		}
	}
	cfg.Servers = []Server{{Name: "bear", Shell: []string{"ssh", "root@bear.example"}}}
	if err := AddWatched(t.Context(), cfg, "eyes", "bear.example"); err == nil || !strings.Contains(err.Error(), "the server bear") {
		t.Error(err)
	}
	if err := Unwatch(cfg, "barn"); err != nil || len(cfg.Watched) != 0 {
		t.Error(err)
	}
}

// A watched machine that hangs costs a snapshot little and the stream nothing.
func TestWatchedSilence(t *testing.T) {
	fakeSSH(t, `exec sleep 60`)
	cfg := &Config{Client: "me", Watched: []Watched{{Name: "barn", SSH: "barn"}}}
	began := time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := make(writes, 4)
	go func() { _ = Watch(ctx, cfg, first, time.Second) }()
	select {
	case l := <-first:
		if !strings.Contains(l, `"kind":"watched"`) || !strings.Contains(l, `"state":"offline"`) {
			t.Error(l)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("no picture")
	}
	if d := time.Since(began); d > 6*time.Second {
		t.Error(d)
	}
}

type writes chan string

func (w writes) Write(p []byte) (int, error) { w <- string(p); return len(p), nil }

// The real script, in the real shell of this machine.
func TestWatchScript(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc")
	}
	fakeSSH(t, `exec sh -c "$cmd"`)
	l, err := openWatch(t.Context(), Watched{Name: "x", SSH: "x"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		m, err := l.next(t.Context(), "x")
		if err != nil || m.CPUTotal < 1 || m.MemTotalMB < 100 || m.DiskTotalGB < 1 || m.CPUUsed > float64(m.CPUTotal) {
			t.Fatalf("%v %+v", err, m)
		}
	}
	_ = l.in.Close() // the script ends with its input
	done := make(chan error, 1)
	go func() { done <- l.cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Error("the script outlives the connection")
	}
}

// Several berths at once knock on a closed door once.
func TestWatchedOneKnock(t *testing.T) {
	starts := fakeSSH(t, `sleep 0.3; echo "Permission denied" >&2; exit 255`)
	w := Watched{Name: "barn", SSH: "root@barn.example"}
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			if m := glance(t.Context(), w); m.ErrorCode != "denied" {
				t.Errorf("%+v", m)
			}
		})
	}
	wg.Wait()
	if n := starts(); n != 1 {
		t.Errorf("knocked %d times", n)
	}
	if err := AddWatched(t.Context(), &Config{Client: "me"}, "barn", w.SSH); err == nil || starts() != 1 {
		t.Error(err, starts())
	}
	if b, _ := os.ReadFile(sightPath("barn")); len(b) == 0 || strings.Contains(string(b), "example") {
		t.Errorf("%s", b)
	}
}

// Answers sent ahead are not news, and a child of ssh that holds the pipe holds up nobody.
func TestWatchedTricks(t *testing.T) {
	fakeSSH(t, `for i in 1 2 3 4; do echo "berth 1 4 8000000 6000000 100000000 40000000 $i 0 0 $i 0 0 0 0 0 0"; done; sleep 30 & wait`)
	began := time.Now()
	if m := glance(t.Context(), Watched{Name: "barn", SSH: "barn"}); m.State != "offline" {
		t.Errorf("%+v", m)
	}
	if d := time.Since(began); d > glanceLimit+2*time.Second {
		t.Error(d)
	}
}
