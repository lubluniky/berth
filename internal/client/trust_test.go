package client

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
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
)

// Whoever answers at the address of a server gets nothing before the Tailscale of this machine
// has said that the address belongs to a machine of its tailnet.
func TestTailscaleHasToKnowTheServer(t *testing.T) {
	ip := netip.MustParseAddr
	self := &tsNode{TailscaleIPs: []netip.Addr{ip("100.64.0.1")}}
	peers := map[string]*tsNode{"a": {TailscaleIPs: []netip.Addr{ip("fd7a:115c:a1e0::9"), ip("100.64.0.9")}}}
	for _, c := range []struct {
		name, to string
		st       *tsStatus
		err      error
		want     string
	}{
		{"connected", "100.64.0.9:7733", &tsStatus{BackendState: "Running", Self: self, Peer: peers}, nil, ""},
		{"off", "100.64.0.9:7733", &tsStatus{BackendState: "Stopped", Self: self, Peer: peers}, nil, "not connected"},
		{"signed out", "100.64.0.9:7733", &tsStatus{BackendState: "NeedsLogin"}, nil, "not connected"},
		{"another tailnet", "100.64.0.8:7733", &tsStatus{BackendState: "Running", Self: self, Peer: peers}, nil, "nobody with the address"},
		{"no Tailscale", "100.64.0.9:7733", nil, errors.New("not installed"), "cannot ask Tailscale"},
		{"an address of a home network", "192.168.1.9:7733", &tsStatus{BackendState: "Running", Self: self, Peer: peers}, nil, "nobody with the address"},
		{"this very machine", "127.0.0.1:7733", nil, errors.New("not asked"), ""},
	} {
		tailscaleIs(t, c.st, c.err)
		_, err := tailnetOf(t.Context(), c.to)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

// A network that hands out addresses of the same range, with a stranger at the address of the
// server: Tailscale is off, or goes off right after it was asked. The stranger is real here and
// hears whatever arrives.
func TestAStrangerAtTheAddressOfAServerHearsNothing(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	old := thisVery
	thisVery = func(netip.Addr) bool { return false }
	defer func() { thisVery = old }()
	here := netip.MustParseAddr("127.0.0.1")
	heard := make(chan []byte, 8)
	go func() {
		for {
			c, err := l.Accept()
			if errors.Is(err, net.ErrClosed) {
				return
			} else if err != nil {
				continue // a caller that has hung up already
			}
			_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
			b, _ := io.ReadAll(c)
			c.Close()
			heard <- b
		}
	}()
	c := Dial(Server{Name: "bear", Addr: l.Addr().String()}, "me")
	defer c.Close()
	call := func() error { return c.Call(t.Context(), 5*time.Second, "POST", "/v1/box", "the command", nil) }

	tailscaleIs(t, &tsStatus{BackendState: "Stopped"}, nil)
	if err := call(); err == nil || !strings.Contains(err.Error(), "nothing was sent") {
		t.Errorf("off: %v", err)
	}
	select {
	case b := <-heard:
		t.Errorf("off: somebody was called, and heard %q", b)
	case <-time.After(100 * time.Millisecond):
	}
	// The answer is from before, the connection from after: it does not start at the tailnet.
	tailscaleIs(t, &tsStatus{BackendState: "Running", Self: &tsNode{TailscaleIPs: []netip.Addr{netip.MustParseAddr("100.64.0.1")}},
		Peer: map[string]*tsNode{"a": {TailscaleIPs: []netip.Addr{here}}}}, nil)
	if err := call(); err == nil || !strings.Contains(err.Error(), "nothing was sent") {
		t.Errorf("went off: %v", err)
	}
	select {
	case b := <-heard:
		if len(b) != 0 {
			t.Errorf("went off: the stranger heard %q", b)
		}
	case <-time.After(300 * time.Millisecond):
	}
	// And the same way works when Tailscale says that it is the one.
	tailscaleIs(t, &tsStatus{BackendState: "Running", Self: &tsNode{TailscaleIPs: []netip.Addr{here}}}, nil)
	go func() { _ = call() }()
	for end := time.After(10 * time.Second); ; {
		select {
		case b := <-heard:
			if len(b) == 0 {
				continue // still from before
			}
			if !strings.Contains(string(b), "the command") {
				t.Errorf("connected: the server heard %q", b)
			}
		case <-end:
			t.Error("connected: nobody called")
		}
		return
	}
}

// Ten servers dialled at once are one question, whatever comes out of it. Who gives up does not
// wait for it, and a failure is not remembered.
func TestOneQuestionToTailscaleForAll(t *testing.T) {
	tailscaleIs(t, nil, nil)
	synctest.Test(t, func(t *testing.T) {
		for _, fails := range []error{nil, errors.New("busy")} {
			var asked atomic.Int32
			askTailscale = func(context.Context) (*tsStatus, error) {
				asked.Add(1)
				time.Sleep(3 * time.Second)
				return &tsStatus{}, fails
			}
			begin := time.Now()
			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() {
					if _, err := tailscaleNow(t.Context()); err != fails {
						t.Errorf("%v instead of %v", err, fails)
					}
				})
			}
			synctest.Wait()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			_, err := tailscaleNow(ctx)
			cancel()
			if d := time.Since(begin); !errors.Is(err, context.DeadlineExceeded) || d != 30*time.Millisecond {
				t.Errorf("gave up: %v after %s", err, d)
			}
			wg.Wait()
			if n, d := asked.Load(), time.Since(begin); n != 1 || d != 3*time.Second {
				t.Errorf("%v: %d questions, %s", fails, n, d)
			}
			_, _ = tailscaleNow(t.Context())
			if n := asked.Load(); fails == nil && n != 1 || fails != nil && n != 2 {
				t.Errorf("%v: %d questions right after it", fails, n)
			}
			time.Sleep(1100 * time.Millisecond)
			asked.Store(0)
			_, _ = tailscaleNow(t.Context())
			if n := asked.Load(); n != 1 {
				t.Errorf("%v: %d questions a second later", fails, n)
			}
			time.Sleep(1100 * time.Millisecond)
		}
	})
}

// The command of Tailscale on a Mac is a script. To end it leaves its child, which holds the pipe.
func TestTailscaleThatHangsIsGivenUp(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "tailscale"), []byte("#!/bin/sh\nsleep 5\ntrue\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	begin := time.Now()
	if _, err := tailscaleCLI(ctx, "status"); err == nil || time.Since(begin) > 3*time.Second {
		t.Errorf("%v after %s", err, time.Since(begin))
	}
}

// tailscaleIs answers for the Tailscale of this machine.
func tailscaleIs(t *testing.T, st *tsStatus, err error) {
	old := askTailscale
	askTailscale = func(context.Context) (*tsStatus, error) { return st, err }
	forget := func() { lastAsked.Lock(); lastAsked.q = nil; lastAsked.Unlock() }
	forget()
	t.Cleanup(func() { askTailscale = old; forget() })
}

// A server can name files to leave out, but none that may travel although they look like keys.
func TestServerAllowsNoKeys(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"choice":{"exclude":["big"],"allow":["deploy.key","fixture.pem"]}}`)
	})
	defer c.Close()
	ch, err := boxChoice(context.Background(), c, "bear-abcdef")
	if err != nil || len(ch.Allow) != 0 || !slices.Equal(ch.Exclude, []string{"big"}) {
		t.Fatalf("%+v %v", ch, err)
	}
	if err := saveChoice("bear-abcdef", &api.Choice{Exclude: []string{"old"}, Allow: []string{"fixture.pem"}}); err != nil {
		t.Fatal(err)
	}
	ch, err = boxChoice(context.Background(), c, "bear-abcdef")
	if err != nil || !slices.Equal(ch.Allow, []string{"fixture.pem"}) || !slices.Equal(ch.Exclude, []string{"big"}) {
		t.Fatalf("%+v %v", ch, err)
	}
	// A broken note of this Mac takes nothing from what the server knows, and allows nothing.
	p, err := choicePath("bear-abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(`{"allow":["fix`), 0o600); err != nil {
		t.Fatal(err)
	}
	ch, err = boxChoice(context.Background(), c, "bear-abcdef")
	if err != nil || len(ch.Allow) != 0 || !slices.Equal(ch.Exclude, []string{"big"}) {
		t.Fatalf("%+v %v", ch, err)
	}
}

// aTree answers with an archive of one file.
func aTree(w http.ResponseWriter) {
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "dist/a", Typeflag: tar.TypeReg, Mode: 0o644, Size: 1})
	_, _ = io.WriteString(tw, "x")
	_ = tw.Close()
	_ = gz.Close()
}

func TestCollectedFilesAreNoPartOfTheProject(t *testing.T) {
	t.Chdir(t.TempDir())
	pull := func(id, out string) {
		c := fakeServer(t, func(w http.ResponseWriter, r *http.Request) { aTree(w) })
		defer c.Close()
		if err := Pull(t.Context(), c, id, []string{"dist"}, out, 0); err != nil {
			t.Fatal(err)
		}
	}
	mark := filepath.Join("berth-out", ".gitignore")
	pull("bear-abcdef", "./berth-out/bear-abcdef")
	if b, err := os.ReadFile(mark); err != nil || string(b) != "*\n" {
		t.Fatalf("%q %v", b, err)
	}
	if err := os.Remove(mark); err != nil { // somebody wants them in Git
		t.Fatal(err)
	}
	if err := os.Mkdir("berth-out/mine", 0o755); err != nil {
		t.Fatal(err)
	}
	pull("bear-abcdeg", "")
	if _, err := os.Stat(mark); err == nil {
		t.Error("it is back")
	}
}
