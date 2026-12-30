package agent

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// eats is a box that takes a tree in, slowly if need be, or does not want it at all.
type eats struct {
	*fakeRT
	calls   chan string
	slow    time.Duration
	refuses bool
	fails   bool // emptying the box does not work
}

func (e eats) Exec(ctx context.Context, id string, s ExecSpec) (int, error) {
	e.calls <- s.Args[0]
	if e.fails && s.Args[0] == "box-clean" {
		return 1, nil
	}
	if e.refuses && s.Args[0] == "box-untar" {
		return 1, nil
	}
	if s.Stdin == nil {
		return 0, nil
	}
	time.Sleep(e.slow)
	if _, err := io.Copy(io.Discard, s.Stdin); err != nil {
		return 1, nil
	}
	return 0, nil
}

type turnTest struct {
	*treesTest
	rt  *eats
	url string
	c   *http.Client
}

// newTurnTest is a guest: one tree at a time. Its clients come over a real connection.
func newTurnTest(t *testing.T, patience, silence time.Duration) *turnTest {
	a, b := fillPatience, fillSilence
	fillPatience, fillSilence = patience, silence
	t.Cleanup(func() { fillPatience, fillSilence = a, b })
	s := &turnTest{treesTest: newTreesTest(t)}
	s.a.trees.fills = make(chan struct{}, 1)
	s.rt = &eats{fakeRT: s.treesTest.rt.fakeRT, calls: make(chan string, 100)}
	s.a.RT = s.rt
	ts := httptest.NewServer(s.a.Handler(true, nil))
	t.Cleanup(ts.Close)
	s.url, s.c = ts.URL, ts.Client()
	return s
}

func (s *turnTest) lay(box string, body io.Reader) chan string {
	out := make(chan string, 1)
	go func() {
		r, _ := http.NewRequestWithContext(s.t.Context(), "PUT", s.url+"/v1/box/"+box+"/pieces?clean=1&trees="+s.key, body)
		r.Host = "t"
		r.Header.Set(api.Header, "1")
		res, err := s.c.Do(r)
		if err != nil {
			out <- err.Error()
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		out <- res.Status + " " + string(b)
	}()
	return out
}

func noFiles() []byte {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	_, _ = z.Write(make([]byte, 1024)) // the end of an archive
	z.Close()
	return b.Bytes()
}

// holds sends a little and falls silent, with the only turn in hand.
func (s *turnTest) holds() (*io.PipeWriter, chan string) {
	s.t.Helper()
	pr, pw := io.Pipe()
	s.t.Cleanup(func() { pw.Close() })
	out := s.lay(s.ours, pr)
	_, _ = pw.Write(noFiles()[:5])
	s.full(1)
	return pw, out
}

func (s *turnTest) full(n int) {
	s.t.Helper()
	for range 400 {
		if len(s.a.trees.fills) == n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	s.t.Fatalf("%d make a tree", len(s.a.trees.fills))
}

func (s *turnTest) hears(c chan string, within time.Duration, want string) {
	s.t.Helper()
	select {
	case got := <-c:
		if !strings.Contains(got, want) {
			s.t.Errorf("%s instead of %s", got, want)
		}
	case <-time.After(within):
		s.t.Errorf("no answer in %s, want %s", within, want)
	}
}

// Who falls silent loses his turn, and the next one gets it.
func TestASilentClientLosesItsTurn(t *testing.T) {
	s := newTurnTest(t, 10*time.Second, 400*time.Millisecond)
	next := s.box(func(*api.BoxRequest) {})
	_, first := s.holds()
	second := s.lay(next, bytes.NewReader(noFiles()))
	s.hears(second, 5*time.Second, "200 OK")
	s.hears(first, 5*time.Second, "no data for 400ms")
	s.full(0)
}

// Who does not get his turn in time is sent the old way, and his box is as it was.
func TestNothingHappensToABoxWithoutATurn(t *testing.T) {
	s := newTurnTest(t, 300*time.Millisecond, time.Minute)
	next := s.box(func(*api.BoxRequest) {})
	pw, _ := s.holds()
	for _, want := range []string{"box-clean", "box-untar"} { // they come after the turn is taken
		select {
		case c := <-s.rt.calls:
			if c != want {
				t.Fatalf("%s instead of %s", c, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the first box is not asked for", want)
		}
	}
	s.hears(s.lay(next, bytes.NewReader(noFiles())), 5*time.Second, `"unsupported"`)
	select {
	case c := <-s.rt.calls:
		t.Error("the box had already to do", c)
	default:
	}
	pw.Close()
	s.full(0)
}

// A replacement of the agent waits neither for who is silent nor for who has no turn yet.
func TestATurnHoldsUpNoReplacement(t *testing.T) {
	s := newTurnTest(t, time.Minute, time.Minute)
	next := s.box(func(*api.BoxRequest) {})
	_, first := s.holds()
	second := s.lay(next, bytes.NewReader(noFiles()))
	for range 400 {
		if s.a.gate.underWay() == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !s.a.gate.close(swapPatience, swapLimit) {
		t.Error("the agent never came to rest")
	}
	s.a.gate.open()
	s.hears(first, time.Second, "no data for 3s")
	s.hears(second, time.Second, `"again"`)
}

// The time that the box or our disk takes is no silence of the client.
func TestASlowBoxIsNoSilence(t *testing.T) {
	s := newTurnTest(t, time.Minute, 200*time.Millisecond)
	s.rt.slow = time.Second
	var b bytes.Buffer
	z, _ := gzip.NewWriterLevel(&b, gzip.NoCompression)
	w := tar.NewWriter(z)
	_ = w.WriteHeader(&tar.Header{Name: "big", Mode: 0o644, Size: 4 << 20}) // it does not fit anywhere on the way
	_, _ = w.Write(make([]byte, 4<<20))
	w.Close()
	z.Close()
	s.hears(s.lay(s.ours, &b), 10*time.Second, "200 OK")
}

// A box that ends the unpacking gives the turn back, though the client does not send on.
func TestABoxThatRefusesGivesTheTurnBack(t *testing.T) {
	s := newTurnTest(t, time.Minute, time.Minute)
	s.rt.refuses = true
	pr, pw := io.Pipe()
	defer pw.Close()
	out := s.lay(s.ours, pr)
	_, _ = pw.Write(noFiles()[:5])
	s.hears(out, 5*time.Second, "exit 1")
	s.full(0)
	s.rt.fails = true
	s.hears(s.lay(s.ours, bytes.NewReader(noFiles())), 5*time.Second, "cannot empty")
	s.full(0)
}
