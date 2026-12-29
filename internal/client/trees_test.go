package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// treeStore is the part of an agent that keeps trees, with ways to break it.
type treeStore struct {
	dir   string
	s     *tree.Store
	limit int64
	// cut breaks the connection of a sending after so many bytes; the numbers are used up.
	cut []int64
	// refuse answers instead of the agent. It gets "ask", "take" or "lay".
	refuse func(what string) *api.Fail
	change func(p *api.Pieces) // the answer to a question
	old    bool                // it knows nothing of waiting
	slow   time.Duration       // for each 64 KB that arrive
	half   func(box string)    // called once, when 6 MB have come from somebody
	took   []int64             // bytes of each sending
	who    string              // of the last one
	named  bool                // this one has a name
	asker  string              // which is this
	// cutAnswers is how many answers to questions break off.
	cutAnswers int
	failed     int
}

func (s *sendTest) keepsTrees(limit int64) *treeStore {
	s.t.Helper()
	old := pourPause
	pourPause = time.Millisecond
	s.t.Cleanup(func() { pourPause = old })
	k := &treeStore{dir: filepath.Join(s.t.TempDir(), "trees"), limit: limit}
	k.open(s.t)
	s.b.store = k
	return k
}

func (k *treeStore) open(t *testing.T) {
	t.Helper()
	var err error
	if k.s, err = tree.OpenStore(k.dir, k.limit); err != nil {
		t.Fatal(err)
	}
}

func (b *boxes) serveTrees(w http.ResponseWriter, r *http.Request) {
	k := b.store
	if k == nil {
		http.NotFound(w, r)
		return
	}
	what := "lay"
	if strings.HasPrefix(r.URL.Path, "/v1/trees") {
		if what = "take"; r.Method == "POST" {
			what = "ask"
		}
	}
	bad := func(f *api.Fail) { w.WriteHeader(500); _ = json.NewEncoder(w).Encode(f) }
	if k.refuse != nil {
		b.mu.Lock()
		k.asker = r.URL.Query().Get("who")
		k.named = k.asker != ""
		f := func() *api.Fail { defer b.mu.Unlock(); return k.refuse(what) }()
		if f != nil {
			bad(f)
			return
		}
	}
	key := r.URL.Query().Get("key") + r.URL.Query().Get("trees")
	shelf := k.s.Shared()
	if b.alone { // the agent knows that of the box
		shelf = k.s.Shelf(key)
	}
	n := &counted{r: r.Body}
	switch what {
	case "ask":
		var ask tree.Question
		if !k.old {
			s, _ := strconv.Atoi(r.URL.Query().Get("wait"))
			ask = tree.Question{Wait: time.Duration(s) * time.Second, Who: r.URL.Query().Get("who"), Box: r.URL.Query().Get("box"), From: "mac"}
		}
		got, err := shelf.Ask(r.Context(), n, ask)
		if err != nil {
			bad(api.Failf("internal", "%v", err))
			return
		}
		p := api.Pieces{Have: string(got.Have), Room: got.Room, By: got.By, Came: got.Came}
		if k.change != nil {
			k.change(&p)
		}
		if k.cutAnswers > 0 {
			k.cutAnswers--
			w.Header().Set("Content-Length", "5000")
			_, _ = io.WriteString(w, `{"have":"00`)
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		}
		_ = json.NewEncoder(w).Encode(p)
	case "take":
		from := shelf.Carry(r.URL.Query().Get("who"), n)
		defer from.Done()
		in := io.Reader(&slowly{from, k, b, r.URL.Query().Get("box"), 0})
		cut := int64(0)
		b.mu.Lock()
		if len(k.cut) > 0 {
			cut, k.cut = k.cut[0], k.cut[1:]
			in = io.LimitReader(in, cut)
		}
		b.mu.Unlock()
		err := from.Take(in)
		b.mu.Lock()
		k.took, k.who = append(k.took, n.n), r.URL.Query().Get("who")
		b.mu.Unlock()
		if errors.Is(err, tree.ErrTakenOver) {
			bad(api.Failf("taken-over", "%v", err))
			return
		}
		if cut > 0 {
			panic(http.ErrAbortHandler)
		}
		if err != nil {
			b.mu.Lock()
			k.failed++
			b.mu.Unlock()
			bad(api.Failf("internal", "%v", err))
			return
		}
		fmt.Fprint(w, "{}")
	case "lay":
		id := strings.Split(r.URL.Path, "/")[3]
		if r.URL.Query().Get("clean") == "1" {
			os.RemoveAll(b.work(id))
		}
		_ = os.MkdirAll(b.work(id), 0o755)
		pr, pw := io.Pipe()
		read := make(chan struct{})
		go func() { defer close(read); pw.CloseWithError(shelf.Fill(pw, n)) }()
		err := tree.Unpack(pr, b.work(id), tree.UnpackOptions{Symlinks: true})
		pr.Close()
		<-read // it counts
		b.mu.Lock()
		b.pushed = append(b.pushed, n.n)
		b.mu.Unlock()
		if err != nil {
			bad(api.Failf("internal", "%v", err))
			return
		}
		fmt.Fprint(w, "{}")
	}
}

type slowly struct {
	r   io.Reader
	k   *treeStore
	b   *boxes
	box string
	n   int
}

func (s *slowly) Read(p []byte) (int, error) {
	n, err := s.r.Read(p[:min(len(p), 64<<10)])
	time.Sleep(s.k.slow * time.Duration(n) / (64 << 10))
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	if s.n += n; s.n > 6<<20 && s.k.half != nil {
		s.k.half(s.box)
		s.k.half = nil
	}
	return n, err
}

// goes is how many sendings there were. The last one may still be on its way out.
func (s *sendTest) goes() int {
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	return len(s.b.store.took)
}

// travels is into with all that went to the store counted too.
func (s *sendTest) travels(id string, clean bool) int64 {
	s.t.Helper()
	s.b.mu.Lock()
	s.b.store.took = nil
	s.b.mu.Unlock()
	n := s.into(id, clean)
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	for _, m := range s.b.store.took {
		n += m
	}
	return n
}

func (s *sendTest) checkout(from string) string {
	s.t.Helper()
	to := filepath.Join(s.t.TempDir(), "other")
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		s.t.Fatal(err)
	}
	return to
}

const few = 64 << 10

// A tree travels once, wherever it is sent from and whatever image it is for.
func TestATreeTravelsOnce(t *testing.T) {
	s := newSendTest(t)
	s.keepsTrees(1 << 30)
	s.source()
	s.write("big.bin", big(9, 2<<20), 0o644)
	s.write("twice/a", big(5, 300<<10), 0o644)
	s.write("twice/b", big(5, 300<<10), 0o644)
	s.write("run.sh", "#!/bin/sh\n", 0o755)
	s.write("empty", "", 0o600)
	if err := os.Symlink("run.sh", filepath.Join(s.repo, "link")); err != nil {
		t.Fatal(err)
	}
	if n := s.travels("s-000001", false); n < 6<<20 || n > 13<<19 { // 6.3 MB without the twin
		t.Errorf("%d bytes when the server knows nothing", n)
	}
	if n := s.travels("s-000002", false); n > few {
		t.Errorf("%d bytes for the same tree", n)
	}
	first := s.repo
	s.repo = s.checkout(first)
	if n := s.travels("s-000003", false); n > few {
		t.Errorf("%d bytes from another directory without an origin", n)
	}
	s.write("src/03/f061.ts", big(77, 200<<10), 0o644)
	if n := s.travels("s-000003", true); n < 200<<10 || n > 600<<10 {
		t.Errorf("%d bytes for one changed file", n)
	}
	if _, err := os.Lstat(storeDir); err == nil {
		t.Error("the cache of the project was used too")
	}
}

// The code of others comes from a shelf of its project and goes nowhere else.
func TestShelvesOfOthersOnTheWay(t *testing.T) {
	s := newSendTest(t)
	s.keepsTrees(1 << 30)
	s.source()
	s.travels("s-000001", false)
	s.b.alone = true
	if n := s.travels("s-000002", false); n < 3<<20 {
		t.Errorf("a box without the cache got what everybody shares: %d bytes", n)
	}
	if n := s.travels("s-000003", false); n > few {
		t.Errorf("%d bytes for the same tree again", n)
	}
	s.repo = s.checkout(s.repo) // without an origin another directory is another project
	if n := s.travels("s-000004", false); n < 3<<20 {
		t.Errorf("a project got what lies on the shelf of another: %d bytes", n)
	}
}

// What has arrived before a sending is cut off is not sent again.
func TestASendingGoesOn(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.source()
	s.write("big.bin", big(9, 4<<20), 0o644)
	k.cut = []int64{5 << 20, 1 << 20}
	if n := s.travels("s-000001", false); n < 8<<20 || n > 10<<20 || s.goes() != 3 {
		t.Errorf("%d bytes in %d goes for a tree of 8 MB", n, s.goes())
	}
}

// A bad link is no reason to give up while each go brings something.
func TestASendingGoesOnForLong(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.source()
	for range pourTries + 2 {
		k.cut = append(k.cut, 500<<10)
	}
	if n := s.travels("s-000001", false); n > 6<<20 || s.goes() != pourTries+3 {
		t.Errorf("%d bytes in %d goes for a tree of 4 MB", n, s.goes())
	}
}

// push --clean takes away what is no longer in the tree, whichever way that travels.
func TestCleanEveryWay(t *testing.T) {
	for name, c := range map[string]struct {
		small bool
		spoil func(s *sendTest, k *treeStore)
	}{
		"by the store":           {false, func(*sendTest, *treeStore) {}},
		"too small to ask about": {true, func(*sendTest, *treeStore) {}},
		"no store": {false, func(_ *sendTest, k *treeStore) {
			k.refuse = func(string) *api.Fail { return api.Failf("unsupported", "no") }
		}},
		"an older agent": {false, func(s *sendTest, _ *treeStore) { s.b.store, s.b.old = nil, true }},
		"whole after a bad piece": {false, func(s *sendTest, k *treeStore) {
			s.into("s-000001", false)
			_ = filepath.WalkDir(k.dir, func(p string, d os.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					b, _ := os.ReadFile(p)
					b[0] ^= 1
					err = os.WriteFile(p, b, 0o600)
				}
				return err
			})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSendTest(t)
			k := s.keepsTrees(1 << 30)
			s.write("one", "1", 0o644)
			if !c.small {
				s.write("big.bin", big(1, 3<<19), 0o644)
			}
			c.spoil(s, k)
			_ = os.MkdirAll(s.b.work("s-000002"), 0o755)
			if err := os.WriteFile(filepath.Join(s.b.work("s-000002"), "stale"), nil, 0o644); err != nil {
				t.Fatal(err)
			}
			s.into("s-000002", true)
		})
	}
}

// A link that is gone for good ends it, and the caller looks for another server.
func TestALinkThatDoesNotComeBack(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.source()
	k.cut = []int64{10, 10, 10, 10, 10, 10, 10, 10, 10, 10}
	o := &RunOptions{Cwd: s.repo, Image: "base", Quiet: true}
	if err := o.prepare(&Config{}); err != nil {
		t.Fatal(err)
	}
	defer o.snapshot.Close()
	if err := o.send(context.Background(), s.c, "s-000001", false); !errors.Is(err, ErrLink) || s.goes() != pourTries+1 {
		t.Errorf("%v after %d goes", err, s.goes())
	}
}

// Whatever happens to the store, the tree arrives. into compares it.
func TestATreeArrivesWithoutTheStore(t *testing.T) {
	for name, c := range map[string]struct {
		limit    int64
		spoil    func(k *treeStore)
		min, max int64
	}{
		"no room at all":  {1 << 20, func(k *treeStore) { k.s, _ = tree.OpenStore(k.dir, 0) }, 3 << 20, 5 << 20},
		"room for a part": {2 << 20, func(*treeStore) {}, 3 << 20, 5 << 20},
		"it keeps no trees now": {1 << 30, func(k *treeStore) {
			k.refuse = func(string) *api.Fail { return api.Failf("unsupported", "no") }
		}, 3 << 20, 5 << 20},
		"turned off before the tree": {1 << 30, func(k *treeStore) {
			k.refuse = func(what string) *api.Fail {
				if what == "lay" {
					return api.Failf("unsupported", "no")
				}
				return nil
			}
		}, 6 << 20, 10 << 20},
		"the disk is full": {1 << 30, func(k *treeStore) {
			k.refuse = func(what string) *api.Fail {
				if what == "take" {
					return api.Failf("internal", "no space left on device")
				}
				return nil
			}
		}, 3 << 20, 9 << 20},
		"no word that it understands": {1 << 30, func(k *treeStore) {
			k.refuse = func(string) *api.Fail { return api.Failf("internal", "what?") }
		}, 3 << 20, 5 << 20},
		"an answer to half of the question": {1 << 30, func(k *treeStore) {
			k.change = func(p *api.Pieces) { p.Have = p.Have[:len(p.Have)/2] }
		}, 3 << 20, 5 << 20},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSendTest(t)
			k := s.keepsTrees(c.limit)
			s.source()
			c.spoil(k)
			if n := s.travels("s-000001", false); n < c.min || n > c.max {
				t.Errorf("%d bytes", n)
			}
			s.b.mu.Lock()
			defer s.b.mu.Unlock()
			if k.failed > 0 {
				t.Error("more was sent than there is room for")
			}
		})
	}
}

// A piece that went bad or got lost on the disk costs one whole tree and is then replaced.
func TestABadPieceIsReplaced(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.source()
	s.write("big.bin", big(9, 2<<20), 0o644)
	s.travels("s-000001", false)
	var all []string
	_ = filepath.WalkDir(k.dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			all = append(all, p)
		}
		return nil
	})
	for i, spoil := range []func(p string) error{
		func(p string) error {
			b, _ := os.ReadFile(p)
			b[len(b)/2] ^= 1
			return os.WriteFile(p, b, 0o600)
		},
		func(p string) error { return os.Truncate(p, 0) },
		os.Remove,
	} {
		if err := spoil(all[i*7]); err != nil {
			t.Fatal(err)
		}
		n := s.travels(fmt.Sprintf("s-00001%d", i), false)
		if i > 0 && n > 300<<10 {
			t.Errorf("%d: %d bytes for a piece that is short or gone", i, n)
		}
		if again := s.travels(fmt.Sprintf("s-00002%d", i), false); again > 300<<10 {
			t.Errorf("%d: %d bytes, and %d the next time", i, n, again)
		}
		if again := s.travels(fmt.Sprintf("s-00003%d", i), false); again > few {
			t.Errorf("%d: %d bytes the time after", i, again)
		}
	}
}

// A server that is being replaced sends us away before it has begun. One that takes its time is
// spoken of.
func TestATreeThatHasToWait(t *testing.T) {
	old := stillAfter
	stillAfter = 100 * time.Millisecond
	defer func() { stillAfter = old }()
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.source()
	n := 0
	k.refuse = func(what string) *api.Fail {
		if what != "lay" {
			return nil
		}
		if n++; n < 3 {
			return api.Failf("again", "it is just being replaced")
		}
		time.Sleep(400 * time.Millisecond)
		return nil
	}
	said := filepath.Join(t.TempDir(), "said")
	f, err := os.Create(said)
	if err != nil {
		t.Fatal(err)
	}
	o := &RunOptions{Cwd: s.repo, Image: "base"}
	if err := o.prepare(&Config{}); err != nil {
		t.Fatal(err)
	}
	defer o.snapshot.Close()
	was := os.Stderr
	os.Stderr = f
	err = o.send(t.Context(), s.c, "s-000001", false)
	os.Stderr = was
	f.Close()
	b, _ := os.ReadFile(said)
	if err != nil || n != 3 || strings.Count(string(b), "to lay out the tree") != 1 || strings.Contains(string(b), "whole tree") {
		t.Errorf("%v after %d: %s", err, n, b)
	}
}
