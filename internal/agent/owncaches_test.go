package agent

import (
	"encoding/json"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

// owned are the trees of trees_test.go on a server with this list, asked from its machines.
func owned(t *testing.T, peers []Peer) *treesTest {
	s := newTreesTest(t)
	s.a.Cfg.Peers = peers
	return s
}

// boxOf books a box the way a client does. Its key is that of the same project for everybody.
func (s *treesTest) boxOf(who string, foreign bool, cache string) string {
	s.t.Helper()
	s.n++
	q := late("of-"+who+strings.Repeat("x", s.n), 1)
	q.MemMB, q.CacheKey, q.Foreign = 512, cache, &foreign
	b, _ := json.Marshal(q)
	s.tailscale, s.from = who, ""
	if who == "root" {
		s.tailscale = ""
	}
	code, out := s.ask(s.t.Context(), "POST", "/v1/box", strings.NewReader(string(b)))
	var box api.Box
	if code != 200 || json.Unmarshal([]byte(out), &box) != nil {
		s.t.Fatal(code, out)
	}
	ready(s.t, s.a, box.ID)
	return box.ID
}

// files are all pieces in the store by their path in it.
func (s *treesTest) files() (l []string) {
	_ = filepath.WalkDir(s.dir, func(p string, d fs.DirEntry, _ error) error {
		if d != nil && d.Type().IsRegular() && len(d.Name()) == 64 {
			p, _ = filepath.Rel(s.dir, p)
			l = append(l, p)
		}
		return nil
	})
	return
}

func sumOf(c string) string { return strings.Fields(line(c))[0] }

// Whoever has the sum of a piece could otherwise get its contents from the server.
func TestPiecesAreOfOneOwner(t *testing.T) {
	const secret = "what only one of them has"
	for _, foreign := range []bool{false, true} {
		s := owned(t, twoOwners)
		desk, laptop, theirs := s.boxOf("desk", foreign, aKey), s.boxOf("laptop", foreign, aKey), s.boxOf("theirs", foreign, aKey)
		as := func(who string) { s.tailscale = who }
		as("desk")
		if code := s.take(desk, secret); code != 200 {
			t.Fatal(code)
		}
		for _, c := range []struct{ who, box, want string }{{"desk", desk, "1"}, {"laptop", laptop, "1"}, {"theirs", theirs, "0"}} {
			as(c.who)
			if got := s.have(c.box, secret); got != c.want {
				t.Errorf("foreign %v: %s hears %s instead of %s", foreign, c.who, got, c.want)
			}
		}
		// Their own copy lies beside it, and neither spoils the other.
		as("theirs")
		if code := s.take(theirs, secret); code != 200 || s.have(theirs, secret) != "1" || len(s.files()) != 2 {
			t.Errorf("foreign %v: %d, %v", foreign, code, s.files())
		}
	}
}

// Vouched code of all projects shares one shelf, but only of one owner.
func TestWhoVouchesDoesSoForThemselves(t *testing.T) {
	s := owned(t, twoOwners)
	one, other := s.boxOf("desk", false, aKey), s.boxOf("laptop", false, strings.Repeat("d", 32))
	s.tailscale = "desk"
	s.take(one, "a file")
	s.tailscale, s.key = "laptop", strings.Repeat("d", 32)
	if got := s.have(other, "a file"); got != "1" {
		t.Errorf("another project of the same owner: %s", got)
	}
	shelf := s.a.sharedShelf("desk")
	if !shelf.IsShared() || s.a.sharedShelf("theirs").IsShared() == false {
		t.Error("nobody can wait for a sender on it")
	}
}

// With one owner, whatever way a request comes, nothing on the disk is called anything else.
func TestOneOwnerKeepsItsPaths(t *testing.T) {
	for name, peers := range map[string][]Peer{"no list": nil, "one owner": twoOwners[:2]} {
		for _, who := range []string{"desk", "root"} {
			s := owned(t, peers)
			vouched, other := s.boxOf(who, false, aKey), s.boxOf(who, true, aKey)
			s.take(vouched, "shared")
			s.take(other, "of the project")
			a, b := sumOf("shared"), sumOf("of the project")
			want := []string{filepath.Join(a[:2], a), filepath.Join("shelf-"+s.key, b[:2], b)}
			if got := s.files(); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
				t.Errorf("%s, %s: %v instead of %v", name, who, got, want)
			}
			if got := slices.Collect(maps.Keys(s.a.persist.UIDs)); len(got) != 2 || !slices.Contains(got, aKey) || s.a.boxes[vouched].spec.CacheKey != aKey {
				t.Errorf("%s, %s: the caches are %v", name, who, got)
			}
		}
	}
}

// The package cache of a project is a directory with the name of its key.
func TestACacheIsOfOneOwner(t *testing.T) {
	s := owned(t, twoOwners)
	s.a.Cfg.CPU = 8
	of := func(who string) BoxSpec { return s.a.boxes[s.boxOf(who, false, aKey)].spec }
	desk, laptop, theirs, root := of("desk"), of("laptop"), of("theirs"), of("root")
	if desk.CacheKey != laptop.CacheKey || desk.UIDBase != laptop.UIDBase {
		t.Errorf("two machines of one owner: %s and %s", desk.CacheKey, laptop.CacheKey)
	}
	keys := map[string]bool{desk.CacheKey: true, theirs.CacheKey: true, root.CacheKey: true}
	if len(keys) != 3 || root.CacheKey != aKey || desk.UIDBase == theirs.UIDBase {
		t.Errorf("%v", keys)
	}
	for k := range keys {
		if !api.KeyRe.MatchString(k) {
			t.Errorf("%q is no key", k)
		}
	}
	// Through ssh a machine of the list finds the cache that it has over the tailnet.
	r := s.boxOf("root", false, "") // no cache: no key
	if s.a.boxes[r].spec.CacheKey != "" {
		t.Error("a box without a cache got one")
	}
	s.tailscale, s.from = "", "laptop"
	b, _ := json.Marshal(func() api.BoxRequest { q := late("through-ssh", 1); q.MemMB, q.CacheKey = 512, aKey; return q }())
	_, out := s.ask(t.Context(), "POST", "/v1/box", strings.NewReader(string(b)))
	var box api.Box
	_ = json.Unmarshal([]byte(out), &box)
	if got := s.a.boxes[box.ID]; got == nil || got.spec.CacheKey != desk.CacheKey {
		t.Errorf("through ssh: %s", out)
	}
}

// The older way: the agent takes pieces out of the cache that a request names.
func TestTheStoreInARequestIsOfOneOwner(t *testing.T) {
	const c = "in the cache of a project"
	s := owned(t, twoOwners)
	desk, laptop, theirs := s.boxOf("desk", false, ""), s.boxOf("laptop", false, ""), s.boxOf("theirs", false, "")
	sum := sumOf(c)
	at := filepath.Join(s.rt.CacheDir(s.a.ownKey("one@x", aKey)), ".berth", "files")
	if err := os.MkdirAll(at, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(at, sum), []byte(c), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct{ who, box, want string }{{"desk", desk, "1"}, {"laptop", laptop, "1"}, {"theirs", theirs, "0"}} {
		s.tailscale = x.who
		code, out := s.ask(t.Context(), "POST", "/v1/box/"+x.box+"/pieces?store="+aKey, strings.NewReader(sum+"\n"))
		var p api.Pieces
		if _ = json.Unmarshal([]byte(out), &p); code != 200 || p.Have != x.want {
			t.Errorf("%s: %d %s", x.who, code, out)
		}
	}
}

// Every value in a request that names a cache or a shelf is turned into the one of the owner.
func TestEachKeyInARequestIsTurned(t *testing.T) {
	s := owned(t, twoOwners)
	for _, c := range []struct{ pattern, path string }{
		{"GET /v1/status", "/v1/status?cache=KEY"}, {asksPattern, "/v1/trees/ask?key=KEY"}, {treesPattern, "/v1/trees?key=KEY"},
		{"POST /v1/box/{id}/pieces", "/v1/box/x/pieces?store=KEY"}, {"PUT /v1/box/{id}/pieces", "/v1/box/x/pieces?store=KEY"}, {"PUT /v1/box/{id}/pieces", "/v1/box/x/pieces?trees=KEY&store=KEY"},
	} {
		see := func(who, key string) (got string) {
			r, _ := http.NewRequest("POST", "http://t"+strings.ReplaceAll(c.path, "KEY", key), nil)
			r.Header.Set(api.Header, "1")
			s.a.door(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, r, f := s.a.fence(c.pattern, w, r)
				if f != nil {
					t.Error(f)
				}
				got = r.URL.RawQuery
			}), who == "root", fakeID{"": who}).ServeHTTP(nil, r)
			return
		}
		desk, laptop, theirs, root := see("desk", aKey), see("laptop", aKey), see("theirs", aKey), see("root", aKey)
		if desk != laptop || desk == theirs || strings.Contains(desk+theirs, aKey) || !strings.Contains(root, aKey) {
			t.Errorf("%s: %s, %s, %s, %s", c.path, desk, laptop, theirs, root)
		}
		if got := see("desk", "no-key"); !strings.Contains(got, "no-key") {
			t.Errorf("a bad key is for the handler to refuse: %s", got)
		}
	}
}

// What the runs of others needed neither shows nor decides anything.
func TestHintsComeFromOnesOwnRuns(t *testing.T) {
	a, _, _ := setup(t, newRT())
	a.Cfg.Peers = twoOwners
	d := api.Done{Client: "desk", Project: "p", Same: "s", Command: "make", Result: "ok", CPU: 8, MemMB: 8192, MemPeakMB: 600, CPUSeconds: 1, DurationMS: 1000}
	for range 6 {
		a.book.remember(&d)
	}
	q := req("x", 1, 8192)
	q.Project, q.Command = "p", "make"
	for _, c := range []struct {
		who  string
		says bool
	}{{"desk", true}, {"laptop", true}, {"theirs", false}, {"gone", false}} {
		d.Client = c.who
		if got := a.hintFor(&d, 8192); (got != "") != c.says {
			t.Errorf("%s: %q", c.who, got)
		}
		if got := a.pastOf(c.who, &q); (got < 8192) != c.says {
			t.Errorf("%s is booked with %d MB", c.who, got)
		}
		if got := predict(a.pastRunsOf(c.who), keysFor("s", "", "", "p"), 8192); (got != nil) != c.says {
			t.Errorf("%s: %v", c.who, got)
		}
		a.waiters["x"] = &waiter{Waiter: api.Waiter{RequestID: "x", Client: c.who}}
		if got := a.pastFor(&q); (got < 8192) != c.says {
			t.Errorf("%s waits for %d MB", c.who, got)
		}
	}
	b, _, _ := setup(t, newRT())
	b.Cfg.Peers = twoOwners[:2]
	for range 6 {
		b.book.remember(&d)
	}
	d.Client = "laptop"
	if got := b.hintFor(&d, 8192); got == "" {
		t.Error("with one owner everybody learns from everybody")
	}
}
