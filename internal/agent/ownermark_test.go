package agent

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// guessed is what anybody can work out about the name of a cache.
func guessed(login, what string) string {
	h := sha256.Sum256([]byte("berth owner\x00" + login + "\x00" + what))
	return hex.EncodeToString(h[:16])
}

// restarted is the agent after a restart, on the same directory and with this list.
func restarted(t *testing.T, dir string, peers []Peer) *Agent {
	t.Helper()
	cores := make([]int, 8)
	for i := range cores {
		cores[i] = i
	}
	a, err := New(&Config{Name: "t", Class: "primary", CPU: 8, MemMB: 16384, DiskGB: 200, Port: 7733, Peers: peers}, newRT(), &fakeHost{}, dir, t.TempDir(), cores)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.book.flush(true) })
	return a
}

func names(t *testing.T, dir string) (l []string) {
	t.Helper()
	d, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range d {
		if strings.HasPrefix(e.Name(), "owners") {
			l = append(l, e.Name())
		}
	}
	return
}

var onlyTheirs = []Peer{{"theirs", "n3", "two@x"}}

// closedToTheirs looks at everything of desk in the town: it is there for root and not for them.
func (w *town) closedToTheirs(when string) {
	w.yard.Helper()
	for _, p := range []string{"GET /v1/box/BOX", "GET /v1/procs/BOX", "GET /v1/log/BOX", "GET /v1/log/KEPT?exact=1", "GET /v1/log/OLD?exact=1", "GET /v1/kept/KEPT/files", "DELETE /v1/box/BOX", "DELETE /v1/kept/KEPT", "POST /v1/front/REQ", "POST /v1/fetch/KEPT"} {
		method, path, _ := strings.Cut(p, " ")
		path = strings.NewReplacer("BOX", w.box, "KEPT", w.kept, "OLD", w.old, "REQ", w.req).Replace(path)
		if code, body := w.as("theirs", "mac", method, path, nil); code != http.StatusNotFound {
			w.yard.Errorf("%s, %s: %d %.200s", when, p, code, body)
		}
	}
	for _, p := range []string{"/v1/record?since=0", "/v1/status"} {
		code, body := w.as("theirs", "", "GET", p, nil)
		if code != 200 || strings.Contains(body, "secret") || strings.Contains(body, w.kept) || strings.Contains(body, w.box) || strings.Contains(body, `"desk"`) {
			w.yard.Errorf("%s, %s: %d %.300s", when, p, code, body)
		}
		if _, body := w.as("root", "", "GET", p, nil); !strings.Contains(body, w.kept) {
			w.yard.Errorf("%s, %s: root does not see it either", when, p)
		}
	}
}

// When a machine is taken off the list, only root reaches what it has left, whoever stays.
func TestWhatIsLeftIsForRoot(t *testing.T) {
	for name, peers := range map[string][]Peer{"one owner stays": onlyTheirs, "two stay": {onlyTheirs[0], {"third", "n4", "three@x"}}} {
		inTown(t, twoOwners, func(w *town) {
			time.Sleep(2 * time.Minute) // the record is written by then
			w.Cfg.Peers = peers
			w.closedToTheirs(name)
			if code, body := w.as("theirs", "", "GET", "/v1/box/"+w.their, nil); code != 200 {
				w.yard.Errorf("%s: their own box: %d %s", name, code, body)
			}
		})
	}
}

// The same after a restart, when the agent has never seen the longer list itself. And if one
// owner has come in the place of another there was never a list with both.
func TestWhatIsLeftIsForRootAfterARestart(t *testing.T) {
	for name, before := range map[string][]Peer{"two owners before": twoOwners, "another one before": twoOwners[:2]} {
		inTown(t, before, func(w *town) {
			time.Sleep(2 * time.Minute)
			w.as("desk", "", "GET", "/v1/status", nil)
			defer w.killed(false).Shutdown("the test is over")
			w.Cfg.Peers = onlyTheirs
			time.Sleep(time.Minute)
			for _, p := range []string{"GET /v1/log/" + w.kept + "?exact=1", "GET /v1/kept/" + w.kept + "/files", "POST /v1/fetch/" + w.kept} {
				method, path, _ := strings.Cut(p, " ")
				if code, body := w.as("theirs", "new", method, path, nil); code != 404 {
					w.yard.Errorf("%s: %s %d %.200s", name, method, code, body)
				}
				if code, body := w.as("root", "mac", method, path, nil); code != 200 {
					w.yard.Errorf("%s: root: %s %d %.200s", name, method, code, body)
				}
			}
			for _, p := range []string{"/v1/record?since=0", "/v1/status"} {
				if _, body := w.as("theirs", "", "GET", p, nil); strings.Contains(body, "secret") || strings.Contains(body, w.kept) {
					w.yard.Errorf("%s: %s tells it", name, p)
				}
			}
		})
	}
}

// Our servers have had one owner from the beginning. There every name and every right is the
// same as in versions that knew no owners, also after a restart, and there is no secret.
func TestOneOwnerFromTheBeginning(t *testing.T) {
	for name, peers := range map[string][]Peer{"no list": nil, "one machine": twoOwners[:1], "two machines": twoOwners[:2]} {
		dir := t.TempDir()
		for _, when := range []string{"first start", "second start"} {
			a := restarted(t, dir, peers)
			if a.severalOwners() || a.ownKey("one@x", aKey) != aKey || !a.sameOwner("desk", "gone") || !a.sees(caller{"desk", "one@x", false}, "gone") {
				t.Errorf("%s, %s: there is a line between owners", name, when)
			}
			if err := a.KeepTrees(filepath.Join(dir, "trees")); err != nil {
				t.Fatal(err)
			}
			if got, want := fmt.Sprint(*a.sharedShelf("desk")), fmt.Sprint(*a.trees.store.Shared()); got != want {
				t.Errorf("%s, %s: another shelf", name, when)
			}
			if f := a.DrainFor("desk", "bench"); f != nil {
				t.Fatal(f)
			}
			a.mu.Lock()
			if a.closedTo("desk", "bench-1") || a.closedTo("gone", "bench") || !a.closedTo("desk", "other") || a.onlyForLocked() == nil {
				t.Errorf("%s, %s: drain --except is not as it was", name, when)
			}
			known := a.owners.only
			a.owners.only = reserved{} // with one owner it does not matter what is written down
			if a.closedTo("desk", "bench-1") {
				t.Errorf("%s, %s: it is closed without the file", name, when)
			}
			a.owners.only = known
			a.mu.Unlock()
			for who, want := range map[string]bool{"desk": true, "laptop": len(peers) != 1} {
				s := a.Status()
				a.showTo(caller{who, a.loginOf(who), false}, &s)
				if want && (s.Machine.OnlyFor == nil || s.Machine.OnlyFor.Agent != "bench") {
					t.Errorf("%s, %s: %s does not see for whom", name, when, who)
				}
			}
			want := []string{ownersFile, onlyFile}
			if peers == nil {
				want = nil
			}
			if got := names(t, dir); !slices.Equal(got, want) {
				t.Errorf("%s, %s, kept: the files are %v instead of %v", name, when, got, want)
			}
			a.keyIsRaw(t, name+", "+when)
			if peers != nil {
				want = want[:1]
			}
			if got := names(t, dir); !slices.Equal(got, want) {
				t.Errorf("%s, %s: the files are %v instead of %v", name, when, got, want)
			}
		}
	}
}

// keyIsRaw books a box over the network, as a client does.
func (a *Agent) keyIsRaw(t *testing.T, when string) {
	t.Helper()
	a.SetDrain(false)
	s := &treesTest{t: t, a: a}
	id := s.boxOf("desk", false, aKey)
	if got := a.boxes[id].spec.CacheKey; got != aKey || a.persist.UIDs[aKey] == 0 {
		t.Errorf("%s: the cache is %s", when, got)
	}
}

// What an older version reads has nothing new in it.
func TestOlderVersionsFindTheirState(t *testing.T) {
	dir := t.TempDir()
	a := restarted(t, dir, twoOwners)
	if f := a.DrainFor("desk", "bench"); f != nil {
		t.Fatal(f)
	}
	a.ownKey("one@x", aKey)
	b, err := os.ReadFile(a.statePath())
	var got map[string]any
	if err != nil || json.Unmarshal(b, &got) != nil {
		t.Fatal(err)
	}
	for k := range got {
		if !slices.Contains([]string{"drain", "only_for", "uids", "macs"}, k) {
			t.Errorf("%q is new in the state", k)
		}
	}
	if got["only_for"] != "bench" {
		t.Errorf("%s", b)
	}
	if got, want := names(t, dir), []string{ownersFile, onlyFile, secretFile}; !slices.Equal(got, want) {
		t.Errorf("%v instead of %v", got, want)
	}
	for _, n := range names(t, dir) {
		if i, err := os.Stat(filepath.Join(dir, n)); err != nil || i.Mode() != 0o600 {
			t.Errorf("%s: %v %v", n, i.Mode(), err)
		}
	}
}

// ---- names of caches ----

func TestNobodyWorksOutTheNameOfACache(t *testing.T) {
	s := owned(t, onlyTheirs) // before desk comes
	planted := s.a.boxes[s.boxOf("theirs", false, guessed("one@x", aKey))].spec
	s.a.Cfg.Peers = twoOwners
	desk := s.boxOf("desk", false, aKey)
	if now := s.a.boxes[desk].spec; now.CacheKey == planted.CacheKey || now.UIDBase == planted.UIDBase {
		t.Error("desk gets the cache that theirs has filled before")
	}
	if s.take(desk, "secret") != 200 {
		t.Fatal("not taken")
	}
	s.a.Cfg.Peers = onlyTheirs // desk has left
	foreign, vouched := s.boxOf("theirs", true, ""), s.boxOf("theirs", false, aKey)
	for _, key := range []string{guessed("one@x", "all projects"), guessed("one@x", aKey), aKey, s.a.keyOf("one@x", aKey), s.a.keyOf("one@x", "all projects")} {
		s.key = key
		if a, b := s.have(foreign, "secret"), s.have(vouched, "secret"); a != "0" || b != "0" {
			t.Errorf("theirs finds a piece of desk: %q %q", a, b)
		}
		if got := s.a.boxes[s.boxOf("theirs", false, key)].spec.CacheKey; got == s.a.boxes[desk].spec.CacheKey {
			t.Error("theirs gets the cache of desk")
		}
	}
}

// The names stay over a restart and with the list, and each server has others.
func TestTheSecretStays(t *testing.T) {
	dir := t.TempDir()
	first := restarted(t, dir, twoOwners).ownKey("one@x", aKey)
	if !api.KeyRe.MatchString(first) || first == guessed("one@x", aKey) {
		t.Errorf("%q", first)
	}
	for _, peers := range [][]Peer{twoOwners, twoOwners[:2], twoOwners} {
		if got := restarted(t, dir, peers).ownKey("one@x", aKey); got != first {
			t.Errorf("%s instead of %s with %d machines", got, first, len(peers))
		}
	}
	if got := restarted(t, t.TempDir(), twoOwners).ownKey("one@x", aKey); got == first {
		t.Error("two servers have the same names")
	}
}

func TestTheSecretIsNowhereElse(t *testing.T) {
	var said bytes.Buffer
	log.SetOutput(&said)
	defer log.SetOutput(os.Stderr)
	inTown(t, twoOwners, func(w *town) {
		time.Sleep(2 * time.Minute)
		b, err := os.ReadFile(filepath.Join(w.Dir, secretFile))
		if err != nil {
			w.keyOf("one@x", aKey)
			b, err = os.ReadFile(filepath.Join(w.Dir, secretFile))
		}
		if err != nil || len(b) != secretSize {
			w.yard.Fatal(len(b), err)
		}
		j, _ := json.Marshal(string(b))
		j2, _ := json.Marshal(b)
		forms := []string{string(b), hex.EncodeToString(b), strings.Trim(string(j), `"`), strings.Trim(string(j2), `"`)}
		for _, p := range []string{"/v1/status?tracks=0", "/v1/record?since=0"} {
			_, body := w.as("root", "", "GET", p, nil)
			for _, f := range forms {
				if len(body) < 100 || strings.Contains(body, f) {
					w.yard.Errorf("%s has it", p)
				}
			}
		}
		for _, f := range forms {
			if strings.Contains(said.String(), f) {
				w.yard.Error("the log has it")
			}
		}
		w.Agent.mu.Lock()
		_ = w.saveLocked()
		w.Agent.mu.Unlock()
		_ = filepath.WalkDir(w.Dir, func(p string, d os.DirEntry, _ error) error {
			if d != nil && d.Type().IsRegular() && d.Name() != secretFile {
				got, _ := os.ReadFile(p)
				for _, f := range forms {
					if bytes.Contains(got, []byte(f)) {
						w.yard.Errorf("%s has it", d.Name())
					}
				}
			}
			return nil
		})
	})
}

// ---- files that say nothing ----

// spoil makes a file that is there and cannot be used, in every way.
var spoil = map[string]func(path string) error{
	"empty":        func(p string) error { return os.WriteFile(p, nil, 0o600) },
	"half":         func(p string) error { return os.WriteFile(p, []byte(`{"owners":["one@x"`), 0o600) },
	"nobody in it": func(p string) error { return os.WriteFile(p, []byte(`{"owners":[]}`), 0o600) },
	"null":         func(p string) error { return os.WriteFile(p, []byte(`null`), 0o600) },
	"no login":     func(p string) error { return os.WriteFile(p, []byte(`{"owners":[""]}`), 0o600) },
	"unreadable":   func(p string) error { return os.Mkdir(p, 0o700) },
}

// Whatever is wrong with the files, no answer, no file beside them and no line of the log has a
// login or the secret.
func TestNoLoginAndNoSecretIsSaid(t *testing.T) {
	var said bytes.Buffer
	log.SetOutput(&said)
	defer log.SetOutput(os.Stderr)
	where := ""
	var secret []byte
	look := func(what, text string) {
		t.Helper()
		for _, l := range []string{"one@x", "two@x", "three@x"} {
			if strings.Contains(text, l) {
				t.Errorf("%s: %s has the login %s", where, what, l)
			}
		}
		if len(secret) == 0 {
			t.Fatal("the test itself: no secret")
		}
		j, _ := json.Marshal(string(secret))
		for _, f := range []string{string(secret), hex.EncodeToString(secret), base64.StdEncoding.EncodeToString(secret), base64.RawURLEncoding.EncodeToString(secret), strings.Trim(string(j), `"`), fmt.Sprint(secret)} {
			if strings.Contains(text, f) {
				t.Errorf("%s: %s has the secret", where, what)
			}
		}
	}
	for name, f := range spoil {
		for _, file := range []string{ownersFile, secretFile, onlyFile} {
			where = file + " " + name
			dir := t.TempDir()
			if err := f(filepath.Join(dir, file)); err != nil {
				t.Fatal(err)
			}
			said.Reset()
			a := restarted(t, dir, twoOwners)
			a.keyOf("one@x", aKey)
			secret = a.owners.secret
			a.DrainFor("desk", "bench")
			a.Tick()
			for _, who := range []string{"theirs", "desk", "blank"} {
				for _, p := range []string{"GET /v1/status", "GET /v1/record?since=0", "POST /v1/drain?on=1&except=x", "GET /v1/box/t-aaaaaa", "POST /v1/swap", "DELETE /v1/client/desk", "PUT /v1/trees?box=t-aaaaaa&key=x", "POST /v1/box"} {
					method, path, _ := strings.Cut(p, " ")
					r := httptest.NewRequest(method, "http://t"+path, strings.NewReader(`{"request_id":"r","cache_key":"nope"}`))
					r.Host = "t"
					r.Header.Set(api.Header, "1")
					w := httptest.NewRecorder()
					a.Handler(false, fakeID{r.RemoteAddr: who}).ServeHTTP(w, r)
					look(who+" "+p, w.Body.String())
				}
			}
			a.book.flush(true)
			_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, _ error) error {
				if d != nil && d.Type().IsRegular() && !strings.HasPrefix(d.Name(), "owners") {
					b, _ := os.ReadFile(p)
					look(d.Name(), string(b))
				}
				return nil
			})
			look("the log", said.String())
			if name == "empty" && file == ownersFile && !strings.Contains(said.String(), "owners") {
				t.Error("it says nothing about a file that cannot be read")
			}
		}
	}
}

// Then the line between owners is there, and a server with one owner goes on working.
func TestOwnersThatCannotBeRead(t *testing.T) {
	for name, f := range spoil {
		dir := t.TempDir()
		path := filepath.Join(dir, ownersFile)
		if err := f(path); err != nil {
			t.Fatal(err)
		}
		was, _ := os.ReadFile(path)
		for range 2 {
			a := restarted(t, dir, twoOwners[:2])
			if !a.severalOwners() || a.sees(caller{"desk", "one@x", false}, "gone") || !a.sees(caller{"desk", "one@x", false}, "laptop") {
				t.Errorf("%s: it is open", name)
			}
			s := &treesTest{t: t, a: a}
			id := s.boxOf("desk", false, aKey)
			s.tailscale = "laptop"
			if code, body := s.ask(t.Context(), "GET", "/v1/box/"+id, nil); code != 200 {
				t.Errorf("%s: its own box: %d %s", name, code, body)
			}
			if got := a.boxes[id].spec.CacheKey; got == aKey || got == guessed("one@x", aKey) {
				t.Errorf("%s: the cache is %s", name, got)
			}
			a.Cfg.Peers = twoOwners // whoever comes now does not repair it by the way
			a.severalOwners()
			a.keepOwners()
		}
		if now, _ := os.ReadFile(path); !bytes.Equal(now, was) {
			t.Errorf("%s: it was written over with %s", name, now)
		}
	}
}

func TestASecretThatCannotBeRead(t *testing.T) {
	for name, f := range spoil {
		dir := t.TempDir()
		if err := f(filepath.Join(dir, secretFile)); err != nil {
			t.Fatal(err)
		}
		a := restarted(t, dir, twoOwners)
		one, two := a.ownKey("one@x", aKey), a.ownKey("two@x", aKey)
		if one == two || one == aKey || one == guessed("one@x", aKey) || one != a.ownKey("one@x", aKey) {
			t.Errorf("%s: %s %s", name, one, two)
		}
		for _, weak := range [][]byte{nil, make([]byte, secretSize), []byte(`{"owners":["one@x"`), []byte("null")} {
			b := &Agent{Cfg: a.Cfg, Dir: a.Dir}
			b.owners.read, b.owners.several, b.owners.secret = true, true, append([]byte{}, weak...)
			if b.keyOf("one@x", aKey) == one {
				t.Errorf("%s: it goes on with what is in the file", name)
			}
		}
		if name == "unreadable" {
			continue
		}
		if got := restarted(t, dir, twoOwners).ownKey("one@x", aKey); got != one {
			t.Errorf("%s: another name after a restart", name)
		}
	}
	dir := t.TempDir() // one owner from the beginning does not even look at it
	restarted(t, dir, twoOwners[:2])
	_ = os.Mkdir(filepath.Join(dir, secretFile), 0o700)
	if got := restarted(t, dir, twoOwners[:2]).ownKey("one@x", aKey); got != aKey {
		t.Error(got)
	}
}

// What could not be written is written as soon as it can be.
func TestOwnersAreWrittenLater(t *testing.T) {
	a, _, _ := setup(t, newRT())
	dir := a.Dir
	a.Dir = filepath.Join(dir, "not there yet")
	a.Cfg.Peers = twoOwners
	key := a.ownKey("one@x", aKey)
	if !a.severalOwners() {
		t.Error("it is open meanwhile")
	}
	a.Tick()
	if err := os.Mkdir(a.Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	a.Tick()
	if got := restarted(t, a.Dir, onlyTheirs); !got.severalOwners() || got.ownKey("one@x", aKey) != key {
		t.Error("it was forgotten")
	}
}

// Root may end it: without the file and the secret the list alone counts again. The file alone
// may have got lost.
func TestRootEndsTheLine(t *testing.T) {
	dir := t.TempDir()
	restarted(t, dir, twoOwners).ownKey("one@x", aKey)
	if !restarted(t, dir, onlyTheirs).severalOwners() {
		t.Fatal("it was not remembered")
	}
	if err := os.Remove(filepath.Join(dir, ownersFile)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if a := restarted(t, dir, onlyTheirs); !a.severalOwners() || a.sees(caller{"theirs", "two@x", false}, "desk") {
			t.Error("it is open when only the file is gone")
		}
	}
	if err := os.Remove(filepath.Join(dir, secretFile)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if a := restarted(t, dir, onlyTheirs); a.severalOwners() || a.ownKey("two@x", aKey) != aKey {
			t.Error("it is still there")
		}
	}
}

// ---- a server kept for one name ----

// Whoever is not its owner sees a server that is simply out of work, and finds it so under
// every name.
func TestAServerIsKeptForTheTasksOfOneOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		drain := func(who, from string) {
			r, _ := http.NewRequest("POST", "http://t/v1/drain?on=1"+who, nil)
			r.Host = "t"
			r.Header.Set(api.Header, "1")
			r.Header.Set(api.ClientHeader, from)
			rec := httptest.NewRecorder()
			w.Handler(true, nil).ServeHTTP(rec, r)
			if rec.Code != 200 {
				w.yard.Fatal(rec.Code, rec.Body)
			}
		}
		book := func(who, agent string) string {
			q := late("in-"+who+agent, 1)
			q.Agent = agent
			code, body := w.as(who, "", "POST", "/v1/box", q)
			if code == 200 {
				var b api.Box
				_ = json.Unmarshal([]byte(body), &b)
				w.Close(b.ID, "ok", "")
				return "in"
			}
			return body
		}
		seen := func(who string) (m api.Machine) {
			_, body := w.as(who, "", "GET", "/v1/status", nil)
			var s api.ServerStatus
			_ = json.Unmarshal([]byte(body), &s)
			if who == "theirs" && strings.Contains(body, "bench") {
				w.yard.Error("the name is in it")
			}
			return s.Machine
		}
		drain("", "desk")
		plain, refusal := seen("theirs"), book("theirs", "x")
		if plain.State != "draining" || !strings.Contains(refusal, "draining") {
			w.yard.Fatal(plain, refusal)
		}
		check := func(when string, open map[string]bool) {
			w.yard.Helper()
			for who, in := range open {
				for _, agent := range []string{"bench", "bench-1"} {
					if got := book(who, agent); (got == "in") != in || !in && got != refusal {
						w.yard.Errorf("%s, %s as %s: %s", when, who, agent, got)
					}
				}
				if got := book(who, "other"); got != refusal {
					w.yard.Errorf("%s, %s as another: %s", when, who, got)
				}
				if m := seen(who); (m.OnlyFor != nil) != in || in && m.Free.CPU == 0 && who != "root" {
					w.yard.Errorf("%s, %s sees %+v %+v", when, who, m.OnlyFor, m.Free)
				}
			}
			m := seen("theirs")
			if a, b := looks(m), looks(plain); a != b {
				w.yard.Errorf("%s: it does not look like a server that is out of work:\n%s\n%s", when, a, b)
			}
		}
		drain("&except=bench", "laptop")
		check("kept", map[string]bool{"desk": true, "laptop": true, "theirs": false})
		w.owners = owners{} // as after a restart
		check("after a restart", map[string]bool{"desk": true, "laptop": true, "theirs": false})
		for name, f := range spoil {
			p := filepath.Join(w.Dir, onlyFile)
			_ = os.RemoveAll(p)
			if err := f(p); err != nil {
				w.yard.Fatal(err)
			}
			w.owners = owners{}
			for _, who := range []string{"desk", "theirs"} {
				if got := book(who, "bench"); got != refusal {
					w.yard.Errorf("%s: %s: %s", name, who, got)
				}
			}
			_ = os.RemoveAll(p)
		}
		if got := book("root", "bench"); got != "in" {
			w.yard.Errorf("root: %s", got)
		}
		drain("&except=bench", "nobody") // from the server itself: nobody knows for whose tasks
		check("for nobody", map[string]bool{"desk": false, "theirs": false})
		drain("&except=other-bench", "desk")
		w.Agent.mu.Lock()
		w.persist.OnlyFor = "bench-2" // as an older version writes it
		w.Agent.mu.Unlock()
		if got := book("desk", "bench-2"); got != refusal {
			w.yard.Errorf("the owner of an earlier time counts: %s", got)
		}
	})
}

// DrainExcept is what an older version does: it does not write down for whose tasks.
func (a *Agent) DrainExcept(only string) *api.Fail {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.drainExceptLocked(only)
}

// bookedAs says over the network whether a task of this name gets in: 200 or 409.
func bookedAs(t *testing.T, a *Agent, who, agent string) int {
	t.Helper()
	q := req("r-"+who+agent, 1, 512)
	q.Agent = agent
	b, _ := json.Marshal(q)
	s := &treesTest{t: t, a: a, tailscale: who}
	code, out := s.ask(t.Context(), "POST", "/v1/box", bytes.NewReader(b))
	if code == 200 {
		var box api.Box
		if err := json.Unmarshal([]byte(out), &box); err != nil {
			t.Fatal(err)
		}
		ready(t, a, box.ID)
		a.Close(box.ID, "ok", "")
		gone(t, a, box.ID)
	}
	return code
}

// A server with one owner goes on working when the list of owners gets damaged, also while it is
// kept for one name: it was written down before for whom, whichever version kept it and
// whether that was said from a Mac or on the server itself.
func TestOneOwnerIsLetInWhenOwnersAreDamaged(t *testing.T) {
	whole := `{"owners":["one@x"]}`
	bad := map[string]func(string) error{"as it was": func(string) error { return nil }}
	for n, f := range spoil {
		bad[n] = f
	}
	for n := range len(whole) {
		bad[fmt.Sprintf("the first %d bytes", n)] = func(p string) error { return os.WriteFile(p, []byte(whole[:n]), 0o600) }
	}
	for how, keep := range map[string]func(dir string) *api.Fail{
		"from a Mac":         func(dir string) *api.Fail { return restarted(t, dir, twoOwners[:2]).DrainFor("desk", "bench") },
		"on the server":      func(dir string) *api.Fail { return restarted(t, dir, twoOwners[:2]).DrainFor("root", "bench") },
		"by a version older": func(dir string) *api.Fail { return restarted(t, dir, twoOwners[:2]).DrainExcept("bench") },
		"by one that knows no owners": func(dir string) *api.Fail {
			return api.Failf("", "%v", os.WriteFile(filepath.Join(dir, "state.json"), []byte(`{"drain":true,"only_for":"bench"}`), 0o600))
		},
	} {
		for name, f := range bad {
			dir := t.TempDir()
			if f := keep(dir); f != nil && f.Code != "" {
				t.Fatal(f)
			}
			restarted(t, dir, twoOwners[:2]) // this version has run at least once before the damage
			path := filepath.Join(dir, ownersFile)
			if got, _ := os.ReadFile(path); string(got) != whole {
				t.Fatalf("the test itself: %s", got)
			}
			if name != "as it was" {
				_ = os.Remove(path)
			}
			if err := f(path); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				a := restarted(t, dir, twoOwners[:2])
				if a.severalOwners() != (name != "as it was") {
					t.Fatalf("the test itself: %s", name)
				}
				for _, who := range []string{"desk", "laptop"} {
					if in, out := bookedAs(t, a, who, "bench-1"), bookedAs(t, a, who, "other"); in != 200 || out != 409 {
						t.Errorf("%s, %s, %s: bench-1 %d, other %d", how, name, who, in, out)
					}
					s := a.Status()
					a.showTo(caller{who, a.loginOf(who), false}, &s)
					if o := s.Machine.OnlyFor; o == nil || o.Agent != "bench" || s.Machine.Free.CPU == 0 {
						t.Errorf("%s, %s: %s does not see for whom: %+v", how, name, who, o)
					}
				}
				a.Cfg.Peers = twoOwners // the damaged list opens it for nobody else
				if name != "as it was" && bookedAs(t, a, "theirs", "bench-1") != 409 {
					t.Errorf("%s, %s: theirs gets in", how, name)
				}
			}
		}
	}
}

// The same over a restart, as the review of this found it.
func TestPriorExceptionOnRestart(t *testing.T) {
	for _, cut := range []bool{false, true} {
		dir := t.TempDir()
		cfg := &Config{Name: "t", Class: "primary", CPU: 2, MemMB: 16384, DiskGB: 200,
			Port: 7733, Peers: []Peer{{"desk", "n1", "one@x"}, {"laptop", "n2", "one@x"}}}
		start := func() *treesTest {
			a, err := New(cfg, newRT(), &fakeHost{}, dir, t.TempDir(), []int{0, 1})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { a.book.flush(true) })
			return &treesTest{t: t, a: a, tailscale: "desk"}
		}
		s := start()
		if code, out := s.ask(t.Context(), "POST", "/v1/drain?except=bench", nil); code != 200 {
			t.Fatal(code, out)
		}
		s.a.book.flush(true)
		if cut {
			if err := os.WriteFile(filepath.Join(dir, "owners"), nil, 0600); err != nil {
				t.Fatal(err)
			}
		}
		s = start()
		q := req("one", 1, 512)
		q.Agent = "bench-1"
		b, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		code, out := s.ask(t.Context(), "POST", "/v1/box", bytes.NewReader(b))
		t.Logf("empty=%t status=%d", cut, code)
		if code != 200 {
			t.Errorf("expected 200 after restart, got %d %s", code, out)
		}
		if code == 200 {
			var box api.Box
			if err := json.Unmarshal([]byte(out), &box); err != nil {
				t.Fatal(err)
			}
			ready(t, s.a, box.ID)
		}
	}
}

// Then only root ends it, and the refusal says how, without a name of anybody.
func TestTheRefusalSaysWhatToDo(t *testing.T) {
	dir := t.TempDir()
	restarted(t, dir, twoOwners[:2]).DrainFor("desk", "bench")
	if err := spoil["empty"](filepath.Join(dir, ownersFile)); err != nil {
		t.Fatal(err)
	}
	a := restarted(t, dir, twoOwners[:2])
	s := &treesTest{t: t, a: a, tailscale: "desk"}
	code, body := s.ask(t.Context(), "POST", "/v1/drain?on=0", nil)
	if code != 403 || strings.Contains(body, "@x") || strings.Contains(body, "several owners") {
		t.Errorf("%d %s", code, body)
	}
	for _, w := range []string{filepath.Join(dir, ownersFile), "remove " + ownersFile + " and " + secretFile, "systemctl stop berth", "berth server link t ssh"} {
		if !strings.Contains(body, w) {
			t.Errorf("%q is not in %s", w, body)
		}
	}
	a.ownKey("one@x", aKey)
	for _, n := range []string{ownersFile, secretFile} { // as it says
		if err := os.Remove(filepath.Join(dir, n)); err != nil {
			t.Fatal(err)
		}
	}
	s.a = restarted(t, dir, twoOwners[:2])
	if code, body := s.ask(t.Context(), "POST", "/v1/drain?on=0", nil); code != 200 || s.a.ownKey("one@x", aKey) != aKey {
		t.Errorf("after the repair: %d %s", code, body)
	}
}

// Where there has only been one owner there is no secret, whatever was done. So it is never
// taken for a server whose list of owners got lost.
func TestOneOwnerHasNoSecret(t *testing.T) {
	inTown(t, twoOwners[:2], func(w *town) {
		time.Sleep(2 * time.Minute)
		w.DrainFor("desk", "bench")
		w.SetDrain(false)
		if _, err := os.Lstat(filepath.Join(w.Dir, secretFile)); !os.IsNotExist(err) {
			w.yard.Errorf("there is one: %v", err)
		}
		if err := os.Remove(filepath.Join(w.Dir, ownersFile)); err != nil {
			w.yard.Fatal(err)
		}
		defer w.killed(false).Shutdown("the test is over")
		w.Cfg.Peers = twoOwners[:2]
		if w.severalOwners() || w.owners.broken || w.ownKey("one@x", aKey) != aKey {
			w.yard.Error("there is a line")
		}
		if got := names(w.yard.T, w.Dir); !slices.Equal(got, []string{ownersFile}) {
			w.yard.Errorf("%v", got)
		}
	})
}

// The agent may end at any moment. Between the two files of drain --except the server is not
// open to the one for whom it was kept under this name before.
func TestTheEndBetweenTheTwoFiles(t *testing.T) {
	was := ownersInPlace
	defer func() { ownersInPlace = was }()
	for _, before := range []string{"kept for desk", "not kept any more"} {
		dir, then := t.TempDir(), t.TempDir()
		a := restarted(t, dir, twoOwners)
		if f := a.DrainFor("desk", "bench"); f != nil {
			t.Fatal(f)
		}
		if before != "kept for desk" {
			a.SetDrain(false)
		}
		times := 0
		ownersInPlace = func(d string) error { // here it ends
			times++
			for _, n := range []string{"state.json", ownersFile, onlyFile} {
				b, err := os.ReadFile(filepath.Join(d, n))
				if err != nil {
					t.Fatal(err)
				}
				_ = os.WriteFile(filepath.Join(then, n), b, 0o600)
			}
			return was(d)
		}
		f := a.DrainFor("theirs", "bench")
		ownersInPlace = was
		if f != nil || times != 1 {
			t.Fatal(f, times)
		}
		b := restarted(t, then, twoOwners)
		if before == "kept for desk" {
			if bookedAs(t, b, "desk", "bench") != 409 {
				t.Error("open to the one before")
			}
		} else if b.persist.Drain {
			t.Error("it is kept before it is written down for whom")
		}
	}
	// the state alone, as an older version writes it, after the server was in work again
	dir := t.TempDir()
	a := restarted(t, dir, twoOwners)
	a.DrainFor("desk", "bench")
	a.SetDrain(false)
	a.DrainExcept("bench")
	if bookedAs(t, restarted(t, dir, twoOwners), "desk", "bench") != 409 {
		t.Error("the one before is remembered")
	}
}

// Where there were several owners an older version leaves it open for whom the server is kept.
// The only one who is still on the list need not be the one. Root may say it again.
func TestNobodyIsGuessedAmongSeveral(t *testing.T) {
	dir := t.TempDir()
	restarted(t, dir, twoOwners).DrainExcept("bench")
	a := restarted(t, dir, onlyTheirs)
	if bookedAs(t, a, "theirs", "bench") != 409 {
		t.Error("theirs is taken for the owner")
	}
	if f := a.DrainFor("root", "bench"); f != nil || bookedAs(t, a, "theirs", "bench") != 200 || bookedAs(t, a, "theirs", "other") != 409 {
		t.Error("said again on the server: ", f)
	}
}

// If it cannot be written down for whom, or that it is so, everything stays as it was.
func TestAServerIsNotKeptHalf(t *testing.T) {
	for name, broken := range map[string]string{"for whom": onlyFile, "the state": "state.json"} {
		dir := t.TempDir()
		a := restarted(t, dir, twoOwners)
		if f := a.DrainFor("desk", "bench"); f != nil {
			t.Fatal(f)
		}
		path := filepath.Join(dir, broken)
		b, _ := os.ReadFile(path)
		_ = os.Remove(path)
		_ = os.Mkdir(path, 0o700)
		if f := a.DrainFor("theirs", "bench"); f == nil || f.Code != "internal" {
			t.Errorf("%s: %v", name, f)
		}
		for _, n := range names(t, dir) {
			if strings.Contains(n, ".new-") {
				t.Errorf("%s: %s is left behind", name, n)
			}
		}
		_ = os.Remove(path)
		if broken == "state.json" {
			_ = os.WriteFile(path, b, 0o600)
		}
		a.Tick()
		for when, a := range map[string]*Agent{"now": a, "after a restart": restarted(t, dir, twoOwners)} {
			if desk, theirs := bookedAs(t, a, "desk", "bench"), bookedAs(t, a, "theirs", "bench"); desk != 200 || theirs != 409 {
				t.Errorf("%s, %s: desk %d, theirs %d", name, when, desk, theirs)
			}
		}
	}
	dir := t.TempDir() // with one owner it is kept all the same
	a := restarted(t, dir, twoOwners[:2])
	_ = os.Mkdir(filepath.Join(dir, onlyFile), 0o700)
	if f := a.DrainFor("desk", "bench"); f != nil || bookedAs(t, a, "laptop", "bench") != 200 || bookedAs(t, a, "laptop", "other") != 409 {
		t.Error("one owner: ", f)
	}
}

// A file whose new name is not surely on the disk is written again.
func TestOwnersAreWrittenAgainWhenTheDirectoryIsNotSynced(t *testing.T) {
	was := ownersInPlace
	defer func() { ownersInPlace = was }()
	ownersInPlace = func(string) error { return errors.New("no") }
	a := restarted(t, t.TempDir(), twoOwners)
	if a.owners.unsaved[ownersFile] == nil {
		t.Fatal("it counts as written")
	}
	ownersInPlace = was
	a.Tick()
	if len(a.owners.unsaved) != 0 {
		t.Error("it is not written again")
	}
}

// The files are read once: a server with a slow or broken disk still answers.
func TestOwnersAreReadOnce(t *testing.T) {
	dir := t.TempDir()
	a := restarted(t, dir, twoOwners[:2])
	path := filepath.Join(dir, ownersFile)
	_ = os.Remove(path)
	if err := syscall.Mkfifo(path, 0o600); err != nil { // whoever reads this waits for ever
		t.Fatal(err)
	}
	done := make(chan bool)
	go func() { done <- a.severalOwners() }()
	select {
	case several := <-done:
		if several {
			t.Error("there is a line")
		}
	case <-time.After(5 * time.Second):
		t.Error("it reads again")
	}
}

// looks is a machine in a status without what changes from one moment to the next.
func looks(m api.Machine) string {
	m.LastSeenMS, m.CPUUsed, m.MemUsedMB, m.DiskUsedGB, m.DiskStoreGB = 0, 0, 0, 0, 0
	b, _ := json.Marshal(m)
	return string(b)
}

// A box of somebody else under the same name is one of the others.
func TestOthersOnAServerThatIsKept(t *testing.T) {
	a := restarted(t, t.TempDir(), twoOwners)
	for i, who := range []string{"desk", "theirs"} {
		q := req("r"+who, 1, 512)
		q.Agent = "bench"
		b, f := a.Reserve(who, q)
		if f != nil {
			t.Fatal(i, f)
		}
		ready(t, a, b.ID)
	}
	if f := a.DrainFor("desk", "bench"); f != nil {
		t.Fatal(f)
	}
	if m := a.Status().Machine; m.OnlyFor == nil || m.OnlyFor.Others != 1 {
		t.Errorf("%+v", m.OnlyFor)
	}
}

// ---- the place in the queue ----

// The look at whose request it is and the booking are one step: between two somebody else could
// have come under the same ID.
func TestThePlaceIsLookedAtWithTheBooking(t *testing.T) {
	a := restarted(t, t.TempDir(), twoOwners)
	const id = "4d6f7265206f6e65"
	full, f := a.Reserve("desk", req("full", 8, 1024))
	if f != nil {
		t.Fatal(f)
	}
	if _, f := a.Reserve("desk", req(id, 8, 1024)); f == nil {
		t.Fatal("it does not wait")
	}
	a.Close(full.ID, "ok", "")
	gone(t, a, full.ID)
	if b, f := a.Reserve("theirs", req(id, 8, 1024)); f == nil || f.Code != "bad-request" {
		t.Errorf("theirs got its place: %v %v", b, f)
	}
	a.mu.Lock()
	if a.waiters[id] == nil {
		t.Error("it has left the queue")
	}
	a.mu.Unlock()
	if _, f := a.Reserve("laptop", req(id, 8, 1024)); f != nil { // the other machine of the owner
		t.Error(f)
	}
}

// Nobody has used a cache yet when the file about the owners goes: there is a sign all the same
// that there were two, and what the one has left stays closed to the other.
func TestTheSecretComesWithTheSecondOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		time.Sleep(time.Minute)
		if err := os.Remove(filepath.Join(w.Dir, ownersFile)); err != nil {
			w.yard.Fatal(err)
		}
		defer w.killed(false).Shutdown("the test is over")
		w.Cfg.Peers = twoOwners[2:]
		time.Sleep(time.Minute)
		if code, body := w.as("theirs", "new", "GET", "/v1/log/"+w.kept+"?exact=1", nil); code != 404 {
			w.yard.Errorf("the log of the other: %d %.90q", code, body)
		}
		if code, _ := w.as("root", "mac", "GET", "/v1/log/"+w.kept+"?exact=1", nil); code != 200 {
			w.yard.Errorf("the test itself: %d", code)
		}
	})
}
