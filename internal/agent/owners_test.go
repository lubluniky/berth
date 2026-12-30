package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Two machines of one owner and one of another. The tasks here come from desk.
var twoOwners = []Peer{{"desk", "n1", "one@x"}, {"laptop", "n2", "one@x"}, {"theirs", "n3", "two@x"}}

// town is a server with one thing of desk of each kind, and one box of theirs.
type town struct {
	*home
	box     string // a kept box with a command that runs and box.2 that waits
	kept    string // a result that nobody has fetched
	old     string // a command of which only the end is known
	stopped string // a box that was removed for want of memory
	req     string // a request that waits for room
	their   string // the kept box of the other owner
}

func inTown(t *testing.T, peers []Peer, f func(h *town)) {
	atHome(t, func(h *home) {
		h.Cfg.Peers = peers
		if err := h.KeepTrees(filepath.Join(h.yard.TempDir(), "trees")); err != nil {
			h.yard.Fatal(err)
		}
		w := &town{home: h, req: "4d6f7265206f6e65"}
		w.kept = h.task("kept 1s", "dist")
		w.old = h.task("old 1s")
		time.Sleep(5 * time.Second)
		h.Drop(w.old, "mac", "ok", "")
		time.Sleep(10 * time.Minute) // nobody asks for the first one
		if h.has(w.kept) || h.Agent.kept.get(w.kept) == nil || h.Agent.kept.get(w.old) != nil {
			h.yard.Fatal("the results are not as this test needs them")
		}
		h.Agent.mu.Lock()
		delete(h.logs, w.old)
		h.Agent.mu.Unlock()
		gone := late("gone", 1)
		w.stopped = h.box(gone)
		h.Close(w.stopped, "evicted", api.MemoryStop+". Requested 1 MB")
		r := late("box", 1)
		r.Keep, r.HoldS, r.Project, r.Command, r.Agent = true, 7200, "secret-project", "secret-command", "secret-agent"
		w.box = h.box(r)
		for i, c := range []string{"one 50m", "two 50m"} {
			if code, m := w.as("desk", "mac", "POST", "/v1/box/"+w.box+"/exec", map[string]any{"request_id": c, "command": c, "queue": true, "wait_s": 3600, "survive": true, "timeout_s": 7200}); code != 200 {
				h.yard.Fatal(i, code, m)
			}
		}
		time.Sleep(time.Second)
		their, f1 := h.Reserve("theirs", func() api.BoxRequest {
			r := late("their", 1)
			r.Keep, r.HoldS = true, 7200
			return r
		}())
		if f1 != nil {
			h.yard.Fatal(f1)
		}
		w.their = their.ID
		time.Sleep(time.Second)
		q := req(w.req, 4, 1024)
		q.Project, q.Command = "secret-project", "secret-command"
		if _, f := h.Reserve("desk", q); f == nil || f.Code != "full" {
			h.yard.Fatal("it does not wait: ", f)
		}
		f(w)
	})
}

// as sends a request from a machine on the list, or from root on the server.
func (w *town) as(who, holder, method, path string, in any) (int, string) {
	w.yard.Helper()
	var body []byte
	switch v := in.(type) {
	case nil:
	case string:
		body = []byte(v)
	default:
		body, _ = json.Marshal(v)
	}
	r := httptest.NewRequest(method, "http://t"+path, bytes.NewReader(body))
	r.Host = "t"
	r.Header.Set(api.Header, "1")
	if holder != "" {
		r.Header.Set(api.HolderHeader, holder)
	}
	h := w.Handler(true, nil)
	if who != "root" {
		h = w.Handler(false, fakeID{r.RemoteAddr: who})
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec.Code, rec.Body.String()
}

// state is all that a request could have changed.
func (w *town) state() string {
	w.Agent.mu.Lock()
	defer w.Agent.mu.Unlock()
	var s []string
	for id, b := range w.boxes {
		one := fmt.Sprintf("box %s closing=%v left=%s hold=%s choice=%v execs=%d acked=%v holders=%v", id, b.closing, b.expires.Sub(w.Now()).Round(time.Second), b.hold, b.choice, b.execs, b.acked, b.holders)
		for _, e := range append(slices.Clone(b.queue), b.cur, b.prep) {
			if e != nil {
				one += fmt.Sprintf(" %s front=%v stop=%s alone=%v left=%s", e.id, e.front, e.stop, e.alone.IsZero(), e.expires.Sub(w.Now()).Round(time.Second))
			}
		}
		s = append(s, one)
	}
	for id, q := range w.waiters {
		s = append(s, fmt.Sprint("waits ", id, q.front, q.ask.Urgent))
	}
	if r := w.Agent.kept.get(w.kept); r != nil {
		s = append(s, fmt.Sprint("kept ", r.ID, r.Holder, r.got))
	}
	for m := range w.persist.Macs {
		s = append(s, "mac "+m)
	}
	s = append(s, fmt.Sprint("drain ", w.persist.Drain, w.persist.OnlyFor))
	slices.Sort(s)
	return strings.Join(s, "\n")
}

type attempt struct{ pattern, holder, path, body string }

const oneHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa 5\n"

// attempts has at least one request for each route that names something. BOX, NEXT, KEPT, OLD,
// STOPPED and REQ are things of desk, THEIRS is the box of the one who tries.
var attempts = []attempt{
	{"DELETE /v1/wait/{req}", "", "/v1/wait/REQ", ""},
	{"GET /v1/box/{id}", "", "/v1/box/BOX", ""},
	{"GET /v1/box/{id}", "", "/v1/box/STOPPED", ""},
	{"DELETE /v1/box/{id}", "", "/v1/box/BOX", ""},
	{"DELETE /v1/box/{id}", "", "/v1/box/BOX?done=1", ""},
	{"DELETE /v1/box/{id}", "mac", "/v1/box/KEPT?done=1", ""},
	{"POST /v1/box/{id}/renew", "", "/v1/box/BOX/renew", ""},
	{"POST /v1/box/{id}/renew", "mac", "/v1/box/BOX/renew?exec=BOX&hold=9000", ""},
	{"POST /v1/box/{id}/leave", "mac", "/v1/box/BOX/leave?exec=NEXT", ""},
	{"POST /v1/box/{id}/leave", "", "/v1/box/THEIRS/leave?exec=KEPT", ""},
	{"POST /v1/box/{id}/exclude", "", "/v1/box/BOX/exclude", `["x"]`},
	{"PUT /v1/box/{id}/tree", "", "/v1/box/BOX/tree?clean=1", "x"},
	{"GET /v1/box/{id}/tree", "", "/v1/box/BOX/tree?path=dist", ""},
	{"POST /v1/box/{id}/pieces", "", "/v1/box/BOX/pieces", oneHash},
	{"PUT /v1/box/{id}/pieces", "", "/v1/box/BOX/pieces", "x"},
	{"PUT /v1/box/{id}/pieces", "", "/v1/box/BOX/pieces?trees=" + aKey, "x"},
	{"POST /v1/box/{id}/exec", "", "/v1/box/BOX/exec", `{"request_id":"n","command":"n 1s","queue":true,"wait_s":60}`},
	{"DELETE /v1/box/{id}/exec/{exec}", "", "/v1/box/BOX/exec/NEXT", ""},
	{"DELETE /v1/box/{id}/exec/{exec}", "", "/v1/box/THEIRS/exec/KEPT", ""},
	{asksPattern, "", "/v1/trees/ask?key=" + aKey + "&box=BOX", oneHash},
	{treesPattern, "", "/v1/trees?key=" + aKey + "&box=BOX", ""},
	{"POST /v1/fetch/{id}", "new", "/v1/fetch/KEPT", ""},
	{"POST /v1/fetch/{id}", "mac", "/v1/fetch/KEPT?mine=1", ""},
	{"POST /v1/fetch/{id}", "new", "/v1/fetch/BOX", ""},
	{"POST /v1/fetch/{id}", "new", "/v1/fetch/OLD", ""},
	{"GET /v1/kept/{id}/files", "", "/v1/kept/KEPT/files", ""},
	{"GET /v1/kept/{id}/files", "mac", "/v1/kept/KEPT/files", ""},
	{"DELETE /v1/kept/{id}", "mac", "/v1/kept/KEPT", ""},
	{"GET /v1/log/{id}", "", "/v1/log/BOX", ""},
	{"GET /v1/log/{id}", "", "/v1/log/KEPT?exact=1", ""},
	{"GET /v1/log/{id}", "", "/v1/log/OLD?exact=1", ""},
	{"GET /v1/procs/{id}", "", "/v1/procs/BOX", ""},
	{"POST /v1/front/{id}", "", "/v1/front/REQ", ""},
	{"POST /v1/front/{id}", "", "/v1/front/NEXT", ""},
}

const aKey = "abababababababababababababababab"

// outcome is what came of an attempt, with the names of this run taken out. With ghost it asks
// for things that nobody has.
func outcome(t *testing.T, peers []Peer, who string, a attempt, ghost bool) (s string) {
	inTown(t, peers, func(w *town) {
		names := []string{"NEXT", w.box + ".2", "BOX", w.box, "KEPT", w.kept, "OLD", w.old, "STOPPED", w.stopped, "REQ", w.req}
		used := slices.Clone(names)
		if ghost {
			used = []string{"NEXT", "t-000000.2", "BOX", "t-000000", "KEPT", "t-111111", "OLD", "t-222222", "STOPPED", "t-333333", "REQ", "0000000000000000"}
		}
		method, _, _ := strings.Cut(a.pattern, " ")
		path := strings.NewReplacer(append(used, "THEIRS", w.their)...).Replace(a.path)
		code, body := w.as(who, a.holder, method, path, a.body)
		if strings.HasPrefix(body, "\x1f\x8b") { // the times in it differ
			body = fmt.Sprint("an archive of ", unpacked(w.yard.T, []byte(body)))
		}
		body = regexp.MustCompile(`"(files_size|room)":\d+`).ReplaceAllString(body, "") // of an archive with other times, and of our disk
		time.Sleep(time.Second)
		var back []string
		for _, l := range [][]string{names, used} {
			for i := 0; i < len(l); i += 2 {
				back = append(back, l[i+1], l[i])
			}
		}
		back = append(back, w.their, "THEIRS")
		state := strings.Split(strings.NewReplacer(back...).Replace(w.state()), "\n")
		slices.Sort(state)
		s = fmt.Sprintf("%d %s\n%s", code, strings.NewReplacer(back...).Replace(body), strings.Join(state, "\n"))
	})
	return
}

func patterns(a *Agent) (l []string) {
	a.routes(false, func(p string, _ func(http.ResponseWriter, *http.Request) error) { l = append(l, p) })
	return
}

// A new route has to say what it touches, and needs a request here that shows it.
func TestEveryRouteSaysWhatItTouches(t *testing.T) {
	a, _, _ := setup(t, newRT())
	all := patterns(a)
	for _, p := range all {
		d := touches[p]
		if !d.declared() {
			t.Errorf("%s: say in touches what it touches", p)
		}
		if len(d.path)+len(d.query) > 0 && !slices.ContainsFunc(attempts, func(a attempt) bool { return a.pattern == p }) {
			t.Errorf("%s: no attempt shows that others are kept away", p)
		}
		for _, k := range d.path {
			if !strings.Contains(p, "{"+k+"}") {
				t.Errorf("%s has no %s", p, k)
			}
		}
		if n := strings.Count(p, "{"); !d.whole && n != len(d.path) {
			t.Errorf("%s has %d names in its path and declares %d", p, n, len(d.path))
		}
	}
	for p := range touches {
		if !slices.Contains(all, p) {
			t.Errorf("%s is no route any more", p)
		}
	}
}

func TestARouteThatSaysNothingIsClosed(t *testing.T) {
	const p = "GET /v1/procs/{id}"
	was := touches[p]
	defer func() { touches[p] = was }()
	delete(touches, p)
	for _, peers := range [][]Peer{nil, twoOwners[:2], twoOwners} {
		inTown(t, peers, func(w *town) {
			if code, body := w.as("desk", "", "GET", "/v1/procs/"+w.box, nil); code != http.StatusForbidden {
				w.yard.Errorf("a machine: %d %s", code, body)
			}
			if code, body := w.as("root", "", "GET", "/v1/procs/"+w.box, nil); code != http.StatusOK {
				w.yard.Errorf("root: %d %s", code, body)
			}
		})
	}
}

// strangers looks at one attempt from all sides and says what is wrong.
func strangers(t *testing.T, a attempt) (wrong []string) {
	root := outcome(t, twoOwners, "root", a, false)
	if root == outcome(t, twoOwners, "root", a, true) {
		wrong = append(wrong, "this shows nothing: root gets the same without the thing")
	}
	theirs, ghost := outcome(t, twoOwners, "theirs", a, false), outcome(t, twoOwners, "theirs", a, true)
	if theirs != ghost {
		wrong = append(wrong, fmt.Sprintf("another owner gets\n%s\nand for what is not there\n%s", theirs, ghost))
	}
	// Two things are only for root to see here: whose name stands in a reason, and what was put
	// in the way of the box of the other owner.
	if !strings.Contains(a.path, "THEIRS") {
		if laptop := outcome(t, twoOwners, "laptop", a, false); laptop != root {
			wrong = append(wrong, fmt.Sprintf("the second machine of the owner gets\n%s\nand root\n%s", laptop, root))
		}
	}
	return
}

func TestWhatOthersMayTouch(t *testing.T) {
	for _, a := range attempts {
		t.Run(strings.ReplaceAll(a.pattern+" "+a.path+" "+a.holder, "/", "|"), func(t *testing.T) {
			for _, s := range strangers(t, a) {
				t.Error(s)
			}
		})
	}
}

// With one owner, or an empty list, every machine does what root does.
func TestOneOwnerIsAsBefore(t *testing.T) {
	for _, a := range attempts {
		t.Run(strings.ReplaceAll(a.pattern+" "+a.path+" "+a.holder, "/", "|"), func(t *testing.T) {
			root := outcome(t, nil, "root", a, false)
			for _, peers := range [][]Peer{nil, {{"desk", "n1", "one@x"}, {"theirs", "n3", "one@x"}}} {
				if got := outcome(t, peers, "theirs", a, false); got != root {
					t.Errorf("%d machines on the list: %s\ninstead of\n%s", len(peers), got, root)
				}
			}
		})
	}
}

// The check of the check: without the word about a route its attempts have to fail.
func TestWithoutItsWordARouteIsOpen(t *testing.T) {
	for p, was := range touches {
		if len(was.path)+len(was.query) == 0 {
			continue
		}
		t.Run(strings.ReplaceAll(p, "/", "|"), func(t *testing.T) {
			touches[p] = touch{open: "a mutant"}
			defer func() { touches[p] = was }()
			for _, a := range attempts {
				if a.pattern == p && len(strangers(t, a)) == 0 {
					t.Errorf("%s does not notice", a.path)
				}
			}
		})
	}
}

// What the handler gets to see: one name of somebody else does not hide behind another.
func TestEachNameInARequestIsLookedAt(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		for _, c := range []struct {
			pattern, path string
			hidden, stays []string
		}{
			{treesPattern, "/v1/trees?key=" + aKey + "&box=" + w.their + "&request=" + w.req, []string{w.req}, []string{w.their}},
			{treesPattern, "/v1/trees?request=" + w.req, []string{w.req}, nil},
			{asksPattern, "/v1/trees/ask?box=" + w.box + "&request=mine&who=0123456789abcdef", []string{w.box}, []string{"mine", "0123456789abcdef"}},
			{asksPattern, "/v1/trees/ask?request=mine&request=" + w.req, []string{w.req}, []string{"mine"}},
			{"POST /v1/box/{id}/renew", "/v1/box/x/renew?exec=" + w.box, []string{w.box}, nil},
		} {
			see := func(who string) string {
				r := httptest.NewRequest("POST", "http://t"+c.path, nil)
				r.Host = "t"
				r.Header.Set(api.Header, "1")
				got := ""
				w.door(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					_, r, f := w.fence(c.pattern, rw, r)
					if f != nil {
						w.yard.Error(f)
					}
					got = r.URL.String()
				}), false, fakeID{r.RemoteAddr: who}).ServeHTTP(httptest.NewRecorder(), r)
				return got
			}
			got := see("theirs")
			for _, s := range c.hidden {
				if strings.Contains(got, s) {
					w.yard.Errorf("%s still names %s", got, s)
				}
			}
			for _, s := range c.stays {
				if !strings.Contains(got, s) {
					w.yard.Errorf("%s has lost %s", got, s)
				}
			}
			if got := see("laptop"); !strings.HasSuffix(got, c.path) && !strings.Contains(c.path, w.their) {
				w.yard.Errorf("its owner: %s became %s", c.path, got)
			}
		}
	})
}

// Only root takes a server with several owners out of work or a machine off its list.
func TestTheWholeServerIsForRoot(t *testing.T) {
	for _, path := range []string{"POST /v1/drain?on=1", "POST /v1/drain?on=1&except=x", "DELETE /v1/client/gone"} {
		method, path, _ := strings.Cut(path, " ")
		for _, c := range []struct {
			who   string
			peers []Peer
			may   bool
		}{{"theirs", twoOwners, false}, {"laptop", twoOwners, false}, {"root", twoOwners, true}, {"laptop", twoOwners[:2], true}, {"laptop", nil, true}} {
			inTown(t, c.peers, func(w *town) {
				w.persist.Macs["gone"] = api.Machine{Name: "gone"}
				was := w.state()
				code, body := w.as(c.who, "", method, path, nil)
				if may := code == 200; may != c.may || (w.state() != was) != c.may {
					w.yard.Errorf("%s with %d on the list, %s %s: %d %s", c.who, len(c.peers), method, path, code, body)
				}
				if !c.may && (code != http.StatusForbidden || !strings.Contains(body, "berth server link t ssh")) {
					w.yard.Errorf("it does not say what to do: %d %s", code, body)
				}
			})
		}
	}
}

// The agent is replaced on the server only, whoever is on the list.
func TestNobodySwapsTheAgentFromAfar(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		for _, who := range []string{"theirs", "desk"} {
			if code, body := w.as(who, "", "POST", "/v1/swap?try=1&bin=/x", nil); code != http.StatusForbidden || !strings.Contains(body, "several owners") {
				w.yard.Errorf("%s: %d %s", who, code, body)
			}
		}
	})
}

// After somebody else has tried everything on a result, its owner fetches it as ever.
func TestAResultWaitsForItsOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		for _, holder := range []string{"", "theirs", "mac"} {
			for _, req := range []string{"POST /v1/fetch/ID", "POST /v1/fetch/ID?mine=1", "GET /v1/kept/ID/files", "DELETE /v1/kept/ID", "DELETE /v1/box/ID?done=1", "DELETE /v1/box/ID", "GET /v1/log/ID?exact=1"} {
				method, path, _ := strings.Cut(strings.ReplaceAll(req, "ID", w.kept), " ")
				if code, body := w.as("theirs", holder, method, path, nil); code == 200 || strings.Contains(body, "taken") {
					w.yard.Errorf("%s as %q: %d %s", req, holder, code, body)
				}
			}
		}
		for _, who := range []string{"desk", "laptop"} {
			code, body := w.as(who, "mac", "POST", "/v1/fetch/"+w.kept+"?mine=1", nil)
			var k api.Fetched
			_ = json.Unmarshal([]byte(body), &k)
			if code != 200 || !k.Files || k.Done == nil || k.Done.Result != "ok" {
				w.yard.Errorf("%s: %d %s", who, code, body)
			}
			code, body = w.as(who, "mac", "GET", "/v1/kept/"+w.kept+"/files", nil)
			if got := unpacked(w.yard.T, []byte(body)); code != 200 || !slices.Contains(got, "dist/app.js") {
				w.yard.Errorf("%s: %d %v", who, code, got)
			}
		}
	})
}

// Of a box in which nothing has ended yet no record tells whose it is, only the box itself. And
// that it has another holder by now is told to its owner alone.
func TestANewBoxIsOfItsOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		if code, body := w.as("desk", "", "DELETE", "/v1/box/"+w.box, nil); code != 200 {
			w.yard.Fatal(code, body)
		}
		time.Sleep(time.Minute)
		q := late("fresh", 1)
		q.Keep, q.HoldS = true, 7200
		b, f := w.Reserve("desk", q)
		if f != nil {
			w.yard.Fatal(f)
		}
		w.Agent.mu.Lock()
		w.boxes[b.ID].holders = map[string]string{"": "now"}
		w.Agent.mu.Unlock()
		for _, holder := range []string{"", "before", "now"} {
			was := w.state()
			for _, req := range []string{"GET /v1/box/ID", "DELETE /v1/box/ID", "POST /v1/box/ID/renew", "GET /v1/procs/ID"} {
				method, path, _ := strings.Cut(req, " ")
				code, body := w.as("theirs", holder, method, strings.ReplaceAll(path, "ID", b.ID), nil)
				no, nobody := w.as("theirs", holder, method, strings.ReplaceAll(path, "ID", "t-000000"), nil)
				if code != no || strings.ReplaceAll(body, b.ID, "t-000000") != nobody || code == 200 || w.state() != was {
					w.yard.Errorf("%s as %q: %d %s, and for no box %d %s", req, holder, code, body, no, nobody)
				}
			}
		}
		if code, body := w.as("laptop", "before", "GET", "/v1/box/"+b.ID, nil); code != http.StatusConflict {
			w.yard.Errorf("its owner does not hear who holds it: %d %s", code, body)
		}
		if code, body := w.as("laptop", "now", "GET", "/v1/box/"+b.ID, nil); code != 200 {
			w.yard.Errorf("its owner: %d %s", code, body)
		}
	})
}

// What is there without a sign of whose it is, or while nobody can look that up, is for root.
func TestWhatIsLeftWithoutAnOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		w.Agent.mu.Lock()
		w.logs["t-aaaaa1"] = &execLog{}
		w.Agent.mu.Unlock()
		w.guard.Lock()
		w.Agent.killed["t-aaaaa2"] = guardKill{w.Now(), "why"}
		w.guard.Unlock()
		theirs := caller{"theirs", w.loginOf("theirs"), false}
		look := func(when, id string, want bool) {
			if got := w.strange(theirs, id); got != want {
				w.yard.Errorf("%s, %s: %v instead of %v", when, id, got, want)
			}
		}
		look("a log", "t-aaaaa1", true)
		look("a reason", "t-aaaaa2", true)
		look("nothing", "t-aaaaa3", false)
		dir := w.book.dir
		w.book.dir = filepath.Join(w.yard.TempDir(), "file")
		if err := os.WriteFile(w.book.dir, nil, 0o600); err != nil {
			w.yard.Fatal(err)
		}
		look("no record to look at", "t-aaaaa3", true)
		w.book.dir = dir
	})
}

// Under the ID of a request that waits nobody else gets its place, nor takes it away.
func TestAPlaceInTheQueueIsNotForOthers(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		was := w.state()
		q := late(w.req, 1)
		if code, body := w.as("theirs", "", "POST", "/v1/box", q); code != http.StatusBadRequest || w.state() != was {
			w.yard.Errorf("%d %s", code, body)
		}
		if code, body := w.as("theirs", "", "POST", "/v1/box", late(w.box, 1)); code != http.StatusBadRequest {
			w.yard.Errorf("under the ID of a box: %d %s", code, body)
		}
		if code, body := w.as("theirs", "", "POST", "/v1/box", late("another", 1)); code != 200 {
			w.yard.Errorf("a request of their own: %d %s", code, body)
		}
		if code, body := w.as("desk", "", "POST", "/v1/box", q); code != 200 {
			w.yard.Errorf("its owner: %d %s", code, body)
		}
	})
}

// A machine that is not on the list any more has no owner that we know, and a name that is there
// under two owners tells nothing.
func TestAnOwnerThatNobodyKnows(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		w.Cfg.Peers = twoOwners[1:]
		for who, want := range map[string]int{"laptop": 404, "theirs": 404, "root": 200} {
			if code, body := w.as(who, "", "GET", "/v1/box/"+w.box, nil); code != want {
				w.yard.Errorf("%s: %d %s", who, code, body)
			}
		}
		w.Cfg.Peers = []Peer{{"desk", "n9", "one@x"}, {"desk", "n8", "two@x"}, {"laptop", "n2", "one@x"}, {"theirs", "n3", "two@x"}}
		for who, want := range map[string]int{"desk": 403, "laptop": 404, "theirs": 404, "root": 200} {
			if code, body := w.as(who, "", "GET", "/v1/box/"+w.box, nil); code != want {
				w.yard.Errorf("with one name for two, %s: %d %s", who, code, body)
			}
		}
	})
}

// ---- what is shown ----

func TestStatusForAnotherOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		for _, m := range []string{"desk", "laptop", "theirs"} {
			if code, body := w.as(m, "", "POST", "/v1/client", api.Machine{Node: "node-of-" + m, CPUUsed: 3}); code != 200 {
				w.yard.Fatal(body)
			}
		}
		see := func(who string) (s api.ServerStatus, text string) {
			code, body := w.as(who, "", "GET", "/v1/status?tracks=all", nil)
			if code != 200 || json.Unmarshal([]byte(body), &s) != nil {
				w.yard.Fatal(code, body)
			}
			return s, body
		}
		all, _ := see("root")
		if laptop, _ := see("laptop"); !reflect.DeepEqual(laptop.Boxes[0], all.Boxes[0]) || !reflect.DeepEqual(laptop.Queue, all.Queue) || !reflect.DeepEqual(laptop.History, all.History) || laptop.Boxes[1].Agent != somebody || len(laptop.Clients) != 2 {
			w.yard.Errorf("the owner does not see all of their own: %+v", laptop)
		}
		s, text := see("theirs")
		for _, word := range []string{"secret-", "desk", "laptop", w.box, w.kept, w.old, w.stopped, w.req, "one 50m", "two 50m", "same"} {
			if strings.Contains(text, word) {
				w.yard.Errorf("%q is in it: %s", word, text)
			}
		}
		if len(s.Boxes) != len(all.Boxes) || len(s.Queue) != len(all.Queue) || len(s.Queue) != 2 || len(s.Boxes) != 2 {
			w.yard.Fatalf("%d boxes and %d waiters instead of %d and %d", len(s.Boxes), len(s.Queue), len(all.Boxes), len(all.Queue))
		}
		for i, b := range s.Boxes {
			if r := all.Boxes[i]; b.CPU != r.CPU || b.MemMB != r.MemMB || b.State != r.State || b.StartedMS != r.StartedMS || !api.IDRe.MatchString(b.ID) || (b.ID == r.ID) != (r.ID == w.their) {
				w.yard.Errorf("%+v\ninstead of\n%+v", b, r)
			}
		}
		if s.Machine.CPUReserved != all.Machine.CPUReserved || s.Machine.MemReserved != all.Machine.MemReserved {
			w.yard.Error("the server looks less busy than it is")
		}
		if again, _ := see("theirs"); again.Boxes[0].ID != s.Boxes[0].ID || again.Queue[0].RequestID != s.Queue[0].RequestID {
			w.yard.Error("the names change from one look to the next")
		}
		for _, b := range s.Boxes {
			if b.ID != w.their {
				if code, _ := w.as("theirs", "", "GET", "/v1/log/"+b.ID, nil); code != 404 {
					w.yard.Errorf("the name leads somewhere: %d", code)
				}
			}
		}
		if len(s.Clients) != 1 || s.Clients[0].Name != "theirs" || len(s.History) != 0 {
			w.yard.Errorf("%v %v", s.Clients, s.History)
		}
	})
}

// When others are at their Macs is not for everybody, the load of the server is.
func TestTracksForAnotherOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		for who, want := range map[string]string{"theirs": "t theirs", "laptop": "t desk laptop", "root": "t desk laptop theirs"} {
			s := api.ServerStatus{Tracks: []api.Track{{Machine: "t"}, {Machine: "desk"}, {Machine: "laptop"}, {Machine: "theirs"}}}
			w.showTo(caller{who, w.loginOf(who), who == "root"}, &s)
			var got []string
			for _, r := range s.Tracks {
				got = append(got, r.Machine)
			}
			if strings.Join(got, " ") != want {
				w.yard.Errorf("%s sees %v instead of %s", who, got, want)
			}
		}
	})
}

// The room that is kept for a request of somebody else stays closed, without its ID.
func TestTheRoomIsKeptForSomebody(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		for _, c := range []struct {
			who  string
			same bool
		}{{"theirs", false}, {"laptop", true}} {
			s := api.ServerStatus{Machine: api.Machine{Free: &api.Free{KeptFor: w.req}}, Queue: []api.Waiter{{RequestID: w.req, Client: "desk"}}}
			w.showTo(caller{name: c.who, login: w.loginOf(c.who)}, &s)
			if k := s.Machine.Free.KeptFor; k == "" || (k == w.req) != c.same || k != s.Queue[0].RequestID {
				w.yard.Errorf("%s: %q", c.who, k)
			}
		}
	})
}

func TestRecordForAnotherOwner(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		time.Sleep(3 * time.Minute)
		w.as("desk", "", "DELETE", "/v1/wait/"+w.req, nil)
		if _, f := w.Reserve("theirs", req("their-request", 4, 1024)); f == nil {
			w.yard.Fatal("it does not wait")
		}
		w.Unwait("their-request")
		see := func(who string) (l []api.Record, text string) {
			code, body := w.as(who, "", "GET", "/v1/record?since=0", nil)
			if code != 200 {
				w.yard.Fatal(code, body)
			}
			for line := range strings.Lines(body) {
				var r api.Record
				if err := json.Unmarshal([]byte(line), &r); err != nil {
					w.yard.Fatal(line, err)
				}
				l = append(l, r)
			}
			return l, body
		}
		all, _ := see("root") // the box of theirs has gone too by now, for want of a client
		count := func(l []api.Record) (n map[string]int) {
			n = map[string]int{}
			for _, r := range l {
				n[r.Kind]++
			}
			return
		}
		laptop, _ := see("laptop")
		if want := count(all); count(laptop)[api.RecordDone] != want[api.RecordDone]-1 || count(laptop)[api.RecordLeft] != want[api.RecordLeft]-1 || want[api.RecordDone] < 3 {
			w.yard.Errorf("the owner: %v of %v", count(laptop), want)
		}
		l, text := see("theirs")
		for _, word := range []string{"secret-", "desk", "laptop", w.box, w.kept, w.old, w.stopped, w.req, "one 50m", "two 50m", `"same"`, `"pattern"`} {
			if strings.Contains(text, word) {
				w.yard.Errorf("%q is in it: %s", word, text)
			}
		}
		n, want := count(l), count(all)
		if n[api.RecordLoad] != want[api.RecordLoad] || n[api.RecordBox] != want[api.RecordBox] || n[api.RecordStart] != want[api.RecordStart] || n[api.RecordDone] != 1 || n[api.RecordLeft] != 1 {
			w.yard.Errorf("%v of %v", n, want)
		}
		load := slices.IndexFunc(l, func(r api.Record) bool { return r.Load != nil && len(r.Load.Boxes) == 2 })
		if load < 0 || !strings.Contains(text, w.their) {
			w.yard.Errorf("their own box is not in it: %s", text)
		}
	})
}

// Of each kind only the fields named here are seen. A new one has to be thought about.
func TestWhatIsSeenOfOthers(t *testing.T) {
	seen := func(v any) (l []string) {
		var walk func(v reflect.Value)
		walk = func(v reflect.Value) {
			for i := range v.NumField() {
				if f := v.Type().Field(i); f.Anonymous {
					walk(v.Field(i))
				} else if !v.Field(i).IsZero() {
					l = append(l, f.Name)
				}
			}
		}
		walk(reflect.ValueOf(v))
		slices.Sort(l)
		return
	}
	var fill func(v reflect.Value)
	fill = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Struct:
			for i := range v.NumField() {
				fill(v.Field(i))
			}
		case reflect.String:
			v.SetString("t-abcdef")
		case reflect.Bool:
			v.SetBool(true)
		case reflect.Int, reflect.Int64:
			v.SetInt(7)
		case reflect.Float64:
			v.SetFloat(7)
		case reflect.Slice:
			v.Set(reflect.MakeSlice(v.Type(), 1, 1))
			fill(v.Index(0))
		}
	}
	var b api.Box
	var q api.Waiter
	fill(reflect.ValueOf(&b).Elem())
	fill(reflect.ValueOf(&q).Elem())
	for _, c := range []struct {
		got  any
		want string
	}{
		{boxOfOthers(b), "Agent CPU CPUUsed CPUs Client CreatedMS DiskGB DiskUsedMB ExpiresMS Files ID IdleMS Keep Machine MemBookedMB MemFilesMB MemGrows MemLargestMB MemMB MemMaxMB MemUsedMB MemoryStep StartedMS State"},
		{waiterOfOthers(q), "Agent Box CPU Client Machines MemMB RequestID SinceMS"},
	} {
		if got := strings.Join(seen(c.got), " "); got != c.want {
			t.Errorf("%T: %s\ninstead of %s", c.got, got, c.want)
		}
	}
}

// The files of a request that waits are nobody else's business: under its name others get what a
// made-up one gets.
func TestARequestThatWaitsTakesNoFilesOfOthers(t *testing.T) {
	inTown(t, twoOwners, func(w *town) {
		for _, p := range []string{asksPattern, treesPattern} {
			method, path, _ := strings.Cut(p, " ")
			path += "?key=" + aKey + "&request="
			was := w.state()
			code, body := w.as("theirs", "", method, path+w.req, oneHash)
			no, nobody := w.as("theirs", "", method, path+"0000000000000000", oneHash)
			if code != http.StatusNotFound || code != no || strings.ReplaceAll(body, w.req, "0000000000000000") != nobody || w.state() != was {
				w.yard.Errorf("%s: %d %s, and for no request %d %s", p, code, body, no, nobody)
			}
			if code, body := w.as("desk", "", method, path+w.req, oneHash); code == http.StatusNotFound {
				w.yard.Errorf("%s: its owner %d %s", p, code, body)
			}
		}
	})
}

// A request that cannot come in now holds nothing back from others, neither cores nor the last
// place in the queue inside: one whose files are on their way, one that the server is out of work
// for, and one of another owner under the name that it is kept for.
func TestNothingIsHeldForWhoCannotComeIn(t *testing.T) {
	const cores, place = "cores are put by", "the last place is kept"
	hold := map[string]func(*Agent) bool{
		cores: func(a *Agent) bool { return len(a.claimsLocked(a.Now())) > 0 },
		place: func(a *Agent) bool {
			return a.lastPlaceLocked(a.Now(), a.Now().Add(time.Second), 2, 5, memoryRoom{mem: 20000, full: 20000, files: 20000, disk: 20000})
		},
	}
	for what, held := range hold {
		for name, c := range map[string]struct {
			who, agent   string
			coming, kept bool
			want         bool
		}{
			"it may come in":                 {who: "desk", agent: "bench-1", want: true},
			"the server is kept for it":      {who: "desk", agent: "bench-1", kept: true, want: true},
			"its files are on their way":     {who: "desk", agent: "bench-1", coming: true},
			"that too, and it is kept":       {who: "desk", agent: "bench-1", coming: true, kept: true},
			"it is kept for another name":    {who: "desk", agent: "other", kept: true},
			"it is kept for the other owner": {who: "theirs", agent: "bench-1", kept: true},
		} {
			t.Run(what+", "+name, func(t *testing.T) {
				s := newEarlyTest(t)
				s.a.Cfg.Peers = twoOwners
				if _, f := s.a.Reserve("desk", req("full", s.a.Cfg.CPU, 1024)); f != nil {
					t.Fatal(f)
				}
				q := req("r", 4, 1024)
				q.Agent, q.DiskGB, q.CacheKey, q.Coming = c.agent, 1, strings.Repeat("c", 32), c.coming
				if what == place {
					q.LateCores, q.CoresNow, q.Prefer = true, true, true
				}
				if _, f := s.a.Reserve(c.who, q); f == nil {
					t.Fatal("it got in")
				}
				if c.kept {
					if f := s.a.DrainFor("desk", "bench"); f != nil {
						t.Fatal(f)
					}
				}
				s.a.mu.Lock()
				defer s.a.mu.Unlock()
				s.a.physical = [][]int{{0, 1}, {2, 3}} // else nobody is chosen while no core is spare
				if s.a.waiters["r"] == nil {
					t.Fatal("it does not wait")
				}
				if got := held(s.a); got != c.want {
					t.Errorf("%s: %v", what, got)
				}
			})
		}
	}
}

// A request that waits brings its files to the shelf of its owner, and no other owner finds them.
func TestDovRequestThatWaits(t *testing.T) {
	s := newEarlyTest(t)
	s.a.Cfg.Peers = twoOwners
	if _, f := s.a.Reserve("desk", req("full", 8, 1024)); f != nil {
		t.Fatal(f)
	}
	no := false
	for id, who := range map[string]string{"4d6f7265206f6e65": "desk", "4d6f7265206f6e66": "theirs"} {
		q := req(id, 8, 1024)
		q.DiskGB, q.CacheKey, q.LateCores, q.Coming, q.Foreign = 1, strings.Repeat("c", 32), true, true, &no
		if _, f := s.a.Reserve(who, q); f == nil {
			t.Fatal(who, f)
		}
	}
	call := func(who, method, path, id, body string) string {
		s.tailscale, s.from = who, ""
		code, out := s.ask(t.Context(), method, path+"?request="+id+"&key="+s.key, strings.NewReader(body))
		t.Log(who, method, code, out)
		return out
	}
	const secret = "what only desk has"
	call("desk", "PUT", "/v1/trees", "4d6f7265206f6e65", poured(secret).String())
	if out := call("desk", "POST", "/v1/trees/ask", "4d6f7265206f6e65", line(secret)); !strings.Contains(out, `"1"`) {
		t.Fatal("the test itself: desk does not find its own", out)
	}
	if out := call("theirs", "POST", "/v1/trees/ask", "4d6f7265206f6e66", line(secret)); !strings.Contains(out, `"0"`) {
		t.Errorf("another owner finds it: %s", out)
	}
	if out := call("theirs", "POST", "/v1/trees/ask", "4d6f7265206f6e65", line(secret)); strings.Contains(out, `"have"`) {
		t.Errorf("another owner asks under the name of the request of desk: %s", out)
	}
}
