package agent

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// The machines on the list of a server may belong to several people. Each person has the say
// over what came from their own machines, whichever of them it was, and over nothing else.
// While all machines have one owner none of this makes a difference. Root on the server, who
// comes through the socket, may do everything.
//
// The one check is at the door, see fence: a request that names something of somebody else goes
// on as if that did not exist. So every answer, and every refusal that comes before it, is the
// one that a made-up ID gets.

// touch says what a request may name. Every route has to have one: without it only root gets in.
type touch struct {
	path  []string // values in the path, and
	query []string // in the query, that name a box, a command, a result or a request that waits
	// keys are values in the query that name the cache or the shelf of a project, see ownKey.
	keys []string
	// whole is for what concerns the whole server.
	whole bool
	// open says why a route names nothing, or what looks after it instead.
	open string
}

func (t touch) declared() bool {
	return len(t.path)+len(t.query) > 0 || t.whole || t.open != ""
}

var touches = map[string]touch{
	"GET /v1/status":                  {keys: []string{"cache"}, open: "hStatus shows what is somebody else's without its words, see showTo"},
	"GET /v1/record":                  {open: "hRecord does the same, see recordTo"},
	"POST /v1/client":                 {open: "a machine speaks about itself"},
	"POST /v1/box":                    {open: "a new box; the ID of the request is in the body, see admit"},
	"DELETE /v1/wait/{req}":           {path: []string{"req"}},
	"GET /v1/box/{id}":                {path: []string{"id"}},
	"DELETE /v1/box/{id}":             {path: []string{"id"}},
	"POST /v1/box/{id}/renew":         {path: []string{"id"}, query: []string{"exec"}},
	"POST /v1/box/{id}/leave":         {path: []string{"id"}, query: []string{"exec"}},
	"POST /v1/box/{id}/exclude":       {path: []string{"id"}},
	"PUT /v1/box/{id}/tree":           {path: []string{"id"}},
	"GET /v1/box/{id}/tree":           {path: []string{"id"}},
	"POST /v1/box/{id}/pieces":        {path: []string{"id"}, keys: []string{"store"}},
	"PUT /v1/box/{id}/pieces":         {path: []string{"id"}, keys: []string{"store", "trees"}},
	"POST /v1/box/{id}/exec":          {path: []string{"id"}},
	"DELETE /v1/box/{id}/exec/{exec}": {path: []string{"id", "exec"}},
	asksPattern:                       {query: []string{"box", "request"}, keys: []string{"key"}},
	treesPattern:                      {query: []string{"box", "request"}, keys: []string{"key"}},
	"POST /v1/fetch/{id}":             {path: []string{"id"}},
	"GET /v1/kept/{id}/files":         {path: []string{"id"}},
	"DELETE /v1/kept/{id}":            {path: []string{"id"}},
	"GET /v1/log/{id}":                {path: []string{"id"}},
	"GET /v1/procs/{id}":              {path: []string{"id"}},
	"POST /v1/front/{id}":             {path: []string{"id"}},
	"POST /v1/drain":                  {whole: true},
	"DELETE /v1/client/{name}":        {whole: true},
	swapPattern:                       {whole: true},
}

// caller is who asks. login is the owner of the machine, "" when the list does not say.
type caller struct {
	name, login string
	root        bool
}

func (a *Agent) callerOf(r *http.Request) caller {
	name, _ := r.Context().Value(peerKey).(string)
	local, _ := r.Context().Value(localKey).(bool)
	return caller{name, a.loginOf(name), local}
}

// loginOf is the owner of a machine, or "" if it is not on the list, or there under two owners.
func (a *Agent) loginOf(name string) (login string) {
	for _, p := range a.Cfg.Peers {
		if p.Name == name && p.Login != "" {
			if login != "" && login != p.Login {
				return ""
			}
			login = p.Login
		}
	}
	return
}

// sees says whether the caller has the say over what came from a machine. One that is not on
// the list any more has no owner that we know: only a machine of the same name stands for it.
func (a *Agent) sees(c caller, client string) bool {
	if c.root || !a.severalOwners() {
		return true
	}
	return c.login != "" && c.login == a.loginOf(client)
}

// strange says whether an ID stands for something that the caller has no say over. The same
// text may name several things, a request of one person and a box of another: each one counts.
// What is there without a sign of whose it is counts as somebody else's.
func (a *Agent) strange(c caller, id string) bool {
	box, _, _ := strings.Cut(id, ".")
	a.mu.Lock()
	b, w, l := a.boxes[box], a.waiters[id], a.logs[id]
	mine := b != nil && a.sees(c, b.peer)
	other := b != nil && !mine || w != nil && !a.sees(c, w.Client)
	a.mu.Unlock()
	if mine || other {
		return other
	}
	if k := a.kept.get(id); k != nil {
		return !a.sees(c, k.Done.Client)
	}
	d, err := a.findDone(box, func(d api.Done) bool { return d.ID == box || strings.HasPrefix(d.ID, box+".") })
	if d != nil {
		return !a.sees(c, d.Client)
	}
	return err != nil || l != nil || a.guarded(box) != ""
}

// fence is the check at the door. It gives the request as it may go on.
func (a *Agent) fence(pattern string, w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, *api.Fail) {
	c, t := a.callerOf(r), touches[pattern]
	switch {
	case !c.root && !t.declared():
		return w, r, api.Failf("denied", "only root on %s may do this", a.Cfg.Name)
	case !a.severalOwners():
		return w, r, nil
	case c.root: // the keys below are all that differs
	case c.login == "":
		return w, r, api.Failf("denied", "%s does not know whose machine %s is", a.Cfg.Name, c.name)
	case t.whole:
		return w, r, a.onlyRoot()
	}
	veil := &veiled{ResponseWriter: w}
	hide := func(id string) string {
		if id == "" || c.root || !a.strange(c, id) {
			return id
		}
		no := nobodys(id)
		veil.names = append(veil.names, inJSON(no), inJSON(id))
		return no
	}
	for _, k := range t.path {
		if v := r.PathValue(k); hide(v) != v {
			r.SetPathValue(k, veil.last())
		}
	}
	q := r.URL.Query()
	for _, k := range t.query {
		for i, v := range q[k] {
			q[k][i] = hide(v)
		}
	}
	for _, k := range t.keys {
		for i, v := range q[k] {
			q[k][i] = a.ownKey(c.login, v)
		}
	}
	u := *r.URL
	u.RawQuery = q.Encode()
	r = r.WithContext(r.Context()) // a copy: this URL is only ours
	r.URL = &u
	if len(veil.names) == 0 {
		return w, r, nil
	}
	return veil, r, nil
}

// nobodys is an ID that looks like this one and that nothing ever has: newID knows no i, l, o
// and u.
func nobodys(id string) string {
	if !api.IDRe.MatchString(id) {
		return rand.Text()
	}
	box, n, more := strings.Cut(id, ".")
	b := []byte(box)
	r := make([]byte, 6)
	_, _ = rand.Read(r)
	for i := range r {
		b[len(b)-6+i] = "ilou"[r[i]&3]
	}
	if more {
		return string(b) + "." + n
	}
	return string(b)
}

func inJSON(s string) []byte {
	b, _ := json.Marshal(s)
	return b[1 : len(b)-1]
}

// veiled puts the names back that the caller has used.
type veiled struct {
	http.ResponseWriter
	names [][]byte // the one that nobody has, then the real one
}

func (v *veiled) last() string { return string(v.names[len(v.names)-2]) }

func (v *veiled) Unwrap() http.ResponseWriter { return v.ResponseWriter }

func (v *veiled) Write(p []byte) (int, error) {
	out := p
	for i := 0; i < len(v.names); i += 2 {
		out = bytes.ReplaceAll(out, v.names[i], v.names[i+1])
	}
	if _, err := v.ResponseWriter.Write(out); err != nil {
		return 0, err
	}
	return len(p), nil
}

// admit is the part of the check that needs the body of a request for a box. Its cache is one of
// the owner. Whose the place in the queue is that it names, Reserve looks at itself.
func (a *Agent) admit(r *http.Request, q *api.BoxRequest) *api.Fail {
	c := a.callerOf(r)
	q.CacheKey = a.ownKey(c.login, q.CacheKey)
	// A request may not pass for a box: whoever has that box could not reach it any more.
	if !c.root && a.severalOwners() && strings.HasPrefix(q.RequestID, a.Cfg.Name+"-") {
		return api.Failf("bad-request", "bad request id")
	}
	return nil
}

// ---- what tasks leave behind for the next ones ----

// Clients name the cache of a project themselves, and whoever knows the project knows the name.
// So where there are several owners it is turned into another one of the same kind that depends
// on the owner too. With one owner from the beginning it stays, and so do the caches. Root on the server names a
// machine: if that is on the list its owner counts, or the two ways to a server would lead to
// two caches. For any other name the key stays as it is, and leads to no cache of an owner.
func (a *Agent) ownKey(login, key string) string {
	if login == "" || !a.severalOwners() || !api.KeyRe.MatchString(key) {
		return key
	}
	return a.keyOf(login, key)
}

// sharedShelf is for the trees of all projects whose code the owner of a machine vouches for:
// nobody can vouch for others. Whoever has the sum of a piece gets the piece.
func (a *Agent) sharedShelf(client string) *tree.Shelf {
	if login := a.loginOf(client); login != "" && a.severalOwners() {
		return a.trees.store.SharedBy(a.keyOf(login, "all projects"))
	}
	return a.trees.store.Shared()
}

// What a command needed before says that somebody has run it, and decides what the next one is
// booked with. So everybody learns from their own runs only.
func (a *Agent) ownRuns(l []pastRun, client string) []pastRun {
	if !a.severalOwners() {
		return l
	}
	login, mine, own := a.loginOf(client), map[string]bool{}, []pastRun(nil)
	for i := range l {
		from := l[i].client
		yes, known := mine[from]
		if !known {
			yes = from == client || login != "" && a.loginOf(from) == login
			mine[from] = yes
		}
		if yes {
			own = append(own, l[i])
		}
	}
	return own
}

func (a *Agent) pastRunsOf(client string) []pastRun { return a.ownRuns(a.book.pastRuns(), client) }

// hintFor is the hint at the end of a command.
func (a *Agent) hintFor(d *api.Done, memMB int) string {
	return hintFrom(a.ownRuns(a.book.hintRuns(), d.Client), d, memMB)
}

// ---- what others see ----

// Everybody sees how full a server is, and with what sizes and since when. What a task is, whose
// it is and under which ID it can be reached stays with its owner. So these copy what may be
// seen, field by field: a new field is hidden until somebody puts it here.

const (
	somebody = "another-owner"
	unknown  = "unknown" // what clients make of a name that is none
)

var veilKey = []byte(rand.Text())

// alias is a name for something of somebody else that stays the same, so that a reader can
// follow it, and that leads nowhere: no ID begins with an o after the name of the server.
func alias(id string) string {
	if id == "" {
		return ""
	}
	if !api.IDRe.MatchString(id) {
		// One request waits on several servers, and clients know by this that it is one. It is
		// long and random, so the sum tells nothing.
		h := sha256.Sum256([]byte("request " + id))
		return fmt.Sprintf("%x", h[:16])
	}
	box, n, more := strings.Cut(id, ".")
	m := hmac.New(sha256.New, veilKey)
	m.Write([]byte(box))
	b := []byte(box)
	b[len(b)-6] = 'o'
	for i, c := range m.Sum(nil)[:5] {
		b[len(b)-5+i] = "0123456789abcdefghjkmnpqrstvwxyz"[c&31]
	}
	if more {
		return string(b) + "." + n
	}
	return string(b)
}

func boxOfOthers(b api.Box) api.Box {
	return api.Box{MemoryStep: b.MemoryStep, MemoryGrowth: b.MemoryGrowth, ID: alias(b.ID), Machine: b.Machine, State: b.State, Agent: somebody, Client: unknown,
		Keep: b.Keep, CPU: b.CPU, CPUs: b.CPUs, MemMB: b.MemMB, DiskGB: b.DiskGB, Files: b.Files, CPUUsed: b.CPUUsed, MemUsedMB: b.MemUsedMB, DiskUsedMB: b.DiskUsedMB,
		CreatedMS: b.CreatedMS, StartedMS: b.StartedMS, ExpiresMS: b.ExpiresMS, IdleMS: b.IdleMS, MemBookedMB: b.MemBookedMB}
}

func waiterOfOthers(w api.Waiter) api.Waiter {
	return api.Waiter{RequestID: alias(w.RequestID), Agent: somebody, Client: unknown, CPU: w.CPU, MemMB: w.MemMB, SinceMS: w.SinceMS, Machines: w.Machines, Box: alias(w.Box)}
}

// showTo leaves in a status what the caller may see. The machines that only start tasks, and
// what is over, say nothing about the load of the server: those of others are left out.
func (a *Agent) showTo(c caller, s *api.ServerStatus) {
	if c.root || !a.severalOwners() {
		return
	}
	for i, b := range s.Boxes {
		if !a.sees(c, b.Client) {
			s.Boxes[i] = boxOfOthers(b)
		}
	}
	mine := map[string]bool{}
	for i, w := range s.Queue {
		if a.sees(c, w.Client) {
			mine[w.RequestID] = true
		} else {
			s.Queue[i] = waiterOfOthers(w)
		}
	}
	if o := s.Machine.OnlyFor; o != nil && !a.keptFor(o.Agent, c.name) {
		s.Machine.OnlyFor, s.Machine.Free = nil, &api.Free{} // for them it is simply out of work
	}
	if f := s.Machine.Free; f != nil && !mine[f.KeptFor] {
		f.KeptFor = alias(f.KeptFor)
	}
	s.History = slices.DeleteFunc(s.History, func(d api.Done) bool { return !a.sees(c, d.Client) })
	s.Clients = slices.DeleteFunc(s.Clients, func(m api.Machine) bool { return !a.sees(c, m.Name) })
	s.Tracks = slices.DeleteFunc(s.Tracks, func(t api.Track) bool { return t.Machine != a.Cfg.Name && !a.sees(c, t.Machine) })
}

// recordTo gives a writer for the lines of the book that are for the caller. Lines about the load
// do not say who has a box, so its owner comes from the line about its end, or from the box.
func (a *Agent) recordTo(c caller, w io.Writer, since int64) (io.Writer, error) {
	if c.root || !a.severalOwners() {
		return w, nil
	}
	v := &recordView{a: a, c: c, w: w, whose: map[string]string{}}
	a.mu.Lock()
	for id, b := range a.boxes {
		v.whose[id] = b.peer
	}
	a.mu.Unlock()
	return v, a.book.copySince(lines(func(l []byte) error {
		var r api.Record
		if json.Unmarshal(l, &r) == nil {
			switch {
			case r.Box != nil:
				v.whose[r.Box.ID] = r.Box.Client
			case r.Done != nil:
				box, _, _ := strings.Cut(r.Done.ID, ".")
				v.whose[box] = r.Done.Client
			}
		}
		return nil
	}), since)
}

// lines is a writer that gets one whole line at a time, as copySince writes them.
type lines func(l []byte) error

func (f lines) Write(p []byte) (int, error) { return len(p), f(p) }

type recordView struct {
	a     *Agent
	c     caller
	w     io.Writer
	whose map[string]string // the machine that a box came from
}

func (v *recordView) Write(l []byte) (int, error) {
	var r api.Record
	if json.Unmarshal(l, &r) != nil {
		return len(l), nil
	}
	mine := func(client string) bool { return v.a.sees(v.c, client) }
	shown := api.Record{TimeMS: r.TimeMS, Kind: r.Kind, Machine: r.Machine, Version: r.Version}
	switch {
	case r.Kind == api.RecordStart:
	case r.Kind == api.RecordLoad && r.Load != nil:
		for i, b := range r.Load.Boxes {
			if !mine(v.whose[b.ID]) {
				r.Load.Boxes[i] = api.LoadBox{MemoryGrowth: b.MemoryGrowth, MemRequestMB: b.MemRequestMB, MemBookedMB: b.MemBookedMB, ID: alias(b.ID), RequestID: alias(b.RequestID),
					Agent: somebody, State: b.State, Keep: b.Keep, CPU: b.CPU, MemMB: b.MemMB, DiskGB: b.DiskGB, Files: b.Files, CPUUsed: b.CPUUsed, CPUSeconds: b.CPUSeconds,
					MemUsedMB: b.MemUsedMB, CreatedMS: b.CreatedMS, StartedMS: b.StartedMS, Way: b.Way}
			}
		}
		for i, w := range r.Load.Queue {
			if !mine(w.Client) {
				r.Load.Queue[i] = api.LoadWaiter{RequestID: alias(w.RequestID), Box: alias(w.Box), Agent: somebody, Client: unknown, CPU: w.CPU, MemMB: w.MemMB, DiskGB: w.DiskGB,
					SinceMS: w.SinceMS, For: w.For, Way: w.Way}
			}
		}
		shown.Load = r.Load
	case r.Kind == api.RecordBox && r.Box != nil:
		b := r.Box
		if mine(b.Client) {
			return v.w.Write(l)
		}
		shown.Box = &api.Ended{MemoryGrowth: b.MemoryGrowth, ID: alias(b.ID), RequestID: alias(b.RequestID), Agent: somebody, Client: unknown, Keep: b.Keep, CPU: b.CPU,
			MemMB: b.MemMB, DiskGB: b.DiskGB, Files: b.Files, CPUSeconds: b.CPUSeconds, CreatedMS: b.CreatedMS, StoppedMS: b.StoppedMS}
	case r.Kind == api.RecordDone && r.Done != nil && mine(r.Done.Client), r.Kind == api.RecordLeft && r.Left != nil && mine(r.Left.Client):
		return v.w.Write(l)
	default: // the commands of others, and what this version does not know
		return len(l), nil
	}
	b, err := json.Marshal(shown)
	if err == nil {
		_, err = v.w.Write(append(b, '\n'))
	}
	return len(l), err
}
