package agent

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

type ctxKey int

const (
	peerKey ctxKey = iota
	localKey
)

// Handler serves the API. local marks the root-only unix socket, whose caller already
// controls the machine; everyone else is identified on every request.
func (a *Agent) Handler(local bool, id Identifier) http.Handler {
	mux := http.NewServeMux()
	a.routes(local, func(pattern string, serve func(http.ResponseWriter, *http.Request) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			defer a.pass(pattern)()
			w, r, f := a.fence(pattern, w, r) // first of all: the next one tells what is there
			if f == nil {
				f = a.stranger(r)
			}
			if f != nil {
				fail(w, f)
			} else if err := serve(w, r); err != nil {
				fail(w, err)
			}
		})
	})
	return a.door(mux, local, id)
}

// routes names everything that the agent does for a client. What a route may touch of others is
// said in touches.
func (a *Agent) routes(local bool, h func(pattern string, serve func(http.ResponseWriter, *http.Request) error)) {
	h("GET /v1/status", a.hStatus)
	h("POST /v1/client", a.hClient)
	h("POST /v1/box", a.hReserve)
	h("DELETE /v1/wait/{req}", func(w http.ResponseWriter, r *http.Request) error {
		peer, _ := r.Context().Value(peerKey).(string)
		a.Unwait(r.PathValue("req"))
		a.giveBack(peer, r.PathValue("req"), r.URL.Query().Get("probe") == "1")
		return reply(w, struct{}{})
	})
	h("GET /v1/box/{id}", func(w http.ResponseWriter, r *http.Request) error {
		s, _ := strconv.Atoi(r.URL.Query().Get("wait"))
		b, f := a.Wait(r.Context(), r.PathValue("id"), time.Duration(min(s, 30))*time.Second)
		if f != nil {
			return f
		}
		return reply(w, api.BoxInfo{Box: *b, Choice: a.choice(b.ID)})
	})
	h("POST /v1/box/{id}/renew", func(w http.ResponseWriter, r *http.Request) error {
		s, _ := strconv.Atoi(r.URL.Query().Get("hold"))
		b, f := a.RenewExec(r.PathValue("id"), r.URL.Query().Get("exec"), r.Header.Get(api.HolderHeader), time.Duration(s)*time.Second)
		return either(w, b, f)
	})
	h("PUT /v1/box/{id}/tree", a.hPush)
	h("POST /v1/box/{id}/exclude", func(w http.ResponseWriter, r *http.Request) error {
		var more []string
		if err := decode(w, r, &more); err != nil {
			return err
		}
		return either(w, &struct{}{}, a.exclude(r.PathValue("id"), r.Header.Get(api.HolderHeader), more))
	})
	h(asksPattern, a.hAsk)
	h(treesPattern, a.hTake)
	h("POST /v1/box/{id}/pieces", a.hHave)
	h("PUT /v1/box/{id}/pieces", a.hLay)
	h("GET /v1/box/{id}/tree", a.hPull)
	h("POST /v1/box/{id}/exec", func(w http.ResponseWriter, r *http.Request) error {
		var q api.ExecRequest
		if err := decode(w, r, &q); err != nil {
			return err
		}
		q.Holder = cut(r.Header.Get(api.HolderHeader), 64)
		id, f := a.Start(r.PathValue("id"), q)
		return either(w, &api.ExecReply{ID: id, Survives: q.Survive && !q.Prep && a.canSurvive()}, f)
	})
	h("DELETE /v1/box/{id}/exec/{exec}", func(w http.ResponseWriter, r *http.Request) error {
		peer, _ := r.Context().Value(peerKey).(string)
		return either(w, &struct{}{}, a.Cancel(r.Context(), r.PathValue("id"), r.PathValue("exec"), r.Header.Get(api.HolderHeader), peer))
	})
	h("DELETE /v1/box/{id}", func(w http.ResponseWriter, r *http.Request) error {
		peer, _ := r.Context().Value(peerKey).(string)
		reason := "stopped from " + peer
		result := "stopped"
		if r.URL.Query().Get("done") == "1" {
			reason, result = "", "ok"
		} else if why := r.URL.Query().Get("failed"); why != "" {
			reason, result = cut(why, 300), "failed" // the box was never ready for the command
		}
		return either(w, &struct{}{}, a.Drop(r.PathValue("id"), r.Header.Get(api.HolderHeader), result, reason))
	})
	h("POST /v1/box/{id}/leave", func(w http.ResponseWriter, r *http.Request) error {
		l, f := a.Leave(r.PathValue("id"), r.URL.Query().Get("exec"), r.Header.Get(api.HolderHeader))
		return either(w, l, f)
	})
	h("POST /v1/fetch/{id}", func(w http.ResponseWriter, r *http.Request) error {
		k, f := a.Fetch(r.Context(), r.PathValue("id"), r.Header.Get(api.HolderHeader), r.URL.Query().Get("mine") == "1")
		return either(w, k, f)
	})
	h("GET /v1/kept/{id}/files", a.hKept)
	h("DELETE /v1/kept/{id}", func(w http.ResponseWriter, r *http.Request) error {
		return either(w, &struct{}{}, a.kept.taken(r.PathValue("id"), r.Header.Get(api.HolderHeader)))
	})
	h("GET /v1/log/{id}", a.hLog)
	h("GET /v1/record", a.hRecord)
	h("GET /v1/procs/{id}", func(w http.ResponseWriter, r *http.Request) error {
		p, f := a.Procs(r.Context(), r.PathValue("id"))
		return either(w, p, f)
	})
	h("POST /v1/front/{id}", func(w http.ResponseWriter, r *http.Request) error {
		return either(w, &struct{}{}, a.Front(r.PathValue("id")))
	})
	h("POST /v1/drain", func(w http.ResponseWriter, r *http.Request) error {
		if only := r.URL.Query().Get("except"); only != "" {
			peer, _ := r.Context().Value(peerKey).(string)
			return either(w, &struct{}{}, a.DrainFor(peer, only))
		}
		a.SetDrain(r.URL.Query().Get("on") == "1")
		return reply(w, struct{}{})
	})
	h(swapPattern, func(w http.ResponseWriter, r *http.Request) error {
		if !local {
			return api.Failf("denied", "only root on the server replaces the agent")
		}
		q := r.URL.Query()
		if q.Get("try") == "1" {
			return either(w, &struct{}{}, a.TrySwap(q.Get("bin")))
		}
		return either(w, &struct{}{}, a.Swap(q.Get("bin")))
	})
	h("DELETE /v1/client/{name}", func(w http.ResponseWriter, r *http.Request) error {
		return either(w, &struct{}{}, a.ForgetMac(r.PathValue("name")))
	})
}

// door lets in who is on the list, and notes who that is.
func (a *Agent) door(next http.Handler, local bool, id Identifier) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(api.Header) == "" || r.Header.Get("Origin") != "" {
			fail(w, api.Failf("denied", "this is not a web site"))
			return
		}
		if strings.ContainsAny(r.Host, ".:") {
			// Clients send the plain name of the server. A page whose own domain was
			// pointed at this address cannot.
			fail(w, api.Failf("denied", "this is not a web site"))
			return
		}
		peer := "root"
		if local {
			if c := r.Header.Get(api.ClientHeader); api.NameRe.MatchString(c) {
				peer = c
			}
		} else {
			p, err := id.Identify(r.Context(), r.RemoteAddr)
			if err != nil {
				log.Printf("refused %s: %v", r.RemoteAddr, err)
				fail(w, api.Failf("denied", "%s refuses this machine: %v", a.Cfg.Name, err))
				return
			}
			peer = p
		}
		ctx := context.WithValue(r.Context(), peerKey, peer)
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, localKey, local)))
	})
}

// pass lets a request through the gate, and gives what is to be called at its end. What only
// looks, or waits for something, needs no gate: it is asked again when its connection breaks.
func (a *Agent) pass(pattern string) func() {
	switch pattern {
	case swapPattern:
	case "GET /v1/box/{id}/tree", "GET /v1/kept/{id}/files", "GET /v1/record", "POST /v1/fetch/{id}", treesPattern, asksPattern:
		a.gate.enterSoft()
		return a.gate.leaveSoft
	default:
		if !strings.HasPrefix(pattern, "GET ") {
			a.gate.enter()
			return a.gate.leave
		}
	}
	return func() {}
}

func (a *Agent) Serve(l net.Listener, local bool, id Identifier) error {
	s := &http.Server{Handler: a.Handler(local, id), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 16 << 10}
	return s.Serve(l)
}

func fail(w http.ResponseWriter, err error) {
	f, ok := err.(*api.Fail)
	if !ok {
		f = api.Failf("internal", "%v", err)
	}
	code := map[string]int{"full": 409, "draining": 409, "pressured": 409, "busy": 409, "taken": 409, "never-fits": 422, "bad-request": 400,
		"image": 422, "denied": 403, "not-found": 404}[f.Code]
	if code == 0 {
		code = 500
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(f)
}

func reply(w http.ResponseWriter, v any) error {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
	return nil
}

func either(w http.ResponseWriter, v any, f *api.Fail) error {
	if f != nil {
		return f
	}
	return reply(w, v)
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := d.Decode(v); err != nil {
		return api.Failf("bad-request", "bad request: %v", err)
	}
	return nil
}

func (a *Agent) hStatus(w http.ResponseWriter, r *http.Request) error {
	s := a.Status()
	if c, ok := a.RT.(interface{ HasCache(string) bool }); ok {
		s.Cached = c.HasCache(r.URL.Query().Get("cache"))
	}
	if since := r.URL.Query().Get("tracks"); since != "" {
		s.Tracks, s.TracksNext = a.rec.since(a.Cfg.Name, since)
	}
	a.showTo(a.callerOf(r), &s)
	return reply(w, s)
}

func (a *Agent) hClient(w http.ResponseWriter, r *http.Request) error {
	var m api.Machine
	if err := decode(w, r, &m); err != nil {
		return err
	}
	m.Name, _ = r.Context().Value(peerKey).(string)
	if m.Name == "root" {
		return reply(w, struct{}{})
	}
	m.Kind, m.Class, m.State, m.Error, m.Node = "launcher", "", "online", "", cut(m.Node, 40)
	a.ReportClient(m)
	return reply(w, struct{}{})
}

func (a *Agent) hReserve(w http.ResponseWriter, r *http.Request) error {
	var q api.BoxRequest
	if err := decode(w, r, &q); err != nil {
		return err
	}
	if f := a.admit(r, &q); f != nil {
		return f
	}
	peer, _ := r.Context().Value(peerKey).(string)
	b, f := a.Reserve(peer, q)
	return either(w, b, f)
}

// hPush streams an archive into the container. It is unpacked in there, by an
// unprivileged user, never on the host.
func (a *Agent) hPush(w http.ResponseWriter, r *http.Request) error {
	return a.fill(w, r, "box-untar", nil)
}

// hLay takes an archive without the pieces that hAsk or hHave has found on the server.
func (a *Agent) hLay(w http.ResponseWriter, r *http.Request) error {
	if key := r.URL.Query().Get("trees"); key != "" {
		from, err := a.fromShelf(r, key)
		if err != nil {
			return err
		}
		return a.fill(w, r, "box-untar", from)
	}
	cache, err := a.treesOf(r)
	if err != nil {
		return err
	}
	if cache == "" {
		return a.fill(w, r, "box-lay", nil)
	}
	return a.fill(w, r, "box-untar", &maker{fill: func(w io.Writer, sent io.Reader) error { return tree.Fill(w, sent, cache) }})
}

// treesOf is the cache in which the pieces of a tree lie, for a box that does not have it as
// its own (--no-cache). It must not see that cache, so the agent takes them out itself. Only
// clients from before the store of trees ask for it, or when that one is turned off.
func (a *Agent) treesOf(r *http.Request) (string, error) {
	key := r.URL.Query().Get("store")
	if key == "" {
		return "", nil
	}
	if !api.KeyRe.MatchString(key) {
		return "", api.Failf("bad-request", "bad cache key")
	}
	if c, ok := a.RT.(interface{ CacheDir(string) string }); ok {
		return c.CacheDir(key), nil
	}
	return "", nil
}

// goes says that the box is being removed. Then nothing that fails in it is a fault of its own.
func (b *boxState) goes() bool {
	select {
	case <-b.cancel:
		return true
	default:
		return false
	}
}

// fill takes one tree at a time for a box, emptying it included: two at once would leave a
// mixture. The second waits, because it may also be the small archive with the input of a
// command, whose client could do nothing but ask again.
// With from the pieces that did not travel are put in on the way, see tree.Fill.
func (a *Agent) fill(w http.ResponseWriter, r *http.Request, how string, from *maker) error {
	id, holder := r.PathValue("id"), r.Header.Get(api.HolderHeader)
	b, f := a.usable(id, holder)
	if f != nil {
		return f
	}
	select {
	case b.filling <- struct{}{}:
		defer func() { <-b.filling }()
	case <-b.cancel:
		return api.Failf("not-found", "%s is gone", id)
	case <-r.Context().Done():
		return r.Context().Err()
	}
	if _, f := a.usable(id, holder); f != nil {
		return f // it was somebody else's turn, and may be somebody else's box now
	}
	defer a.sending(id, nil, r)()
	end, begun := func() {}, false
	defer func() {
		if !begun {
			end()
		}
	}()
	if from != nil && from.turn != nil { // while the box still is as it was
		turn, err := from.turn(r.Context())
		if err != nil {
			return err
		}
		end = turn
	}
	errs := &tail{}
	if r.URL.Query().Get("clean") == "1" {
		code, err := a.RT.Exec(r.Context(), id, ExecSpec{Args: []string{"box-clean", "/work"}, Root: true, Stderr: errs})
		if err != nil || code != 0 {
			if b.goes() {
				return api.Failf("not-found", "%s is gone", id)
			}
			return api.Failf("internal", "cannot empty the work directory: %v %s", err, errs)
		}
	}
	in, spoilt := r.Body, make(chan error, 1)
	if from != nil {
		sent := io.Reader(in)
		if from.turn != nil {
			l := a.listen(w, in)
			defer l.over(w)
			sent = l
		}
		pr, pw := io.Pipe()
		defer pr.Close()
		begun = true
		go func() {
			defer end()
			err := from.fill(pw, sent)
			spoilt <- err // before the box sees the end
			pw.CloseWithError(err)
		}()
		in = pr
	}
	code, err := a.RT.Exec(r.Context(), id, ExecSpec{Args: []string{how, "/work"}, Stdin: in, Stderr: errs})
	if err != nil || code != 0 {
		if b.goes() {
			return api.Failf("not-found", "%s is gone", id) // the tree is not to blame: its client begins again
		}
		select {
		case why := <-spoilt:
			err = cmp.Or(why, err)
		default:
		}
		return api.Failf("internal", "unpacking the tree failed: %v %s", cmp.Or(err, fmt.Errorf("exit %d:", code)), errs)
	}
	return reply(w, struct{}{})
}

// hHave looks for pieces of a tree in the cache of the project. Like all that touches files
// of tasks this happens inside the container.
func (a *Agent) hHave(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	b, f := a.usable(id, r.Header.Get(api.HolderHeader))
	if f != nil {
		return f
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	// Whoever asks the helper waits for the question to be read to its end, needed or not.
	answered, left := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(left)
		select {
		case <-answered:
		case <-b.cancel:
			cancel(errBoxGoes)
		case <-ctx.Done():
		}
		if ctx.Err() == nil && !b.goes() {
			return
		}
		// Even an answer that is there already would wait for the rest of the question.
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	}()
	defer func() { close(answered); <-left }() // w is not to be touched after this returns
	var out bytes.Buffer
	ask := http.MaxBytesReader(w, r.Body, askMost)
	if cache, err := a.treesOf(r); err != nil {
		return err
	} else if cache != "" {
		err := tree.Held(ask, &out, cache)
		if b.goes() {
			return api.Failf("not-found", "%s is gone", id)
		}
		if err != nil {
			return api.Failf("internal", "looking for the files on the server failed: %v", err)
		}
		return reply(w, api.Pieces{Have: out.String()})
	}
	errs, key := &tail{}, rand.Text()
	// The task can stop the helper and write in its place, for as long as somebody reads.
	code, err := a.RT.Exec(ctx, id, ExecSpec{Args: []string{"box-have", key}, Stdin: ask, Stdout: &capped{&out, askMost / sumLine, func() { cancel(errTalks) }}, Stderr: errs})
	if b.goes() {
		return api.Failf("not-found", "%s is gone", id) // and the helper with it
	}
	if ctx.Err() != nil {
		err = context.Cause(ctx)
		if kerr := a.RT.KillPack(id, key); kerr != nil && a.RT.Alive(id) {
			log.Printf("%s: ending the search for files: %v", id, kerr)
		}
	}
	if err != nil || code != 0 {
		return api.Failf("internal", "looking for the files on the server failed: %v %s", err, errs)
	}
	return reply(w, api.Pieces{Have: out.String()})
}

// A question names one sum on a line, and the answer has one letter for each.
const (
	askMost = 16 << 20
	sumLine = 65
)

var errTalks = errors.New("more answers than questions")

// The client gives up sooner; these are for one that does not.
const (
	packSilence = 5 * time.Minute
	packGrace   = 30 * time.Minute
	packRate    = 64 << 10
)

var errBoxGoes = errors.New("the box is being removed")

type pulse struct {
	w    io.Writer
	pace *api.Pace
}

func (p *pulse) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	p.pace.Moved(n)
	return n, err
}

func (a *Agent) hPull(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	paths := r.URL.Query()["path"]
	if len(paths) == 0 || len(paths) > 100 {
		return api.Failf("bad-request", "name between 1 and 100 paths")
	}
	a.mu.Lock()
	b, f := a.usableLocked(id, r.Header.Get(api.HolderHeader))
	over := f == nil && !b.Keep && b.cur == nil && b.last != ""
	a.mu.Unlock()
	if f != nil {
		return f
	}
	if over {
		if err := a.endRest(b); err != nil {
			if b.goes() {
				return api.Failf("not-found", "%s is gone", id) // its client asks for what is kept
			}
			return api.Failf("internal", "%v", err)
		}
	}
	b.sweeping.Lock()
	swept := b.swept
	b.sweeping.Unlock()
	errs := &tail{}
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Trailer", "Berth-Error")
	// The client's watch over silence starts with the headers.
	_ = http.NewResponseController(w).Flush()
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	// While nobody reads, the packing cannot even be killed, and the box not be removed.
	go func() {
		select {
		case <-b.cancel:
			cancel(errBoxGoes)
		case <-ctx.Done():
		}
	}()
	out := &pulse{w: w, pace: api.NewPace(packSilence, packGrace, packRate, func(why error) { cancel(why) })}
	defer out.pace.Stop()
	key := rand.Text()
	code, err := a.RT.Exec(ctx, id, ExecSpec{Args: append([]string{"box-tar", key, "/work"}, paths...), Stdout: out, Stderr: errs})
	if err != nil || code != 0 {
		a.mu.Lock()
		// Something else has ended the packing: the box goes, or its files are put away.
		going := b.closing || code == 137 && (b.swept != swept || a.guarded(id) != "")
		a.mu.Unlock()
		if going {
			panic(http.ErrAbortHandler) // a broken connection: the client asks again, and finds what is kept
		}
	}
	if ctx.Err() != nil {
		err = context.Cause(ctx)
		if kerr := a.RT.KillPack(id, key); kerr != nil && a.RT.Alive(id) {
			log.Printf("%s: ending the packing: %v", id, kerr)
		}
	}
	if err != nil || code != 0 {
		msg := errs.String()
		if strings.TrimSpace(msg) == "" {
			msg = fmt.Sprintf("packing failed (%d, %v)", code, err)
		}
		w.Header().Set("Berth-Error", strconv.QuoteToASCII(cut(msg, 300)+" "))
	}
	return nil
}

func (a *Agent) hLog(w http.ResponseWriter, r *http.Request) error {
	l, eid := a.Log(r.PathValue("id"), r.URL.Query().Get("exact") == "1")
	if l == nil {
		if d, err := a.remembered(eid); err != nil {
			return err
		} else if d != nil && r.URL.Query().Get("exact") == "1" {
			return sendEnd(w, d)
		}
		return api.Failf("not-found", "no output is kept for %s", r.PathValue("id"))
	}
	off, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if off < 0 {
		off = 0
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(api.ExecHeader, eid)
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	_ = l.stream(r.Context(), w, rc.Flush, off, r.URL.Query().Get("follow") == "1")
	return nil
}

// tail keeps the end of a helper's error output.
type tail struct{ b []byte }

func (t *tail) Write(p []byte) (int, error) {
	t.b = append(t.b, p...)
	if len(t.b) > 2000 {
		t.b = t.b[len(t.b)-2000:]
	}
	return len(p), nil
}

func (t *tail) String() string { return string(t.b) }

var _ io.Writer = (*tail)(nil)
