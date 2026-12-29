package client

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A command that has started goes on without us, if its server can do that. So a lost link
// says nothing about it any more, and to start it a second time would run it twice. Only the
// server's own word that it is gone allows that.

var (
	// patience is how long a lost server is looked for before we say that we do not know.
	patience  = 10 * time.Minute
	linkPause = 3 * time.Second
	// parting is what a request that is on its way gets when we are told to stop. To break it
	// off would close the connection that the goodbye needs, and leave open what became of it.
	parting = 5 * time.Second
)

var (
	errGone    = errors.New("the server does not know it any more")
	errUnknown = errors.New("nobody knows how it ended")
	errTaken   = errors.New("somebody else has fetched it")
	errNotSent = errors.New("interrupted before it was sent")
)

// Told is why a context ended: this signal came.
type Told struct{ Signal os.Signal }

func (t Told) Error() string { return "interrupted" }

// detaches says whether we were told to go away, and not to end what we have started.
func detaches(ctx context.Context) (code int, yes bool) {
	var t Told
	if errors.As(context.Cause(ctx), &t) && (t.Signal == syscall.SIGTERM || t.Signal == syscall.SIGHUP) {
		return 128 + int(t.Signal.(syscall.Signal)), true
	}
	return 0, false
}

// told is the exit code of a program that a signal has ended.
func told(ctx context.Context) int {
	if code, away := detaches(ctx); away {
		return code
	}
	return 130
}

// linger is ctx for a request that may still come to its end after ctx has ended.
func linger(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	l, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(d, cancel) })
	return l, func() { stop(); cancel() }
}

// held is a command that may outlive this process, or has outlived another one.
type held struct {
	c        *Conn  // it speaks in our name
	box      string // where it runs
	id       string // the command; for a run the same
	survives bool
	started  bool   // the server has said so, and id is right
	stays    bool   // the box stays, and may have had other commands
	out      string // where its files are to go
}

// retrieve is what somebody has to type to get the result.
func (h *held) retrieve() string {
	s := "berth fetch " + h.id
	if h.out != "" {
		s += " --out " + quote(h.out)
	}
	return s
}

// later ends berth while the result can still be had: every message that says so goes through
// here, so that --result says it too.
func (h *held) later(code int, format string, a ...any) error {
	return &ExitError{Code: code, Err: fmt.Errorf(format, a...), Task: h.id}
}

// start sends the command. After an error of the server it has not started. errUnknown means
// that it may have.
func (h *held) start(ctx context.Context, q api.ExecRequest) error {
	q.RequestID, q.Survive = randID(), true
	var lost time.Time
	for {
		// A request has a life of its own: none may begin after the signal.
		if ctx.Err() != nil && lost.IsZero() {
			return errNotSent
		} else if ctx.Err() != nil {
			return errUnknown // an earlier one may have arrived
		}
		var e api.ExecReply
		l, done := linger(ctx, parting)
		err := h.c.Call(l, 30*time.Second, "POST", "/v1/box/"+h.box+"/exec", q, &e)
		done()
		switch code := api.CodeOf(err); {
		case err == nil:
			if !api.IDRe.MatchString(e.ID) || e.ID != h.box && !isExecOf(e.ID, h.box) {
				return fmt.Errorf("%s answered with a wrong task id", h.c.Server.Name)
			}
			h.id, h.survives, h.started = e.ID, e.Survives, true
			return nil
		case ctx.Err() != nil:
			return errUnknown
		case code == "not-found" && strings.Contains(err.Error(), api.MemoryStop):
			return err
		case code == "not-found" && !lost.IsZero() && h.stays:
			return errGone
		case code == "not-found" && !lost.IsZero():
			return nil // it may have run and ended meanwhile: its output will tell
		case code != "" && (code != "denied" || lost.IsZero()):
			return err
		}
		if lost.IsZero() {
			lost = time.Now()
			note("no link to %s, trying for %s", h.c.Server.Name, patience)
		}
		if time.Since(lost) > patience {
			return errUnknown
		}
		pause(ctx, linkPause)
	}
}

func isExecOf(id, box string) bool {
	return len(id) > len(box)+1 && id[:len(box)+1] == box+"."
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// keep renews the command until ctx ends. When it is not ours any more it ends ctx itself.
func (h *held) keep(ctx context.Context, lost context.CancelCauseFunc) {
	for {
		err := h.c.Call(ctx, 10*time.Second, "POST", "/v1/box/"+h.box+"/renew?exec="+h.id, nil, nil)
		switch api.CodeOf(err) {
		case "not-found":
			return
		case "taken":
			lost(errTaken)
			return
		}
		pause(ctx, 15*time.Second)
		if ctx.Err() != nil {
			return
		}
	}
}

// follow prints the output to its end, over as many connections as that takes. Only the
// server can say that there is no such command.
func (h *held) follow(ctx context.Context, out, errw io.Writer) (*api.Done, error) {
	pos := &logPos{id: h.id, exact: true}
	var lost time.Time
	for empty := 0; ; {
		before, at := pos.offset, time.Now()
		d, err := followOnce(ctx, h.c, pos, out, errw, true)
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		if d != nil {
			return d, nil
		}
		if api.CodeOf(err) == "not-found" {
			return nil, errGone
		}
		if errors.Is(err, io.EOF) && api.CodeOf(err) == "" {
			if empty++; empty >= 5 {
				return nil, fmt.Errorf("%s has no result for %s", h.c.Server.Name, h.id)
			}
			pause(ctx, 500*time.Millisecond)
			continue
		}
		empty = 0
		// Something came, or the connection stood for longer than a dead one does.
		if pos.offset > before || time.Since(at) > followSilence+5*time.Second {
			if !lost.IsZero() {
				note("%s is back", h.c.Server.Name)
			}
			lost = time.Time{}
		}
		if lost.IsZero() {
			lost = time.Now()
			note("no link to %s, trying for %s: the command goes on there", h.c.Server.Name, patience)
		}
		if time.Since(lost) > patience {
			return nil, errUnknown
		}
		pause(ctx, linkPause)
	}
}

// gather brings the files of a command that has ended: from its box, or from where the server
// has put them when nobody asked for them in time.
func (h *held) gather(ctx context.Context, paths []string, limit int64) error {
	var lost time.Time
	for {
		err := Pull(ctx, h.c, h.box, paths, h.out, limit)
		if c := api.CodeOf(err); c == "not-found" || c == "pressured" {
			err = h.gatherKept(ctx, limit)
		}
		if err == nil || ctx.Err() != nil || !errors.Is(err, ErrLink) && api.CodeOf(err) != "denied" {
			return err
		}
		if lost.IsZero() {
			lost = time.Now()
			note("no link to %s, trying for %s: the files stay there", h.c.Server.Name, patience)
		}
		if time.Since(lost) > patience {
			return errUnknown
		}
		pause(ctx, linkPause)
	}
}

func (h *held) gatherKept(ctx context.Context, limit int64) error {
	k, err := h.ask(ctx, "?mine=1")
	if err != nil {
		return err
	}
	if k.Live {
		return fmt.Errorf("%w to the files of %s", ErrLink, h.id) // it was between the two: once more
	}
	return h.pullKept(ctx, k, limit)
}

func (h *held) pullKept(ctx context.Context, k *api.Fetched, limit int64) error {
	if !k.Files {
		return errors.New(cmp.Or(k.Why, "none are kept"))
	}
	return pullFrom(ctx, h.c, "/v1/kept/"+h.id+"/files", h.box, k.Collect, h.out, limit)
}

const noWord = "the server did not say whether its box is still there"

// stands asks whether the box is still there. Only the server can say so: errUnknown means
// that it did not.
func (h *held) stands(ctx context.Context) (bool, error) {
	var lost time.Time
	for {
		err := h.c.Call(ctx, 10*time.Second, "GET", "/v1/box/"+h.box, nil, nil)
		switch c := api.CodeOf(err); {
		case err == nil:
			return true, nil
		case c == "not-found" || c == "pressured":
			note("%s is gone, and its files with it: %v", h.box, err)
			return false, nil
		case ctx.Err() != nil:
			return false, context.Cause(ctx)
		case lost.IsZero():
			lost = time.Now()
			note("%s does not say whether %s is still there (%v), trying for %s", h.c.Server.Name, h.box, err, patience)
		case time.Since(lost) > patience:
			return false, errUnknown
		}
		pause(ctx, linkPause)
	}
}

// ask is the question for a result. Without mine=1 it is ours from then on.
func (h *held) ask(ctx context.Context, how string) (*api.Fetched, error) {
	k := &api.Fetched{}
	if err := h.c.Call(ctx, 30*time.Second, "POST", "/v1/fetch/"+h.id+how, nil, k); err != nil {
		return nil, err
	}
	if !api.IDRe.MatchString(k.ID) || k.ID != h.box && !isExecOf(k.ID, h.box) {
		return nil, fmt.Errorf("%s answered with a wrong task id", h.c.Server.Name)
	}
	return k, nil
}

// thank tells the server that nothing of a run is needed any more.
func (h *held) thank(ctx context.Context) {
	l, done := linger(ctx, parting)
	defer done()
	err := h.c.bye(l, 60*time.Second, "/v1/box/"+h.box+"?done=1")
	if err != nil && api.CodeOf(err) != "not-found" && api.CodeOf(err) != "taken" {
		note("%s was not told that all is here (%v); it removes the task by itself", h.c.Server.Name, err)
	}
}

// part leaves the command to itself, and takes it off if it has not started.
func (h *held) part(ctx context.Context, code int) error {
	l := &api.Leaving{}
	err := h.c.insist(context.WithoutCancel(ctx), 10*time.Second, "POST", "/v1/box/"+h.box+"/leave?exec="+h.id, l)
	switch {
	case err == nil && l.State == api.LeavingDropped:
		return exitf(code, "interrupted before the command had started: it was taken off")
	case err == nil && l.State == api.LeavingEnded:
		return h.later(code, "interrupted; %s has ended, get its result with: %s", h.id, h.retrieve())
	case err == nil:
		return h.later(code, "interrupted; %s goes on without this machine, get its result with: %s", h.id, h.retrieve())
	case api.CodeOf(err) == "taken":
		return h.taken()
	}
	return h.later(code, "interrupted, and %s did not answer: if %s has started it goes on, get its result with: %s", h.c.Server.Name, h.id, h.retrieve())
}

func (h *held) taken() error {
	return exitf(ExitBerth, "%s was taken over by a berth fetch: its result went there", h.id)
}

func (h *held) unknown(why error) error {
	if !h.survives {
		return h.later(ExitBerth, "%s: the outcome is unknown (%v), so it was not started again. When %s is back it may know how it ended: %s", h.id, why, h.c.Server.Name, h.retrieve())
	}
	return h.later(ExitBerth, "%s: the outcome is unknown (%v). It may still run, so it was not started again. When %s is back: %s", h.id, why, h.c.Server.Name, h.retrieve())
}
