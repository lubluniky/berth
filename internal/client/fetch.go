package client

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Fetch brings the result of a command whose client is gone, and waits for it if it still
// runs. From then on the command is ours: its former client can do nothing to it.
func Fetch(ctx context.Context, c *Conn, id, out string, limit int64) error {
	if err := checkDest(out); err != nil {
		return exitf(ExitUsage, "%v", err)
	}
	box, _, _ := strings.Cut(id, ".")
	h := &held{c: c.as(randID()), box: box, id: id, survives: true, out: out}
	k, err := h.ask(ctx, "")
	for end := time.Now().Add(2 * time.Minute); errors.Is(err, ErrLink) && time.Now().Before(end) && ctx.Err() == nil; k, err = h.ask(ctx, "") {
		pause(ctx, linkPause)
	}
	if ctx.Err() != nil {
		return h.later(told(ctx), "interrupted; the result is not here yet: %s", h.retrieve())
	}
	if err != nil {
		return err
	}
	h.id = k.ID
	named(ctx, h.id)
	hctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	if k.Live {
		go h.keep(hctx, stop)
	}
	d, err := h.follow(hctx, stdout(), stderr())
	ended(ctx, d)
	var e error
	what, gone := "its files did not come", false
	if err == nil && k.Live && k.Keep {
		var there bool
		if there, e = h.stands(hctx); e != nil {
			what = noWord
		} else if gone = !there; gone {
			if k = (&api.Fetched{ID: h.id}); d.Wanted {
				e = errors.New("they were in the box")
			}
		}
	}
	collect := err == nil && len(k.Collect) > 0 && !k.Keep
	if collect && k.Live {
		e = h.gather(hctx, k.Collect, limit)
	} else if collect {
		e = h.gatherKept(hctx, limit)
		for end := time.Now().Add(patience); errors.Is(e, ErrLink) && time.Now().Before(end) && ctx.Err() == nil; e = h.gatherKept(hctx, limit) {
			pause(ctx, linkPause)
		}
	}
	switch {
	case errors.Is(context.Cause(hctx), errTaken) || api.CodeOf(e) == "taken":
		return h.taken()
	case ctx.Err() != nil && what == noWord:
		return h.later(told(ctx), "interrupted; %s had ended with exit %d, but %s. To go on: %s", h.id, d.ExitCode, what, h.retrieve())
	case ctx.Err() != nil && !gone:
		// To stop waiting is not to stop the command.
		if k.Live && err != nil {
			return h.part(ctx, told(ctx))
		}
		return h.later(told(ctx), "interrupted; the result is still there: %s", h.retrieve())
	case errors.Is(err, errGone):
		return exitf(ExitBerth, "%s is gone: its server was restarted, or lost it", h.id)
	case err != nil:
		return h.unknown(err)
	case errors.Is(e, errUnknown) || errors.Is(e, ErrLink):
		return h.later(ExitBerth, "%s ended with exit %d, but %s. When %s is back: %s", h.id, d.ExitCode, what, c.Server.Name, h.retrieve())
	}
	if !k.Live && !k.Files && len(k.Collect) == 0 && k.Why != "" {
		note("%s: %s", h.id, k.Why)
		if d.Wanted {
			e = errors.New("none are kept")
		}
	}
	if e != nil {
		note("collecting files: %v", e)
		if d.ExitCode == 0 {
			d.ExitCode = ExitBerth
		}
	} else if !k.Keep { // with files that did not fit here somebody may want to try again
		if k.Live {
			h.thank(ctx)
		} else {
			l, done := linger(ctx, parting)
			_ = h.c.bye(l, 20*time.Second, "/v1/kept/"+h.id)
			done()
		}
	}
	if strings.HasPrefix(d.Reason, api.MemoryStop) {
		return noRetry(h.id + ": " + d.Reason)
	}
	report(d, k.Keep)
	switch d.Result {
	case "evicted", "lost", "client-lost":
		return exitf(ExitBerth, "%s was stopped before its end: %s", h.id, cmp.Or(d.Reason, d.Result))
	}
	if d.ExitCode != 0 {
		x := &ExitError{Code: d.ExitCode}
		if e != nil && (k.Live || len(k.Collect) > 0) {
			x.Task = h.id // what is kept of it stays: it was not thanked for
		}
		return x
	}
	return nil
}
