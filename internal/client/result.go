package client

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// ResultFile is what --result writes: the command's line of the history as JSON, for scripts.
// It is written however the run ends, also when no command ran.
type ResultFile struct {
	Path string
	from time.Time
	wait time.Duration
	done *api.Done
	id   string // the command, as far as it has a name
}

// outcome is what the file holds. WaitMS is the wait for room and for cores as this run saw
// it, over all servers and all starts, whatever a server wrote down about its own part.
type outcome struct {
	api.Done
	WaitMS    int64 `json:"wait_ms"`
	Fetchable bool  `json:"fetchable,omitempty"` // it may still run, or its result is kept: berth fetch ID
}

// What Result says when no server has a line about the command.
const (
	resultNoRoom  = "no-room"
	resultRefused = "refused" // something looked like a secret
	resultUsage   = "usage"
	resultError   = "error" // berth or a server failed, not the command
	resultStopped = "interrupted"
)

type resultKey struct{}

// Open takes away the file of an earlier run, so that nobody reads it as the result of this
// one, and hands the file on to whatever learns how the command ended.
func (r *ResultFile) Open(ctx context.Context) (context.Context, error) {
	if r.Path == "" {
		return ctx, nil
	}
	path := r.Path
	r.Path = "" // nothing is written to a place that was refused
	_, name := filepath.Split(path)
	if fi, err := os.Lstat(path); err == nil && !fi.Mode().IsRegular() || name == "" || name == "." || name == ".." {
		return ctx, exitf(ExitUsage, "--result: %s is not a plain file", path)
	}
	// The same write as at the end: what would fail then fails now, before the command runs.
	_, err := agent.WriteFileAtomic(path, nil, 0o644)
	if err == nil {
		err = os.Remove(path)
	}
	if err != nil {
		return ctx, exitf(ExitUsage, "--result: %v", err)
	}
	r.Path, r.from = path, time.Now()
	return context.WithValue(ctx, resultKey{}, r), nil
}

// ended notes how a command ended; nil when it is about to start over.
func ended(ctx context.Context, d *api.Done) {
	if r, ok := ctx.Value(resultKey{}).(*ResultFile); ok {
		if d == nil && r.done != nil {
			r.wait += time.Duration(r.done.CoresWaitMS) * time.Millisecond
		}
		r.done = d
	}
}

// named notes what a command is called that has not ended yet.
func named(ctx context.Context, id string) {
	if r, ok := ctx.Value(resultKey{}).(*ResultFile); ok {
		r.id = id
	}
}

// waitedFor adds to the time that the run has looked for room.
func waitedFor(ctx context.Context, d time.Duration) {
	if r, ok := ctx.Value(resultKey{}).(*ResultFile); ok {
		r.wait += d
	}
}

// Close writes the file. err is what berth is about to exit with; it stays the same.
func (r *ResultFile) Close(err error) error {
	if r.Path == "" {
		return err
	}
	b, _ := json.Marshal(r.outcome(err))
	if _, e := agent.WriteFileAtomic(r.Path, append(b, '\n'), 0o644); e != nil {
		note("--result: %v", e)
	}
	return err
}

func (r *ResultFile) outcome(err error) outcome {
	code, why, words := 0, "", err != nil // without words it is the command's own code
	o := outcome{WaitMS: r.wait.Milliseconds()}
	if err != nil {
		code, why = ExitBerth, err.Error()
		var x *ExitError
		if errors.As(err, &x) {
			code, words = x.Code, x.Err != nil
			o.ID, o.Fetchable = x.Task, x.Task != ""
		}
	}
	o.ID = cmp.Or(o.ID, r.id)
	// Ctrl-C, SIGHUP and SIGTERM. Whether the command goes on is what Fetchable says.
	stopped := words && (code == 130 || code == 129 || code == 143)
	if r.done == nil {
		now := time.Now()
		o.Result, o.Reason, o.ExitCode = resultError, why, code
		o.StartedMS, o.FinishedMS, o.DurationMS = r.from.UnixMilli(), now.UnixMilli(), now.Sub(r.from).Milliseconds()
		switch {
		case stopped:
			o.Result = resultStopped
		case code == 0:
			o.Result = "ok"
		case code == ExitNoRoom:
			o.Result = resultNoRoom
		case code == ExitSecrets:
			o.Result = resultRefused
		case code == ExitUsage:
			o.Result = resultUsage
		}
		return o
	}
	d := *r.done
	o.WaitMS += d.CoresWaitMS
	// If berth ended in another way than the command, the fields are about berth and the
	// reason tells of the command.
	was := fmt.Sprintf("%s (the command had ended: %s, exit code %d)", why, verdict(&d), d.ExitCode)
	switch {
	case stopped:
		d.Result, d.Reason, d.Crash = resultStopped, was, ""
	case d.Result == "evicted" || d.Result == "lost" || d.Result == "client-lost":
	case d.NeverStarted():
		d.Result = resultNoRoom
	case words && d.ExitCode != code:
		d.Result, d.Reason, d.Crash = resultError, was, ""
	case d.Result == "ok" && code != 0:
		d.Result, d.Reason = resultError, "the command ended well, but its files were not collected"
	}
	d.ID, d.ExitCode = cmp.Or(d.ID, o.ID), code
	o.Done = d
	return o
}

// boatDone is all that is known of a command that ran on Boat.
func boatDone(from time.Time, code int) *api.Done {
	now := time.Now()
	d := &api.Done{Machine: "boat", Result: "ok", ExitCode: code, StartedMS: from.UnixMilli(), FinishedMS: now.UnixMilli(), DurationMS: now.Sub(from).Milliseconds()}
	switch code {
	case 0:
	case 124:
		d.Result = "timeout"
	default:
		d.Result = "failed"
	}
	return d
}

// crashNote is the part of the last line about a program that crashed.
func crashNote(d *api.Done) string {
	if d.Crash == "" {
		return ""
	}
	s := fmt.Sprintf(". A program inside crashed (%s), this may not be a failed test", short(crashName(d.Crash, 60), 60))
	if d.Crash == "node: SIGTRAP" {
		s += ". Node 24 has a bug that does this to tests with WebAssembly, such as PGlite (nodejs/node#66366): run them with node --no-wasm-code-gc, or npx tsx --no-wasm-code-gc --test; NODE_OPTIONS does not take it"
	}
	return s
}

// verdict is the word for people. In JSON it stays "failed".
func verdict(d *api.Done) string {
	if d.Crash == "" || d.Result != "failed" {
		return d.Result
	}
	return "crashed (" + crashName(d.Crash, 30) + ")"
}

// crashName cuts a long name of a program and keeps the signal behind it.
func crashName(s string, n int) string {
	i := strings.LastIndex(s, ": ")
	if i < 0 {
		return s
	}
	return short(s[:i], max(1, n-len(s[i:]))) + s[i:]
}
