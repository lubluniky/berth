package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// ExecKept runs one command in a box that stays.
func ExecKept(ctx context.Context, c *Conn, id string, q api.ExecRequest, in *Stdin) (result error) {
	defer func() {
		if result != nil && strings.Contains(result.Error(), api.MemoryStop) {
			result = noRetry(result.Error())
		}
	}()
	s, noStatus := c.Status(ctx, 6*time.Second, "")
	// If nobody knows what the server can do, the answer to the start tells.
	survives := noStatus != nil || slices.Contains(s.Features, api.Survive)
	notSent := func(err error) error {
		if ctx.Err() != nil {
			code := 130
			if survives {
				code = told(ctx)
			}
			return exitf(code, "interrupted before the command was sent")
		}
		return err
	}
	if in != nil { // the input must not land beside a command that is not ours
		var b api.Box
		if err := c.Call(ctx, 20*time.Second, "GET", "/v1/box/"+id, nil, &b); err != nil {
			return notSent(err)
		}
		if b.State == "running" {
			if noStatus != nil {
				return notSent(noStatus)
			} else if !slices.Contains(s.Features, api.ExecQueue) {
				return api.Failf("busy", "%s already runs a command", id)
			}
		}
	}
	if err := in.put(ctx, c, id); err != nil {
		return notSent(fmt.Errorf("sending stdin: %w", err))
	}
	h := &held{c: c.as(randID()), box: id, id: id, stays: true, survives: survives}
	tctx, taken := context.WithCancelCause(ctx)
	defer taken(nil)
	d, err := h.run(tctx, taken, in.wrap(q))
	if h.started {
		named(ctx, h.id)
	}
	if errors.Is(context.Cause(tctx), errTaken) || api.CodeOf(err) == "taken" {
		return h.taken()
	}
	code, away := detaches(ctx)
	if !away || !h.survives {
		code = 130
	}
	if !h.started {
		if api.CodeOf(err) != "" || errors.Is(err, errNotSent) { // the server's word that it has not started, or ours
			in.drop(context.WithoutCancel(ctx), c, id)
		}
		switch {
		case errors.Is(err, errNotSent):
			return exitf(code, "interrupted before the command was sent")
		case ctx.Err() != nil && h.survives: // without its name we can end or leave no command
			return h.later(code, "interrupted, and %s did not answer: if the command has started it goes on for up to an hour, get its result with: %s; end it with: berth stop %s", c.Server.Name, h.retrieve(), id)
		case ctx.Err() != nil:
			return exitf(code, "interrupted; if the command has started it stops within %d s", api.LeaseSeconds)
		case api.CodeOf(err) != "":
			return err
		}
	}
	if away && h.survives {
		return h.part(ctx, code)
	}
	if ctx.Err() != nil {
		switch err := h.c.bye(context.WithoutCancel(ctx), 10*time.Second, "/v1/box/"+id+"/exec/"+h.id); {
		case err == nil:
			return exitf(130, "interrupted; the command is stopped, the box stays")
		case api.CodeOf(err) == "taken":
			return h.taken()
		}
		if h.survives {
			return h.later(130, "interrupted, but %s did not answer: %s may go on for up to an hour, end it with: berth stop %s", c.Server.Name, h.id, id)
		}
		// The box stays; without us its command is stopped when the lease ends.
		return exitf(130, "interrupted; the command stops within %d s", api.LeaseSeconds)
	}
	if errors.Is(err, errGone) {
		return exitf(ExitBerth, "%s is gone, and its box with it: the server was restarted or needed the room", h.id)
	}
	if err != nil {
		if api.CodeOf(err) == "" {
			return h.unknown(err)
		}
		return err
	}
	ended(ctx, d)
	if strings.HasPrefix(d.Reason, api.MemoryStop) {
		return fmt.Errorf("%s: %s", h.id, d.Reason)
	}
	report(d, false)
	if d.ExitCode != 0 {
		return &ExitError{Code: d.ExitCode}
	}
	return nil
}

// Push sends the current tree into a kept box again, without the files that were left out
// when the box was made.
func Push(ctx context.Context, cfg *Config, c *Conn, id string, o *RunOptions, clean bool) error {
	old, err := boxChoice(ctx, c, id)
	if err != nil {
		return err
	}
	said := len(o.Exclude) > 0
	o.Exclude = slices.DeleteFunc(o.Exclude, func(p string) bool { return p == "" })
	if old == nil && !said {
		return exitf(ExitSecrets, "not sent: neither %s nor this Mac knows what was left out when %s was made. Push from the Mac that made it, or repeat every --exclude here; if there was none, say --exclude ''", c.Server.Name, id)
	}
	if old != nil {
		if !o.Quiet && len(old.Exclude)+len(old.Allow) > 0 {
			note("as before for %s: %d left out, %d allowed", id, len(old.Exclude), len(old.Allow))
		}
		o.Exclude, o.Allow = union(old.Exclude, o.Exclude), union(old.Allow, o.Allow)
	}
	if err := o.prepare(cfg); err != nil {
		return err
	}
	defer o.snapshot.Close()
	if old == nil || len(o.Exclude) > len(union(old.Exclude, nil)) {
		// Before anything is sent: the next push must not bring what this one leaves out.
		if err := excludeLater(ctx, c, id, old, o.Exclude); err != nil {
			return err
		}
	}
	hctx, stop := context.WithCancel(ctx)
	defer stop()
	go renew(hctx, c, id, "")
	// Unpacking replaces what a broken try has left. Emptying the box for that would take away
	// what was built there.
	return resend(ctx, c, id, func(bool) error { return o.send(ctx, c, id, clean) })
}

// Logs prints kept output. Outside a terminal it is plain text. It only looks: it never
// keeps a task alive.
func Logs(ctx context.Context, c *Conn, id string, lines int, follow, plain bool, w *os.File) error {
	out := &Filter{W: w, Colors: isTerminal(w) && !plain}
	pos := &logPos{id: id, exact: strings.Contains(id, ".")}
	if lines > 0 {
		// Read what is there, keep the end, then go on from that byte.
		t := &tailBuf{max: 4 << 20}
		d, err := followOnce(ctx, c, pos, t, t, false)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		b := t.b
		for i, n := len(b)-1, 0; i >= 0; i-- {
			if b[i] == '\n' && i != len(b)-1 {
				if n++; n == lines {
					b = b[i+1:]
					break
				}
			}
		}
		if _, err := out.Write(b); err != nil {
			return err
		}
		if d != nil {
			return nil
		}
	}
	if !follow {
		if lines > 0 {
			return nil
		}
		_, err := followOnce(ctx, c, pos, out, out, false)
		if errors.Is(err, io.EOF) {
			return nil // a running command has no result yet
		}
		return err
	}
	var lost time.Time
	for {
		before := pos.offset
		d, err := followOnce(ctx, c, pos, out, out, true)
		switch {
		case d != nil, ctx.Err() != nil:
			return nil
		case api.CodeOf(err) != "":
			return err
		case errors.Is(err, io.EOF):
			return nil // the output was dropped
		case pos.offset > before || lost.IsZero():
			lost = time.Now()
		case time.Since(lost) > api.LeaseSeconds*time.Second:
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(3 * time.Second):
		}
	}
}

type tailBuf struct {
	b   []byte
	max int
}

func (t *tailBuf) Write(p []byte) (int, error) {
	t.b = append(t.b, p...)
	if len(t.b) > 2*t.max {
		t.b = append([]byte(nil), t.b[len(t.b)-t.max:]...)
	}
	return len(p), nil
}

var _ io.Writer = (*tailBuf)(nil)

// Import adds servers from `berth export`, or gives known ones their new tailnet address. The
// file comes from another machine, so nothing in it is ever run: of a server on the tailnet
// only the address is taken, of one that has only ssh only the name to log in to.
func (c *Config) Import(b []byte) error {
	var in struct {
		Servers []Server `json:"servers"`
	}
	if err := json.Unmarshal(b, &in); err != nil {
		return err
	}
	var check, stay []Server
	for _, s := range in.Servers {
		if !api.NameRe.MatchString(s.Name) {
			return fmt.Errorf("%q is no server name; nothing is imported", s.Name)
		}
		if c.watched(s.Name) != nil {
			return c.unknown(s.Name)
		}
		old := c.Server(s.Name)
		if s.Addr != "" {
			if !onTailnet(s.Addr) {
				return fmt.Errorf("server %q: %q is no tailnet address; nothing is imported", s.Name, s.Addr)
			}
			switch {
			case old != nil && old.Addr == "": // its ssh works here, and the tailnet may not let this machine in
				stay = append(stay, s)
			case old != nil:
				old.Addr = s.Addr
			default:
				c.Servers = append(c.Servers, Server{Name: s.Name, Addr: s.Addr})
			}
			continue
		}
		dest, err := sshOnly(s.Shell)
		if err != nil {
			return fmt.Errorf("server %q: %w; nothing is imported", s.Name, err)
		}
		if old != nil {
			continue // this machine has its own way in
		}
		if err := c.taken(context.Background(), s.Name, dest); err != nil {
			return err
		}
		s = Server{Name: s.Name, Shell: SSHShell(dest)}
		c.Servers, check = append(c.Servers, s), append(check, s)
	}
	if err := c.Save(); err != nil {
		return err
	}
	note("%d servers", len(in.Servers))
	for _, s := range stay {
		note("%s stays on ssh, as this machine knows it. To use its tailnet address: berth server remember %s --addr %s", s.Name, s.Name, s.Addr)
	}
	for _, s := range check {
		note("%s is reached only through ssh, and what works on the other machine may not work here. Check: ssh -o BatchMode=yes %s true, then berth status", s.Name, s.Shell[len(s.Shell)-1])
	}
	return nil
}
