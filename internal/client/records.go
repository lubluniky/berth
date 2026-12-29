package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Records prints what the servers wrote down since a moment, one JSON object in a line:
// server after server, each in the order of its time. A server that does not answer does
// not keep the others back, but the caller learns that something is missing.
func Records(ctx context.Context, cfg *Config, only []string, since time.Time, w io.Writer) error {
	servers := cfg.Servers
	if len(only) > 0 {
		servers = nil
		for _, n := range only {
			s := cfg.Server(n)
			if s == nil {
				return cfg.unknown(n)
			}
			servers = append(servers, *s)
		}
	}
	missing := 0
	for _, s := range servers {
		c := Dial(s, cfg.Client)
		err := c.records(ctx, since, w)
		c.Close()
		if ctx.Err() != nil {
			return exitf(130, "interrupted")
		}
		if errors.As(err, new(*outputError)) {
			return err
		}
		if err != nil {
			missing++
			note("%s: %v", s.Name, err)
		}
	}
	if missing > 0 {
		return exitf(ExitBerth, "the record of %d of %d servers is missing or not whole", missing, len(servers))
	}
	return nil
}

// maxRecord is the longest line there may be: a full queue takes some 400 KB.
const maxRecord = 4 << 20

// outputError is a failure on this side: asking the next server would not help.
type outputError struct{ error }

func (c *Conn) records(ctx context.Context, since time.Time, w io.Writer) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	pace := api.NewPace(pullSilence, pullGrace, pullRate, func(why error) { cancel(why) })
	defer pace.Stop()
	res, err := c.do(ctx, "GET", "/v1/record?since="+strconv.FormatInt(max(0, since.UnixMilli()), 10), nil)
	if err != nil {
		return why(ctx, err)
	}
	defer res.Body.Close()
	br := bufio.NewReaderSize(&watched{r: res.Body, pace: pace}, maxRecord)
	for {
		l, err := br.ReadSlice('\n')
		if err == io.EOF && len(l) == 0 {
			return nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			return fmt.Errorf("the server sent a line of more than %s", human(maxRecord))
		}
		if err != nil {
			return why(ctx, fmt.Errorf("the record broke off: %w", err))
		}
		var r struct{ Machine string }
		if json.Unmarshal(l, &r) != nil || r.Machine != c.Server.Name {
			return errors.New("the server sent something else than its own record")
		}
		if _, err := w.Write(l); err != nil {
			return &outputError{err}
		}
	}
}

// why prefers the reason for which a transfer was given up to the error that this caused.
func why(ctx context.Context, err error) error {
	if c := context.Cause(ctx); c != nil {
		return c
	}
	return err
}

// advise passes on what the server says about the size of the task.
func advise(d *api.Done) {
	if d.Hint != "" {
		note("%s", short(d.Hint, 300))
	}
}
