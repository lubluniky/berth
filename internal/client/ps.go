package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

const psPatience = 30 * time.Second // without an answer, before berth ps --watch gives up

// Ps prints the processes of a task, again and again when every is not 0, until the task
// has ended.
func Ps(ctx context.Context, c *Conn, id string, js bool, every time.Duration, w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	seen := false
	heard := time.Now()
	for {
		p := &api.Procs{}
		err := c.Call(ctx, 8*time.Second, "GET", "/v1/procs/"+url.PathEscape(id), nil, p)
		switch {
		case ctx.Err() != nil:
			return nil
		case err == nil:
			seen, heard = true, time.Now()
			vetProcs(p, id)
			if js {
				err = enc.Encode(p)
			} else {
				if every > 0 {
					fmt.Fprint(w, "\x1b[H\x1b[2J")
				}
				err = printProcs(w, p)
			}
			if err != nil {
				return err
			}
		case seen && api.CodeOf(err) == "not-found":
			return nil // it has ended
		case !seen || !errors.Is(err, ErrLink) && api.CodeOf(err) != "busy" || time.Since(heard) > psPatience:
			return err
		}
		if every == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(every):
		}
	}
}

// vetProcs does not count on the server for what is safe to show.
func vetProcs(p *api.Procs, id string) {
	p.ID = id
	if n := len(p.Procs) - api.MaxProcs; n > 0 {
		p.Procs, p.More = p.Procs[:api.MaxProcs], p.More+n
	}
	if p.Procs == nil {
		p.Procs = []api.Proc{}
	}
	for i := range p.Procs {
		p.Procs[i].Command = api.CleanText(p.Procs[i].Command, api.MaxCommand)
	}
}

func printProcs(w io.Writer, p *api.Procs) error {
	t := tabwriter.NewWriter(w, 2, 4, 2, ' ', 0)
	fmt.Fprintln(t, "PID\tCORE\tCPU\tMEMORY\tFOR\tCOMMAND\t")
	depth := map[int]int{}
	for _, q := range p.Procs {
		d := 0
		if up, ok := depth[q.PPID]; ok && q.PPID != 0 {
			d = up + 1
		}
		depth[q.PID] = d
		fmt.Fprintf(t, "%d\t%d\t%d%%\t%d MB\t%s\t%s%s\t\n", q.PID, q.Core, q.CPUPct, q.RSSMB, time.Duration(q.Seconds)*time.Second, strings.Repeat("  ", min(d, 12)), short(q.Command, 100))
	}
	if p.More > 0 {
		fmt.Fprintf(t, "and %d more\n", p.More)
	}
	return t.Flush()
}
