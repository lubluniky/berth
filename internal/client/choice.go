package client

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// A file that berth up left out must stay out when the tree is sent again. The server
// remembers that with the box, so that another Mac knows it too. An older agent does not:
// for that the Mac that made the box has a file of its own.

// choice is what the server shall remember with a kept box.
func (o *RunOptions) choice() *api.Choice {
	if !o.Keep {
		return nil
	}
	return &api.Choice{Exclude: o.Exclude, Allow: o.Allow}
}

func choicePath(id string) (string, error) {
	d, err := cacheDir()
	return filepath.Join(d, "boxes", id+".json"), err
}

func (o *RunOptions) rememberBox(id string) {
	if !o.Keep {
		return
	}
	if err := saveChoice(id, o.choice()); err != nil {
		note("this Mac cannot remember what was left out: %v. If the server of %s has an older berth, repeat --exclude with berth push", err, id)
	}
}

func saveChoice(id string, ch *api.Choice) error {
	p, err := choicePath(id)
	if err != nil {
		return err
	}
	dir := filepath.Dir(p)
	old, _ := os.ReadDir(dir)
	for _, e := range old { // no box lives longer than a day
		if fi, err := e.Info(); err == nil && time.Since(fi.ModTime()) > 25*time.Hour {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	b, _ := json.Marshal(ch)
	return errors.Join(os.MkdirAll(dir, 0o700), os.WriteFile(p, b, 0o600))
}

// excludeLater makes a kept box remember what a push leaves out: on the server, or for an
// older agent on this Mac.
func excludeLater(ctx context.Context, c *Conn, id string, old *api.Choice, all []string) error {
	err := c.Call(ctx, 20*time.Second, "POST", "/v1/box/"+id+"/exclude", all, nil)
	if api.CodeOf(err) != "unsupported" {
		return err
	}
	ch := api.Choice{Exclude: all}
	if old != nil {
		ch.Allow = old.Allow
	}
	return saveChoice(id, &ch)
}

// boxChoice finds out what the tree of a box was sent with. It returns nothing if nobody
// knows; then a file could travel that somebody has left out.
func boxChoice(ctx context.Context, c *Conn, id string) (*api.Choice, error) {
	var b api.BoxInfo
	if err := c.Call(ctx, 20*time.Second, "GET", "/v1/box/"+id, nil, &b); err != nil {
		return nil, err
	}
	mine, err := savedChoice(id)
	if b.Choice == nil {
		return mine, err
	}
	if err != nil { // the server knows what stays out; what may travel has to be said again
		mine = nil
	}
	// A server may make the tree smaller, never larger: what looks like a key travels only if
	// somebody on this Mac has said so.
	ch := &api.Choice{Exclude: b.Choice.Exclude}
	if mine != nil {
		ch.Allow = mine.Allow
	}
	for _, p := range b.Choice.Allow {
		if !slices.Contains(ch.Allow, p) {
			note("%s was allowed when %s was made, but not on this Mac: if it may travel, say --allow %s", p, id, quote(p))
		}
	}
	return ch, nil
}

// savedChoice is what this Mac has written down about a box it made, or nothing.
func savedChoice(id string) (*api.Choice, error) {
	p, err := choicePath(id)
	if err != nil {
		return nil, err
	}
	j, err := os.ReadFile(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	ch := &api.Choice{}
	if err == nil {
		err = json.Unmarshal(j, ch)
	}
	return ch, err
}
