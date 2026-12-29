package client

import (
	"context"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lubluniky/berth/internal/api"
)

// A label is how this Mac shows a machine to people. Commands take the name as before, and
// a label never leaves this Mac.

const labelMax = 24

// checkLabel refuses what would look like another text than it is, or like none.
func checkLabel(l string) error {
	if !utf8.ValidString(l) {
		return errors.New("a label must be valid UTF-8")
	}
	if utf8.RuneCountInString(l) > labelMax {
		return errors.New("a label has 24 characters at most")
	}
	seen := false
	for _, r := range l {
		// Cf holds the marks that hide text or turn it around.
		if unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) {
			return errors.New("a label must not have control or invisible characters")
		}
		seen = seen || !unicode.IsSpace(r)
	}
	if !seen {
		return errors.New("a label must not be empty")
	}
	return nil
}

// label is what to show for a machine, or nothing. A bad one, written into config.json by
// hand, is as good as none: nobody loses the fleet over it.
func (c *Config) label(name string) string {
	if l := c.Labels[name]; checkLabel(l) == nil {
		return l
	}
	return ""
}

// SetLabel changes how name is shown on this machine; an empty label takes it away.
func SetLabel(ctx context.Context, cfg *Config, name, label string) error {
	if !api.NameRe.MatchString(name) {
		return exitf(ExitUsage, "%q is not a machine name (berth status shows them)", name)
	}
	label = strings.TrimSpace(label)
	if label == "" {
		if _, ok := cfg.Labels[name]; !ok {
			note("%s has no label", name)
			return nil
		}
		delete(cfg.Labels, name)
		if err := cfg.Save(); err != nil {
			return err
		}
		note("%s is shown by its name again", name)
		return nil
	}
	if err := checkLabel(label); err != nil {
		return exitf(ExitUsage, "%w", err)
	}
	for other, l := range cfg.Labels {
		if other != name && strings.EqualFold(l, label) {
			return exitf(ExitUsage, "%s is already shown as %s", other, l)
		}
	}
	// Two machines that look the same are how somebody takes the wrong one out of work.
	known := cfg.knows(name)
	if !known || label != name && api.NameRe.MatchString(strings.ToLower(label)) {
		for _, m := range Snapshot(ctx, cfg).Machines {
			known = known || m.Name == name
			if m.Name != name && strings.EqualFold(m.Name, label) {
				return exitf(ExitUsage, "%s is the name of another machine", m.Name)
			}
		}
	}
	if cfg.Labels == nil {
		cfg.Labels = map[string]string{}
	}
	cfg.Labels[name] = label
	if err := cfg.Save(); err != nil {
		return err
	}
	note("%s is shown as %s on this machine", name, label)
	if !known {
		note("no machine called %s is known right now: check the name with berth status", name)
	}
	return nil
}

func (c *Config) knows(name string) bool {
	return name == c.Client || c.Server(name) != nil || c.watched(name) != nil
}

// refreshLabels lets a running berth status --watch show a label that was just given.
func (c *Config) refreshLabels() {
	if n, err := Load(); err == nil {
		c.Labels = n.Labels
	}
}
