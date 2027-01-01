// Package client is the CLI side: it finds a server with room, sends the tree, follows
// the output and cleans up. There is no central node; every client asks every server.
package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

type Server struct {
	Name string `json:"name"`
	// Addr is where the agent listens on the tailnet, host:port. Empty: use Shell.
	Addr string `json:"addr,omitempty"`
	// Shell is a command that runs its last argument in a root-capable shell on the
	// server, such as ["ssh","root@host"]. It installs the agent, and is the way in for
	// daily work only when Addr is empty.
	Shell []string `json:"shell,omitempty"`
	// UseShell makes Shell the way in for daily work too, for days without Tailscale.
	UseShell bool `json:"use_shell,omitempty"`
}

type Choice = api.Choice

type Config struct {
	Client  string   `json:"client"` // name of this machine
	Servers []Server `json:"servers"`
	// Watched machines are only looked at. They are kept apart from the servers on purpose.
	Watched []Watched `json:"watched,omitempty"`
	// Labels are the names people see, by machine name. They are this machine's own.
	Labels map[string]string `json:"labels,omitempty"`
	// NoBoat turns the paid fallback off for this machine.
	NoBoat bool `json:"no_boat,omitempty"`
	// GPUVia is the Mac with the key of the Runpod account, by the name house.ReachMac knows. Empty on
	// that Mac itself.
	GPUVia string `json:"gpu_via,omitempty"`
	// Trees remembers --exclude and --allow of a project (berth run --remember).
	Trees map[string]Choice `json:"trees,omitempty"`

	pauses      pauses
	answerLimit time.Duration
	firstLimit  time.Duration
	path        string // the file it was read from, if there was one
}

func ConfigDir() string {
	if d := os.Getenv("BERTH_CONFIG_DIR"); d != "" {
		return d
	}
	h, _ := os.UserHomeDir()
	return filepath.Join(h, ".config", "berth")
}

func cacheDir() (string, error) {
	h, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	d := filepath.Join(h, ".cache", "berth")
	return d, os.MkdirAll(d, 0o700)
}

func Load() (*Config, error) { return load(filepath.Join(ConfigDir(), "config.json")) }

func load(path string) (*Config, error) {
	c := &Config{}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		c.Client = hostName()
		return c, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("config.json: %w", err)
	}
	if c.Client == "" {
		c.Client = hostName()
	}
	for _, s := range c.Servers {
		if !api.NameRe.MatchString(s.Name) || s.Addr == "" && len(s.Shell) == 0 {
			return nil, fmt.Errorf("config.json: server %q is incomplete", s.Name)
		}
	}
	for _, w := range c.Watched {
		if !api.NameRe.MatchString(w.Name) || !sshDest.MatchString(w.SSH) || c.Server(w.Name) != nil {
			return nil, fmt.Errorf("config.json: watched machine %q is incomplete or also a server", w.Name)
		}
	}
	c.path = path
	return c, nil
}

// again reads the file once more. A missing one is an error here: the list was not emptied.
func (c *Config) again() (*Config, error) {
	if c.path == "" {
		return nil, os.ErrNotExist
	}
	n, err := load(c.path)
	if err == nil && n.path == "" {
		err = os.ErrNotExist
	}
	return n, err
}

func (c *Config) Save() error {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(ConfigDir(), 0o700); err != nil {
		return err
	}
	_, err = agent.WriteFileAtomic(filepath.Join(ConfigDir(), "config.json"), append(b, '\n'), 0o600)
	return err
}

func (c *Config) Server(name string) *Server {
	i := slices.IndexFunc(c.Servers, func(s Server) bool { return s.Name == name })
	if i < 0 {
		return nil
	}
	return &c.Servers[i]
}

// ServerOf finds the server in a box id such as bear-7f3k2m or bear-7f3k2m.2.
func (c *Config) ServerOf(id string) (*Server, error) {
	if !api.IDRe.MatchString(id) {
		return nil, fmt.Errorf("%q is not a task id (berth status shows them)", id)
	}
	base, _, _ := strings.Cut(id, ".")
	name := base[:strings.LastIndex(base, "-")]
	if s := c.Server(name); s != nil {
		return s, nil
	}
	return nil, c.unknown(name)
}

func hostName() string {
	h, _ := os.Hostname()
	h, _, _ = strings.Cut(strings.ToLower(h), ".")
	var b strings.Builder
	for _, r := range h {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' && b.Len() > 0 {
			b.WriteRune(r)
		}
	}
	if s := b.String(); api.NameRe.MatchString(s) {
		return s
	}
	return "mac"
}
