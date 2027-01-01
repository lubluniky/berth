package client

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// Watched is a machine berth only looks at. These live in a list of their own, which the
// code that places, stops and sets up things never reads: no flag or mistake turns one
// into a server that gets tasks.
type Watched struct {
	Name string `json:"name"`
	SSH  string `json:"ssh"` // user@host, ssh://user@host:port or a name from ~/.ssh/config
}

const (
	watchEvery   = 10 * time.Second // between two readings
	watchFresh   = 25 * time.Second // a reading this young needs no new connection
	watchTimeout = 6 * time.Second  // for one reading, connecting included
	glanceLimit  = 3 * time.Second  // the same when somebody waits for a single picture
	watchStale   = 40 * time.Second // numbers this old are no news any more
	watchRenew   = 25 * time.Minute // a connection is made anew before the far side ends it
	// A machine that refused or was silent is left alone, longer every time: failed
	// logins in a row could get this Mac banned there.
	watchRetry    = 30 * time.Second
	watchRetryMax = 5 * time.Minute
)

// A machine that has been asked and may still answer in time is not out of reach yet.
const (
	noAnswerYet = "no answer yet"
	connecting  = "connecting"
)

var sshBin = "ssh"

var sshDest = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/@\[\]-]{0,200}$`)

func (c *Config) watched(name string) *Watched {
	i := slices.IndexFunc(c.Watched, func(w Watched) bool { return w.Name == name })
	if i < 0 {
		return nil
	}
	return &c.Watched[i]
}

// unknown explains why there is no server of that name.
func (c *Config) unknown(name string) error {
	if c.watched(name) != nil {
		return exitf(ExitUsage, "%s is only watched: berth never runs or changes anything there (to forget it: berth server unwatch %s)", name, name)
	}
	return exitf(ExitUsage, "server %q is not in the config of this machine", name)
}

// watchScript answers every number on its input with one reading that starts with the same
// number, and ends with the input. It writes nothing, needs no root, and only numbers leave
// the machine. The shell itself reads /proc; df and tail are the only processes.
const watchScript = `LC_ALL=C; export LC_ALL
num() { case $1 in ""|*[!0-9]*) echo 0 ;; *) echo "$1" ;; esac; }
while read -r q; do
case $q in ""|*[!0-9]*) exit ;; esac
n=0; c=
while read -r k v; do case $k in cpu) c=$v ;; cpu[0-9]*) n=$((n+1)) ;; *) break ;; esac; done </proc/stat
t=0; a=0
while read -r k v _; do case $k in MemTotal:) t=$v ;; MemAvailable:) a=$v; break ;; esac; done </proc/meminfo
set -- $(df -kP / | tail -n 1)
case $c in ""|*[!0-9\ ]*) c=0 ;; esac
echo "berth $q $n $(num "$t") $(num "$a") $(num "$2") $(num "$4") $c"
done 2>/dev/null`

// watchCommand bounds the script in time as well: when a Mac falls asleep, the far side may
// not learn for hours that the connection is dead.
var watchCommand = "if command -v timeout >/dev/null 2>&1; then exec timeout 1800 sh -c " + quote(watchScript) +
	"; else exec sh -c " + quote(watchScript) + "; fi"

// reading is one line of watchScript.
type reading struct {
	n                                            int64 // number of the question it answers
	cpus, memTotal, memFree, diskTotal, diskFree int64 // kB
	idle, busy                                   int64 // ticks since boot
}

func parseReading(l string) (r reading, ok bool) {
	f := strings.Fields(l)
	if len(f) < 7+8 || len(f) > 7+20 || f[0] != "berth" {
		return r, false
	}
	n := make([]int64, len(f)-1)
	for i, s := range f[1:] {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil || v < 0 || v > 1<<50 {
			return r, false
		}
		n[i] = v
	}
	r = reading{n: n[0], cpus: n[1], memTotal: n[2], memFree: n[3], diskTotal: n[4], diskFree: n[5]}
	for i, v := range n[6:] {
		switch i {
		case 3, 4: // idle and waiting for the disk
			r.idle += v
		case 8, 9: // guest time is already in user time
		default:
			r.busy += v
		}
	}
	return r, r.cpus > 0 && r.cpus <= 4096 && r.memTotal > 0 && r.memTotal >= r.memFree && r.diskTotal >= r.diskFree
}

// machine turns two readings into numbers; the load is what happened between them.
func (r reading) machine(old reading, name string) api.Machine {
	m := api.Machine{Name: name, Kind: "watched", State: "online", LastSeenMS: time.Now().UnixMilli(),
		CPUTotal: int(r.cpus), MemTotalMB: int(r.memTotal >> 10), MemUsedMB: int((r.memTotal - r.memFree) >> 10),
		DiskTotalGB: int(r.diskTotal >> 20), DiskUsedGB: int((r.diskTotal - r.diskFree) >> 20)}
	if busy, idle := r.busy-old.busy, r.idle-old.idle; busy >= 0 && idle >= 0 && busy+idle > 0 {
		m.CPUUsed = float64(int(100*float64(r.cpus)*float64(busy)/float64(busy+idle))) / 100
	}
	return m
}

// watchLink is one ssh connection with watchScript at its end.
type watchLink struct {
	cmd   *exec.Cmd
	in    io.WriteCloser
	lines chan string
	errb  limited
	last  reading
	some  bool
	asked int64
	since time.Time
}

func openWatch(ctx context.Context, w Watched) (*watchLink, error) {
	l := &watchLink{lines: make(chan string, 1), since: time.Now()}
	l.errb.b = &bytes.Buffer{}
	l.cmd = exec.CommandContext(ctx, sshBin, "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o", "ConnectionAttempts=1",
		"-o", "StrictHostKeyChecking=yes", "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2",
		"-o", "ForwardAgent=no", "-o", "ForwardX11=no", "-o", "ClearAllForwardings=yes", "-o", "PermitLocalCommand=no",
		"-o", "ControlMaster=no", "-o", "ControlPath=none", "--", w.SSH, watchCommand)
	l.cmd.Stderr = &l.errb
	l.cmd.WaitDelay = time.Second
	in, err := l.cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := l.cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := l.cmd.Start(); err != nil {
		return nil, err
	}
	l.in = in
	go func() {
		defer close(l.lines)
		s := bufio.NewScanner(io.LimitReader(out, 1<<30))
		s.Buffer(make([]byte, 4096), 4096)
		for s.Scan() {
			if strings.HasPrefix(s.Text(), "berth ") { // a login banner is not ours
				l.lines <- s.Text()
			}
		}
	}()
	return l, nil
}

func (l *watchLink) close() {
	_ = l.in.Close()
	_ = l.cmd.Process.Kill()
	go func() {
		for range l.lines {
		}
	}()
	_ = l.cmd.Wait() // closes our end of the pipe, even if a child of ssh still holds the other
}

func (l *watchLink) ask(ctx context.Context) (reading, error) {
	l.asked++
	if _, err := fmt.Fprintln(l.in, l.asked); err != nil {
		return reading{}, errors.New("the connection is gone")
	}
	select {
	case s, open := <-l.lines:
		if !open {
			return reading{}, errors.New("the connection is gone")
		}
		// An answer to another question would show old numbers as new ones.
		if r, ok := parseReading(s); ok && r.n == l.asked {
			return r, nil
		}
		return reading{}, errors.New("the answer makes no sense")
	case <-ctx.Done():
		return reading{}, errors.New("no answer")
	}
}

// next is one reading. The first on a connection takes a second more: load needs two.
func (l *watchLink) next(ctx context.Context, name string) (api.Machine, error) {
	if !l.some {
		r, err := l.ask(ctx)
		if err != nil {
			return api.Machine{}, err
		}
		l.last, l.some = r, true
		select {
		case <-ctx.Done():
			return api.Machine{}, errors.New("no answer")
		case <-time.After(time.Second):
		}
	}
	r, err := l.ask(ctx)
	if err != nil {
		return api.Machine{}, err
	}
	m := r.machine(l.last, name)
	l.last = r
	return m, nil
}

// why says in our own words what went wrong: ssh would name the address of the machine.
func (l *watchLink) why(err error) (msg, code string) {
	s := l.errb.b.String()
	switch {
	case strings.Contains(s, "Permission denied"), strings.Contains(s, "Too many authentication"):
		return "ssh: this machine is not let in", "denied"
	case strings.Contains(s, "Host key verification failed"), strings.Contains(s, "REMOTE HOST IDENTIFICATION"):
		return "ssh: the key of the server is not the known one", "denied"
	case strings.Contains(s, "Could not resolve"):
		return "ssh: no such host", "unreachable"
	}
	return "ssh: " + err.Error(), "unreachable"
}

// sight is the last thing known about a watched machine, kept for other berth processes.
type sight struct {
	Via     string      `json:"via"` // fingerprint of Watched.SSH: no addresses in the cache
	Machine api.Machine `json:"machine"`
	TriedMS int64       `json:"tried_ms"`
	Fails   int         `json:"fails"`
}

func (s *sight) age() time.Duration { return time.Since(time.UnixMilli(s.TriedMS)) }

// rest is how long to leave the machine alone from the last try on.
func (s *sight) rest() time.Duration {
	if s.Fails == 0 {
		return watchFresh
	}
	return min(watchRetryMax, watchRetry<<min(s.Fails-1, 4))
}

func via(w Watched) string {
	h := sha256.Sum256([]byte(w.SSH))
	return hex.EncodeToString(h[:8])
}

func sightPath(name string) string {
	d, err := cacheDir()
	if err != nil {
		return ""
	}
	return filepath.Join(d, "watched-"+name+".json")
}

func loadSight(w Watched) sight {
	s := sight{}
	b, _ := os.ReadFile(sightPath(w.Name))
	if json.Unmarshal(b, &s) != nil || s.Via != via(w) || s.age() < 0 {
		s = sight{Via: via(w)}
	}
	s.Machine.Name, s.Machine.Kind = w.Name, "watched"
	if s.Machine.State == "" || s.Fails == 0 && s.age() > watchStale {
		s.Machine.State, s.Machine.Error, s.Machine.ErrorCode = "offline", noAnswerYet, connecting
	}
	return s
}

func (s *sight) save() {
	if p := sightPath(s.Machine.Name); p != "" {
		b, _ := json.Marshal(s)
		_, _ = agent.WriteFileAtomic(p, b, 0o600)
	}
}

// knock lets one berth process at a time connect to a machine: several of them failing at
// once would look like an attack there. When another one was faster, its result is taken
// over and ok is false.
func (s *sight) knock(ctx context.Context, w Watched, limit time.Duration) (done func(), ok bool) {
	p := sightPath(w.Name)
	if p == "" {
		return func() {}, true
	}
	f, err := os.OpenFile(p+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return func() {}, true
	}
	for end := time.Now().Add(limit); syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil; {
		if ctx.Err() != nil || time.Now().After(end) {
			f.Close()
			*s = loadSight(w)
			return nil, false
		}
		time.Sleep(50 * time.Millisecond)
	}
	if now := loadSight(w); now.TriedMS > s.TriedMS {
		if *s = now; s.Fails > 0 && s.age() < s.rest() {
			f.Close()
			return nil, false
		}
	}
	return func() { f.Close() }, true
}

// look takes one reading over l, or over a new connection, and notes the outcome.
func (s *sight) look(ctx context.Context, w Watched, l *watchLink, limit time.Duration) *watchLink {
	if l == nil {
		done, ok := s.knock(ctx, w, limit)
		if !ok {
			return nil
		}
		defer done()
	}
	once, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var err error
	if l == nil {
		l, err = openWatch(ctx, w)
	}
	var m api.Machine
	if err == nil {
		m, err = l.next(once, w.Name)
	}
	if ctx.Err() != nil {
		if l != nil {
			l.close()
		}
		return nil
	}
	s.TriedMS = time.Now().UnixMilli()
	if err == nil {
		s.Machine, s.Fails = m, 0
		s.save()
		return l
	}
	s.Fails++
	msg, code := "ssh does not start", "unreachable"
	if l != nil {
		l.close()
		msg, code = l.why(err)
	}
	s.Machine.State, s.Machine.Error, s.Machine.ErrorCode = "offline", msg, code
	s.save()
	return nil
}

// glance is for a single `berth status`: what another berth has just seen is good enough.
func glance(ctx context.Context, w Watched) api.Machine {
	s := loadSight(w)
	if s.age() < s.rest() {
		return s.Machine
	}
	if l := s.look(ctx, w, nil, glanceLimit); l != nil {
		l.close()
	}
	return s.Machine
}

// keepWatching reads one machine until ctx ends, over one connection, and hands every
// result to put. It is alone in its goroutine: a silent machine holds up nobody.
func keepWatching(ctx context.Context, w Watched, put func(api.Machine)) {
	s := loadSight(w)
	put(s.Machine)
	if s.Fails > 0 { // starting berth again and again must not mean knocking again and again
		select {
		case <-ctx.Done():
			return
		case <-time.After(s.rest() - s.age()):
		}
	}
	var l *watchLink
	for {
		had := l != nil
		if had && time.Since(l.since) > watchRenew {
			l.close()
			l = nil
		}
		l = s.look(ctx, w, l, watchTimeout)
		if ctx.Err() != nil {
			if l != nil {
				l.close()
			}
			return
		}
		put(s.Machine)
		pause := watchEvery
		if l == nil && !(had && s.Fails == 1) { // a connection that broke is made anew at once
			pause = s.rest()
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
	}
}

// sameHost says whether two ssh destinations lead to one machine, whatever they are called.
// It asks the ssh settings and the name service, not the machines.
func sameHost(ctx context.Context, a, b string) bool {
	if a == b {
		return true
	}
	where := func(dest string) (hosts []string) {
		if !sshDest.MatchString(dest) {
			return nil
		}
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		out, _ := exec.CommandContext(ctx, sshBin, "-G", "--", dest).Output()
		for l := range strings.Lines(string(out)) {
			if h, ok := strings.CutPrefix(strings.TrimSpace(l), "hostname "); ok {
				ips, _ := net.DefaultResolver.LookupHost(ctx, h)
				return append(ips, h)
			}
		}
		return nil
	}
	other := where(b)
	return slices.ContainsFunc(where(a), func(h string) bool { return slices.Contains(other, h) })
}

// watchedAt finds the watched machine a way in leads to.
func (c *Config) watchedAt(ctx context.Context, shell []string) *Watched {
	for i, w := range c.Watched {
		if len(shell) > 0 && sameHost(ctx, shell[len(shell)-1], w.SSH) {
			return &c.Watched[i]
		}
	}
	return nil
}

// AddWatched adds a machine to look at. Nothing is installed or changed there.
func AddWatched(ctx context.Context, cfg *Config, name, ssh string) error {
	switch {
	case !api.NameRe.MatchString(name):
		return exitf(ExitUsage, "name %q: lowercase letters, digits and dashes", name)
	case !sshDest.MatchString(ssh):
		return exitf(ExitUsage, "say how to get in: --ssh user@host or a name from ~/.ssh/config")
	case cfg.Server(name) != nil || name == cfg.Client:
		return exitf(ExitUsage, "%s is already a machine of the fleet", name)
	}
	for _, srv := range cfg.Servers {
		if len(srv.Shell) > 1 && sameHost(ctx, srv.Shell[len(srv.Shell)-1], ssh) {
			return exitf(ExitUsage, "this is the server %s, which gets tasks: it is in the status already", srv.Name)
		}
	}
	w := Watched{Name: name, SSH: ssh}
	s := loadSight(w)
	if s.Fails > 0 && s.age() < s.rest() {
		return fmt.Errorf("nothing is saved: %s; the next try is possible in %d s", s.Machine.Error, int((s.rest()-s.age()).Seconds())+1)
	}
	l := s.look(ctx, w, nil, 2*watchTimeout)
	if l == nil {
		return fmt.Errorf("nothing is saved: %s", s.Machine.Error)
	}
	l.close()
	if old := cfg.watched(name); old != nil {
		*old = w
	} else {
		cfg.Watched = append(cfg.Watched, w)
	}
	if err := cfg.Save(); err != nil {
		return err
	}
	m := s.Machine
	note("%s is watched: %d cores, %d GB memory, %d GB disk. It never gets tasks", name, m.CPUTotal, m.MemTotalMB>>10, m.DiskTotalGB)
	return nil
}

// Unwatch forgets a watched machine. There is nothing to clean up on it.
func Unwatch(cfg *Config, name string) error {
	if cfg.watched(name) == nil {
		return exitf(ExitUsage, "%s is not watched", name)
	}
	cfg.Watched = slices.DeleteFunc(cfg.Watched, func(w Watched) bool { return w.Name == name })
	if err := cfg.Save(); err != nil {
		return err
	}
	_ = os.Remove(sightPath(name))
	note("%s is no longer watched", name)
	return nil
}
