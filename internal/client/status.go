package client

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

// view remembers the last answer of every server.
type view struct {
	mu   sync.Mutex
	last map[string]*api.ServerStatus
	seen map[string]api.Machine
	gpus []api.GPU
	warn []api.GPUWarning // about gpus
	rec  *record          // only with --watch
}

func newView(cfg *Config) *view {
	v := &view{last: map[string]*api.ServerStatus{}, seen: map[string]api.Machine{}}
	old := map[string]api.Machine{}
	if d, err := cacheDir(); err == nil {
		b, _ := os.ReadFile(filepath.Join(d, "seen.json"))
		_ = json.Unmarshal(b, &old)
	}
	for _, s := range cfg.Servers {
		m := old[s.Name] // what it was like when it last answered
		m.Name, m.Kind, m.State, m.Error, m.ErrorCode = s.Name, "server", "offline", noAnswerYet, connecting
		m.CPUUsed, m.CPUReserved, m.MemReserved, m.DiskReserved = 0, 0, 0, 0
		nothingFree(&m)
		v.seen[s.Name] = m
	}
	for _, w := range cfg.Watched {
		v.seen[w.Name] = loadSight(w).Machine
	}
	return v
}

// nothingFree: a server that does not answer gives no task anything. One whose agent never
// said what is free stays so.
func nothingFree(m *api.Machine) {
	if m.Free != nil {
		m.Free = &api.Free{}
	}
	m.OnlyFor = nil
}

func (v *view) put(m api.Machine) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.seen[m.Name] = m
}

func (v *view) putGPUs(l []api.GPU, warn []api.GPUWarning) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.gpus, v.warn = l, warn
}

// remember keeps the size and last answer of every server for the next run.
func (v *view) remember() {
	d, err := cacheDir()
	if err != nil {
		return
	}
	v.mu.Lock()
	b, _ := json.Marshal(v.seen)
	v.mu.Unlock()
	_, _ = agent.WriteFileAtomic(filepath.Join(d, "seen.json"), b, 0o600)
}

// answerTimeout is how long a server may take before it counts as offline. A new login to a
// busy server far away takes 2 to 5 seconds, and sometimes more.
func (cfg *Config) answerTimeout() time.Duration { return cmp.Or(cfg.answerLimit, 10*time.Second) }

// firstPicture is how long the first picture of Watch waits for the servers: one that is down
// must not hold it up. The question goes on, and until it ends the server is "connecting".
func (cfg *Config) firstPicture() time.Duration { return cmp.Or(cfg.firstLimit, 5*time.Second) }

func (v *view) poll(ctx context.Context, c *Conn, timeout time.Duration) {
	t := time.Now()
	var s *api.ServerStatus
	var err error
	if v.rec == nil {
		s, err = c.Status(ctx, timeout, "")
	} else {
		s, err = c.StatusSince(ctx, timeout, v.rec.moment(c.Server.Name))
	}
	if ctx.Err() != nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	m := v.seen[c.Server.Name]
	if err != nil {
		// Keep the last numbers, but say that they are old. What ran there may still
		// run, so its boxes stay in the picture too.
		m.State, m.Error, m.ErrorCode = "offline", err.Error(), "unreachable"
		if api.CodeOf(err) == "denied" {
			m.ErrorCode = "denied"
		}
		nothingFree(&m)
		v.seen[c.Server.Name] = m
		return
	}
	vet(s, c.Server.Name)
	m = s.Machine
	m.Kind, m.Self = "server", false
	m.LatencyMS = time.Since(t).Milliseconds()
	m.LastSeenMS = time.Now().UnixMilli() // our clock: the server's may differ
	v.seen[c.Server.Name] = m
	v.last[c.Server.Name] = s
	if v.rec != nil {
		v.rec.take(c.Server.Name, s)
	}
}

// vet keeps a server to its own affairs: it may not speak about tasks and names of others.
func vet(s *api.ServerStatus, name string) {
	s.Machine.Name = name
	s.Boxes = slices.DeleteFunc(s.Boxes, func(b api.Box) bool { return !ownID(b.ID, name) })
	s.History = slices.DeleteFunc(s.History, func(d api.Done) bool { return !ownID(d.ID, name) })
	s.Clients = slices.DeleteFunc(s.Clients, func(m api.Machine) bool { return !api.NameRe.MatchString(m.Name) })
	s.Boxes, s.History = s.Boxes[:min(len(s.Boxes), 1000)], s.History[:min(len(s.History), 200)]
	s.Queue, s.Clients = s.Queue[:min(len(s.Queue), 1000)], s.Clients[:min(len(s.Clients), 100)]
	now := time.Now().UnixMilli()
	for i := range s.Boxes {
		s.Boxes[i].Machine, s.Boxes[i].Client = name, clientName(s.Boxes[i].Client)
	}
	for i := range s.Queue {
		s.Queue[i].Client = clientName(s.Queue[i].Client)
	}
	for i := range s.History {
		s.History[i].Machine, s.History[i].Client = name, clientName(s.History[i].Client)
	}
	for i := range s.Clients {
		m := &s.Clients[i]
		m.Kind, m.Class, m.Self, m.LastSeenMS = "launcher", "", false, min(m.LastSeenMS, now)
	}
}

func clientName(n string) string {
	if api.NameRe.MatchString(n) {
		return n
	}
	return "unknown"
}

func (v *view) snapshot(cfg *Config, self api.Machine, online map[string]bool, interval time.Duration) *api.Snapshot {
	v.mu.Lock()
	defer v.mu.Unlock()
	s := &api.Snapshot{Schema: api.Schema, TimeMS: time.Now().UnixMilli(), IntervalMS: interval.Milliseconds(),
		Machines: []api.Machine{}, Boxes: []api.Box{}, Queue: []api.Waiter{}, History: []api.Done{}, GPUs: append([]api.GPU{}, v.gpus...),
		GPUWarnings: append([]api.GPUWarning{}, v.warn...)}
	macs := map[string]api.Machine{}
	queue := map[string]int{}
	for _, srv := range cfg.Servers {
		s.Machines = append(s.Machines, v.seen[srv.Name])
		st := v.last[srv.Name]
		if st == nil {
			continue
		}
		s.Boxes = append(s.Boxes, st.Boxes...)
		s.History = append(s.History, st.History...)
		for _, m := range st.Clients {
			if m.Name != self.Name && cfg.Server(m.Name) == nil && cfg.watched(m.Name) == nil && m.LastSeenMS > macs[m.Name].LastSeenMS {
				macs[m.Name] = m
			}
		}
		if v.seen[srv.Name].State == "offline" {
			continue // nobody can still be waiting there
		}
		for _, w := range st.Queue {
			if i, ok := queue[w.RequestID]; ok { // one task waits at several servers
				s.Queue[i].Machines = append(s.Queue[i].Machines, srv.Name)
				s.Queue[i].SinceMS = min(s.Queue[i].SinceMS, w.SinceMS)
				s.Queue[i].Coming = s.Queue[i].Coming && w.Coming // else they are there somewhere
				continue
			}
			queue[w.RequestID] = len(s.Queue)
			w.Machines = []string{srv.Name}
			s.Queue = append(s.Queue, w)
		}
	}
	for _, w := range cfg.Watched {
		m := v.seen[w.Name]
		if m.State == "online" && time.Since(time.UnixMilli(m.LastSeenMS)) > watchStale {
			m.State, m.Error, m.ErrorCode = "offline", "no news from this machine", "silent"
		}
		s.Machines = append(s.Machines, m)
	}
	if self.Name != "" {
		s.Machines = append(s.Machines, self)
	}
	names := make([]string, 0, len(macs))
	for n := range macs {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, n := range names {
		m := macs[n]
		up, known := online[m.Node]
		since := time.UnixMilli(m.LastSeenMS)
		switch {
		case known && !up:
			m.State, m.Error, m.ErrorCode = "offline", "asleep or off, last heard "+since.Format("02.01 15:04"), "asleep"
		case time.Since(since) > 90*time.Second:
			// Up or not: its numbers are old, and somebody should look why.
			m.State, m.Error, m.ErrorCode = "offline", "berth there is silent since "+since.Format("02.01 15:04"), "silent"
		}
		s.Machines = append(s.Machines, m)
	}
	for i := range s.Machines { // always our own: what a server says about labels is ignored
		s.Machines[i].Label = cfg.label(s.Machines[i].Name)
	}
	slices.SortStableFunc(s.Boxes, func(a, b api.Box) int { return cmp.Compare(a.CreatedMS, b.CreatedMS) })
	slices.SortStableFunc(s.Queue, func(a, b api.Waiter) int { return cmp.Compare(a.SinceMS, b.SinceMS) })
	slices.SortStableFunc(s.History, func(a, b api.Done) int { return cmp.Compare(b.FinishedMS, a.FinishedMS) })
	if len(s.History) > 200 {
		s.History = s.History[:200]
	}
	return s
}

// Snapshot asks every server once.
func Snapshot(ctx context.Context, cfg *Config) *api.Snapshot {
	v := newView(cfg)
	var self api.Machine
	var online map[string]bool
	var wg sync.WaitGroup
	wg.Go(func() { self, online = thisMachine(ctx, cfg.Client) })
	for _, w := range cfg.Watched {
		wg.Go(func() { v.put(glance(ctx, w)) })
	}
	wg.Go(func() { v.putGPUs(gpuGlance(ctx, cfg, glanceLimit)) })
	each(cfg.Servers, func(_ int, s Server) {
		c := Dial(s, cfg.Client)
		defer c.Close()
		v.poll(ctx, c, cfg.answerTimeout())
	})
	wg.Wait()
	v.remember()
	return v.snapshot(cfg, self, online, 0)
}

// Watch prints a snapshot per interval, one JSON object per line, until w breaks.
func Watch(ctx context.Context, cfg *Config, w io.Writer, interval time.Duration) error {
	v := newView(cfg)
	v.rec = newRecord()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	var self api.Machine
	var online map[string]bool
	var first sync.WaitGroup
	late := make(chan struct{}, 1) // a server has answered, or failed to, after the first picture
	for _, s := range cfg.Servers {
		first.Add(1)
		go func() {
			c := Dial(s, cfg.Client)
			defer c.Close()
			wait := time.AfterFunc(cfg.firstPicture(), first.Done)
			v.poll(ctx, c, cfg.answerTimeout())
			if wait.Stop() {
				first.Done()
			} else {
				select {
				case late <- struct{}{}:
				default: // one picture is enough for all of them
				}
			}
			var reported time.Time
			for {
				if time.Since(reported) > 30*time.Second {
					mu.Lock()
					m := self
					mu.Unlock()
					if m.Name != "" && c.Call(ctx, 5*time.Second, "POST", "/v1/client", m, nil) == nil {
						reported = time.Now()
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(interval):
				}
				v.poll(ctx, c, cfg.answerTimeout())
			}
		}()
	}
	for _, w := range cfg.Watched {
		first.Add(1)
		seen := sync.OnceFunc(first.Done)
		time.AfterFunc(2*time.Second, seen) // the picture does not wait for it any longer
		go keepWatching(ctx, w, func(m api.Machine) {
			v.put(m)
			if m.State == "online" || m.LastSeenMS > 0 || m.Error != noAnswerYet {
				seen()
			}
		})
	}
	first.Add(1)
	gpusSeen := sync.OnceFunc(first.Done)
	time.AfterFunc(2*time.Second, gpusSeen)
	go func() {
		for {
			v.putGPUs(gpuGlance(ctx, cfg, 25*time.Second))
			gpusSeen()
			select {
			case <-ctx.Done():
				return
			case <-time.After(gpuLook / 3): // the picture itself knows when it is too old
			}
		}
	}()
	first.Add(1)
	go func() {
		// This machine's own numbers cost a few processes, so they come less often.
		for i := 0; ; i++ {
			m, on := thisMachine(ctx, cfg.Client)
			mu.Lock()
			self, online = m, on
			mu.Unlock()
			if i == 0 {
				first.Done()
			} else if i%6 == 1 {
				v.remember()
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(max(10*time.Second, interval)):
			}
		}
	}()
	first.Wait()
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		mu.Lock()
		m, on := self, online
		mu.Unlock()
		cfg.refreshLabels()
		s := v.snapshot(cfg, m, on, interval)
		s.Tracks = v.rec.news(func(name string) bool { return cfg.Server(name) == nil && cfg.watched(name) == nil })
		if err := enc.Encode(s); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-late:
		case <-t.C:
		}
	}
}

// tailscaleStatus reads the local daemon; on a Mac only its CLI can reach it.
func tailscaleStatus(ctx context.Context) (*tsStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	st := &tsStatus{}
	if _, err := os.Stat(agent.TailscaledSocket); err == nil {
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://local-tailscaled.sock/localapi/v0/status", nil)
		c := agent.TailscaleClient(agent.TailscaledSocket)
		defer c.CloseIdleConnections()
		res, err := c.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		return st, json.NewDecoder(res.Body).Decode(st)
	}
	out, err := tailscaleCLI(ctx, "status", "--json")
	if err != nil {
		return nil, err
	}
	return st, json.Unmarshal(out, st)
}

type tsNode struct {
	ID     string
	UserID int64
	Online bool
	Tags   []string

	TailscaleIPs []netip.Addr
}

type tsStatus struct {
	BackendState string
	Self         *tsNode
	Peer         map[string]*tsNode
	User         map[string]struct{ LoginName string }
}

// thisMachine describes the machine we are on, and which others its Tailscale can see.
func thisMachine(ctx context.Context, name string) (api.Machine, map[string]bool) {
	var m api.Machine
	online := map[string]bool{}
	var st *tsStatus
	var wg sync.WaitGroup
	wg.Go(func() { m = selfMachine(name) })
	wg.Go(func() { st, _ = tailscaleNow(ctx) })
	wg.Wait()
	if st == nil {
		return m, online
	}
	if st.Self != nil {
		m.Node = st.Self.ID
	}
	if st.BackendState == "Running" {
		for _, p := range st.Peer {
			online[p.ID] = p.Online
		}
	}
	return m, online
}

// SelfPeer describes this machine the way servers recognise it.
func SelfPeer(ctx context.Context, name string) (agent.Peer, error) {
	st, err := tailscaleStatus(ctx)
	if err != nil {
		return agent.Peer{}, fmt.Errorf("cannot ask Tailscale on this machine: %w", err)
	}
	if st.BackendState != "Running" || st.Self == nil {
		return agent.Peer{}, errors.New("Tailscale is not connected on this machine")
	}
	if len(st.Self.Tags) > 0 {
		return agent.Peer{}, errors.New("this machine is tagged in Tailscale and so has no owner: servers would refuse it")
	}
	login := st.User[fmt.Sprint(st.Self.UserID)].LoginName
	if login == "" || st.Self.ID == "" {
		return agent.Peer{}, errors.New("Tailscale did not say who owns this machine")
	}
	return agent.Peer{Name: name, Node: st.Self.ID, Login: login}, nil
}

// Print is the human view.
func Print(w io.Writer, s *api.Snapshot, history int) {
	now := time.UnixMilli(s.TimeMS)
	ago := func(ms int64) string {
		if ms == 0 {
			return "-"
		}
		return max(0, now.Sub(time.UnixMilli(ms))).Round(time.Second).String()
	}
	t := tabwriter.NewWriter(w, 2, 4, 2, ' ', 0)
	fmt.Fprintln(t, "MACHINE\tSTATE\tCORES FREE\tMEMORY FREE\tDISK FREE\tLOAD\t")
	for _, m := range s.Machines {
		name := m.Name
		if m.Label != "" {
			name += " (" + m.Label + ")"
		}
		state := m.State
		if m.MemoryStep > 0 {
			state += fmt.Sprintf(" (memory step %d%%)", m.MemoryStep)
		}
		if m.Class == "guest" {
			state += " (guest)"
		}
		if m.Error != "" {
			state += ": " + short(m.Error, 60)
		} else if o := m.OnlyFor; o != nil {
			state += fmt.Sprintf(" for all but %s, %d others left", clean(o.Agent), o.Others)
		}
		state = short(state, 90)
		if m.Kind == "launcher" || m.Kind == "watched" {
			role := "only starts tasks"
			if m.Kind == "watched" {
				role = "only watched"
			}
			fmt.Fprintf(t, "%s\t%s\t%s\t%d of %d GB\t%d of %d GB\t%.1f of %d\t\n", name, state, role, (m.MemTotalMB-m.MemUsedMB)>>10, m.MemTotalMB>>10, m.DiskTotalGB-m.DiskUsedGB, m.DiskTotalGB, m.CPUUsed, m.CPUTotal)
			continue
		}
		fmt.Fprintf(t, "%s\t%s\t%d of %d\t%.1f of %.1f GB\t%d of %d GB\t%.1f of %d\t\n", name, state, m.CPULimit-m.CPUReserved, m.CPULimit,
			float64(m.MemLimitMB-m.MemReserved)/1024, float64(m.MemLimitMB)/1024, m.DiskLimitGB-m.DiskReserved, m.DiskLimitGB, m.CPUUsed, m.CPUTotal)
	}
	t.Flush()
	if len(s.Boxes) > 0 {
		fmt.Fprintln(t, "\nTASK\tSTATE\tWHO\tPROJECT\tCORES\tMEMORY\tFOR\tCOMMAND\t")
		for _, b := range s.Boxes {
			since := b.StartedMS
			if since == 0 {
				since = b.CreatedMS
			}
			st := b.State
			if b.Keep {
				st += " (kept)"
			}
			fmt.Fprintf(t, "%s\t%s\t%s@%s\t%s\t%.1f of %d\t%d of %d MB\t%s\t%s\t\n", b.ID, clean(st), clean(b.Agent), clean(b.Client), clean(b.Project), b.CPUUsed, b.CPU, b.MemUsedMB, max(b.MemMB, b.MemMaxMB-b.MemFilesMB), ago(since), short(b.Command, 50))
		}
		t.Flush()
	}
	if len(s.GPUs) > 0 {
		fmt.Fprintln(w)
		printGPUs(w, s.GPUs, now)
	}
	for _, x := range s.GPUWarnings {
		fmt.Fprintln(w, "WARNING:", plain(x.Text))
	}
	if len(s.Queue) > 0 {
		fmt.Fprintln(t, "\nWAITING\tWHO\tPROJECT\tCORES\tMEMORY\tFOR\tCOMMAND\t")
		for _, q := range s.Queue {
			since := ago(q.SinceMS)
			if q.Coming {
				since += ", sending files"
			}
			fmt.Fprintf(t, "%s\t%s@%s\t%s\t%d\t%d MB\t%s\t%s\t\n", cmp.Or(clean(q.Box), strings.Join(q.Machines, ",")), clean(q.Agent), clean(q.Client), clean(q.Project), q.CPU, q.MemMB, since, short(q.Command, 50))
		}
		t.Flush()
	}
	if history > 0 && len(s.History) > 0 {
		fmt.Fprintln(t, "\nDONE\tRESULT\tCODE\tWHO\tPROJECT\tTOOK\tPEAK\tENDED\tCOMMAND\t")
		for _, d := range s.History[:min(history, len(s.History))] {
			fmt.Fprintf(t, "%s\t%s\t%d\t%s@%s\t%s\t%s\t%d MB\t%s ago\t%s\t\n", d.ID, clean(verdict(&d)), d.ExitCode, clean(d.Agent), clean(d.Client), clean(d.Project), (time.Duration(d.DurationMS) * time.Millisecond).Round(100*time.Millisecond), d.MemPeakMB, ago(d.FinishedMS), short(d.Command, 50))
		}
		t.Flush()
	}
}

func clean(s string) string { return short(s, 40) }

func short(s string, n int) string {
	r := []rune(strings.ReplaceAll(plain(s), "\n", " "))
	if len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return string(r)
}
