package client

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/api"
)

const (
	gpuIdle     = 30 * time.Minute // without work a machine lives this long
	gpuKeepMax  = 4 * time.Hour    // at a time
	gpuLook     = 30 * time.Second // between two looks at Runpod
	gpuSweep    = time.Minute      // between two rounds of the second layer
	gpuSilent   = 2 * time.Minute  // a guard that wrote nothing for this long is dead
	gpuGrace    = time.Minute      // what the guard gets before the second layer steps in
	gpuFirstCap = time.Hour        // Runpod stops a machine that nobody confirmed by then
	gpuCap      = 24 * time.Hour   // the same later; moved on while the guard is alive
	gpuDayLimit = 25.0             // dollars in 24 hours, only a warning
	gpuLowMoney = 30.0             // dollars left, only a warning
	gpuDiskHour = 0.10 / 730       // dollars for a GB and an hour
	gpuOld      = 24 * time.Hour   // older than this: a warning, and another one every day
)

var (
	gpuPause = 5 * time.Second  // between two questions about the same thing
	gpuTwice = time.Minute      // between the two 404 that prove that a machine is gone
	gpuHook  = 30 * time.Second // for the program on-warning
)

var gpuIDRe = regexp.MustCompile(`^gpu-[0-9a-f]{6}$`)

// gpuPod is one machine berth has rented. Nothing that is not in the book is ever touched.
type gpuPod struct {
	ID       string  `json:"id"`
	Pod      string  `json:"pod,omitempty"` // Runpod's own ID; empty until Runpod has answered
	Agent    string  `json:"agent"`
	Client   string  `json:"client"`
	Type     string  `json:"type"`
	Count    int     `json:"count"`
	Image    string  `json:"image"`
	DiskGB   int     `json:"disk_gb"`
	Cost     float64 `json:"cost"` // an hour, all cards
	IdleS    int64   `json:"idle_s"`
	Created  int64   `json:"created_ms"`
	Deadline int64   `json:"deadline_ms,omitempty"` // still starting: ready by then or deleted
	Status   string  `json:"status"`                // Runpod's word
	Seen     int64   `json:"seen_ms"`               // the last answer about it
	Guard    int64   `json:"guard_ms"`              // the last sign of life of its guard
	Work     int64   `json:"work_ms"`               // the last work seen, by the guard or by us
	Keep     int64   `json:"keep_ms"`
	StopAt   int64   `json:"stop_at_ms"`
	Missing  int64   `json:"missing_ms,omitempty"` // since then Runpod does not know it
	Ended    int64   `json:"ended_ms,omitempty"`
	Why      string  `json:"why,omitempty"`
}

func (p *gpuPod) name() string { return "berth-" + p.ID }

func (p *gpuPod) expires() int64 {
	if p.Deadline > 0 {
		return p.Deadline
	}
	return max(p.Work+p.IdleS*1000, p.Keep)
}

// spent is what it has cost since a moment.
func (p *gpuPod) spent(since, now int64) float64 {
	end := now
	if p.Ended > 0 {
		end = p.Ended
	}
	h := float64(max(0, end-max(since, p.Created))) / 3.6e6
	return h * (p.Cost + float64(p.DiskGB)*gpuDiskHour)
}

func (p *gpuPod) end(why string) {
	now := time.Now().UnixMilli()
	if why == "" {
		why = "it deleted itself"
		if x := p.expires() + 60_000; x < now { // nobody looked for a while
			now = max(x, p.Seen)
		}
		if p.Missing > 0 {
			now = min(now, p.Missing)
		}
	}
	p.Ended, p.Why, p.Status = now, why, "TERMINATED"
}

func (p *gpuPod) stopped() bool {
	return slices.Contains([]string{"EXITED", "ERROR", "TERMINATED"}, p.Status)
}
func (p *gpuPod) silent() bool { return p.Seen-p.Guard > gpuSilent.Milliseconds() }

// absent notes that Runpod does not know the machine and says whether that is certain. A
// single 404 can be a fault of theirs, so it takes another one a minute later.
func (p *gpuPod) absent() bool {
	now := time.Now().UnixMilli()
	if p.Missing == 0 {
		p.Missing = now
	}
	return now-p.Missing >= gpuTwice.Milliseconds()
}

func (p *gpuPod) view(now int64) api.GPU {
	g := api.GPU{ID: p.ID, Type: p.Type, Count: p.Count, Agent: p.Agent, Client: p.Client, State: "idle", Image: p.Image, DiskGB: p.DiskGB,
		CreatedMS: p.Created, ExpiresMS: p.expires(), Keep: p.Keep > now, KeepUntilMS: p.Keep,
		CostPerHour: cents(p.Cost), Spent: cents(p.spent(0, now)), LastSeenMS: p.Seen}
	switch {
	case p.stopped():
		g.State = "stopped"
	case p.Deadline > 0:
		g.State = "starting"
	case p.silent():
		g.State = "unguarded"
	case p.Seen-p.Work < 45_000:
		g.State = "busy"
	}
	return g
}

func cents(v float64) float64 { return float64(int(v*1000+0.5)) / 1000 }

// gpuBook is the file with all machines. Machines that are gone stay in it for two days,
// for the sum of a day.
type gpuBook struct {
	Look      int64            `json:"look_ms"`  // last look at Runpod
	Sweep     int64            `json:"sweep_ms"` // last round of the second layer
	Balance   *float64         `json:"balance,omitempty"`
	BalanceMS int64            `json:"balance_ms,omitempty"`
	Good      int64            `json:"good_ms"` // last look that got every answer
	Trouble   string           `json:"trouble,omitempty"`
	Strays    []string         `json:"strays,omitempty"` // named like ours at Runpod, but not in here
	Warned    map[string]int64 `json:"warned,omitempty"` // when a warning was last true
	Pods      []*gpuPod        `json:"pods"`
}

func gpuDir() string { return filepath.Join(ConfigDir(), "gpu") }

// makeGPUDir keeps the folder to its owner, whoever made it first.
func makeGPUDir() error {
	return cmp.Or(os.MkdirAll(gpuDir(), 0o700), os.Chmod(gpuDir(), 0o700))
}

func lockFile(name string, how int) (func(), error) {
	if err := makeGPUDir(); err != nil {
		return nil, err
	}
	path := filepath.Join(gpuDir(), name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), how); err != nil {
		f.Close()
		return nil, err
	}
	return func() { f.Close() }, nil
}

// withBook reads the book, lets f change it and writes it back, all under one lock.
// Nothing slow belongs into f.
func withBook(f func(*gpuBook) error) error {
	path := filepath.Join(gpuDir(), "book.json")
	done, err := lockFile("book.json.lock", syscall.LOCK_EX)
	if err != nil {
		return err
	}
	defer done()
	b := &gpuBook{}
	raw, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(raw, b)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("the book of GPU machines, %s: %w", path, err) // never start an empty one over it
	}
	if err := f(b); err != nil {
		return err
	}
	old := time.Now().Add(-48 * time.Hour).UnixMilli()
	b.Pods = slices.DeleteFunc(b.Pods, func(p *gpuPod) bool { return p.Ended > 0 && p.Ended < old })
	raw, err = json.MarshalIndent(b, "", " ")
	if err != nil {
		return err
	}
	_, err = agent.WriteFileAtomic(path, append(raw, '\n'), 0o600)
	return err
}

func readBook() (b gpuBook, err error) {
	return b, withBook(func(x *gpuBook) error { b = *x; return nil })
}

func (b *gpuBook) pod(id string) *gpuPod {
	i := slices.IndexFunc(b.Pods, func(p *gpuPod) bool { return p.ID == id })
	if i < 0 {
		return nil
	}
	return b.Pods[i]
}

func (b *gpuBook) live() (l []*gpuPod) {
	for _, p := range b.Pods {
		if p.Ended == 0 {
			l = append(l, p)
		}
	}
	return l
}

func (b *gpuBook) views() []api.GPU {
	now := time.Now().UnixMilli()
	l := []api.GPU{}
	for _, p := range b.live() {
		l = append(l, p.view(now))
	}
	return l
}

func (b *gpuBook) day() (sum float64) {
	now := time.Now()
	for _, p := range b.Pods {
		sum += p.spent(now.Add(-24*time.Hour).UnixMilli(), now.UnixMilli())
	}
	return sum
}

// warnings are for the owner; nothing is refused because of them.
func (b *gpuBook) warnings() (l []api.GPUWarning) {
	now := time.Now().UnixMilli()
	add := func(code, gpu, format string, a ...any) {
		l = append(l, api.GPUWarning{Code: code, GPU: gpu, Text: strings.Join(strings.Fields(plain(fmt.Sprintf(format, a...))), " ")})
	}
	late := func(ms int64, d time.Duration) bool { return now-ms > d.Milliseconds() }
	if d := b.day(); d > gpuDayLimit {
		add("day", "", "$%.2f spent on GPU machines in 24 hours, more than $%.0f", d, gpuDayLimit)
	}
	if b.Balance != nil && *b.Balance < gpuLowMoney {
		add("balance", "", "$%.2f left on the Runpod account, less than $%.0f", *b.Balance, gpuLowMoney)
	}
	for _, s := range b.Strays {
		add("stray", s, "%s runs at Runpod and is not in the book of berth, so nobody here watches it. If nobody needs it, delete it in the Runpod console", s)
	}
	live := b.live()
	if len(live) == 0 {
		return l
	}
	if late(b.BalanceMS, 15*time.Minute) {
		add("balance_old", "", "Runpod has not told the balance of the account since %s: %s", clock(b.BalanceMS), cmp.Or(b.Trouble, "nobody asked"))
	}
	if late(b.Sweep, 5*time.Minute) {
		add("watch", "", "the second layer does not run on the machine with the key (berth gpu watch --install): only the guard inside deletes an idle machine")
	}
	if late(b.Good, 5*time.Minute) {
		add("trouble", "", "no full picture of the GPU machines since %s: %s", clock(b.Good), cmp.Or(b.Trouble, "nobody asked"))
	}
	for _, p := range live {
		if p.Deadline == 0 && p.Status == "RUNNING" && p.silent() {
			add("silent", p.ID, "%s of %s@%s: its guard is silent, now only the second layer watches it", p.ID, p.Agent, p.Client)
		}
		if late(p.Created, gpuOld) {
			add("old", p.ID, "%s of %s@%s, %d × %s, is %d h old and has cost $%.2f", p.ID, p.Agent, p.Client, p.Count, p.Type, (now-p.Created)/3600_000, p.spent(0, now))
		}
	}
	return append(l, idleCards(live, now)...)
}

func clock(ms int64) string { return time.UnixMilli(ms).Format("Jan 2 15:04") }

// news returns the warnings nobody has heard yet. One that comes back within an hour is not new.
func (b *gpuBook) news() (l []api.GPUWarning) {
	now := time.Now().UnixMilli()
	if b.Warned == nil {
		b.Warned = map[string]int64{}
	}
	for _, w := range b.warnings() {
		key := w.Code + " " + w.GPU
		if w.Code == "old" { // new again every day
			key += fmt.Sprint(" ", (now-b.pod(w.GPU).Created)/gpuOld.Milliseconds())
		}
		_, told := b.Warned[key]
		if !told {
			l = append(l, w)
			journal("WARNING: %s", w.Text)
		}
		if told && w.Code == "low_util" { // told again after an hour, whether it went on or came back
			continue
		}
		b.Warned[key] = now
	}
	maps.DeleteFunc(b.Warned, func(_ string, ms int64) bool { return now-ms > 3600_000 })
	return l
}

func journal(format string, a ...any) {
	if makeGPUDir() != nil {
		return
	}
	f, err := os.OpenFile(filepath.Join(gpuDir(), "journal.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "%s %s\n", time.Now().UTC().Format(time.RFC3339), strings.ReplaceAll(plain(fmt.Sprintf(format, a...)), "\n", " "))
}

// ---- looking ----

const guardAsk = `read -r u _ </proc/uptime; echo "now ${u%.*}"; cat /run/berth/state`

// guardWord is the state file of the guard, with every time counted back from now.
type guardWord struct {
	age, idle, keep time.Duration // of the word itself, since the last work, still to be kept
}

func parseGuard(out string) (w guardWord, ok bool) {
	f := strings.Fields(out)
	if len(f) < 10 || f[0] != "now" || f[2] != "berth" {
		return w, false
	}
	var n [5]int64 // uptime now; uptime then, last work, idle limit, keep
	for i, s := range []string{f[1], f[3], f[4], f[5], f[6]} {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil || v < 0 || v > 1<<40 {
			return w, false
		}
		n[i] = v
	}
	sec := func(v int64) time.Duration { return time.Duration(v) * time.Second }
	w = guardWord{age: sec(n[0] - n[1]), idle: sec(n[0] - n[2]), keep: sec(max(0, n[4]-n[0]))}
	return w, w.age >= 0 && w.idle >= 0 && w.keep <= gpuKeepMax+5*time.Minute
}

// lookAtPod asks the guard of one machine and notes in p what it says and what the list of
// Runpod shows.
func (r *runpod) lookAtPod(ctx context.Context, p *gpuPod, all []rpPod) error {
	s := p.find(all)
	if s == nil && p.Pod != "" { // the list may lag behind
		var err error
		if s, err = r.pod(ctx, p.Pod); gone(err) {
			s = nil
		} else if err != nil {
			return err
		}
	}
	now := time.Now()
	if s == nil {
		if p.Pod == "" && now.UnixMilli() <= p.Deadline {
			return nil // Runpod may still be making it
		}
		if p.absent() {
			why := ""
			if p.Pod == "" && p.Deadline > 0 {
				why = "Runpod never made it"
			}
			p.end(why)
		}
		return nil
	}
	if s.Name != p.name() {
		return fmt.Errorf("%s has another name at Runpod now: it is left alone", p.ID)
	}
	p.Pod, p.Missing = s.ID, 0
	seen := p.Seen
	p.Status, p.Seen, p.Cost = s.Status, now.UnixMilli(), cmp.Or(s.Cost, p.Cost)
	if t, err := time.Parse(time.RFC3339, s.StopAt); err == nil {
		p.StopAt = t.UnixMilli()
	}
	if s.Status != "RUNNING" {
		return nil
	}
	out, err := r.exec(ctx, p.Pod, guardAsk)
	w, ok := parseGuard(out)
	if err != nil || !ok || w.age > gpuSilent {
		if !p.silent() {
			return nil // silence is an answer too: Guard grows old
		}
		// Runpod's own numbers come from outside: they need no guard.
		s, err := r.pod(ctx, p.Pod)
		if err != nil {
			p.Seen = seen // nothing was learned about its work: no sentence on old numbers
			return err
		}
		if s.Runtime == nil {
			return nil
		}
		busy := s.Runtime.CPU.Util >= 1
		for _, g := range s.Runtime.GPUs {
			busy = busy || g.Util >= 2
		}
		if busy {
			p.Work = now.UnixMilli()
		}
		return nil
	}
	p.Guard = now.Add(-w.age).UnixMilli()
	p.Work = max(p.Created, now.Add(-w.idle).UnixMilli())
	p.Keep = 0
	if w.keep > 0 {
		p.Keep = now.Add(w.keep).UnixMilli()
	}
	if p.Deadline == 0 && time.Until(time.UnixMilli(p.StopAt)) < gpuCap/2 {
		return r.moveCap(ctx, p, gpuCap)
	}
	return nil
}

// take writes into the book what a look has found out, and nothing else: up, keep and rm may
// have changed the record since it was copied to old.
func (p *gpuPod) take(old, n *gpuPod) {
	if p.Ended > 0 || p.Pod != "" && p.Pod != n.Pod {
		return
	}
	p.Pod, p.Missing = n.Pod, n.Missing
	if n.Ended > 0 {
		p.Ended, p.Why, p.Status = n.Ended, n.Why, n.Status
		journal("%s of %s@%s is gone: %s; $%.2f", p.ID, p.Agent, p.Client, p.Why, p.spent(0, p.Ended))
		return
	}
	if n.Seen > p.Seen {
		p.Seen, p.Status, p.Cost = n.Seen, n.Status, n.Cost
	}
	if p.Keep == old.Keep {
		p.Keep = n.Keep
	}
	p.Guard, p.Work, p.StopAt = max(p.Guard, n.Guard), max(p.Work, n.Work), max(p.StopAt, n.StopAt)
}

// moveCap sets the time at which Runpod itself stops the machine, whatever happens to us
// and to the guard. A stopped machine costs nothing: berth gives it no volume.
func (r *runpod) moveCap(ctx context.Context, p *gpuPod, d time.Duration) error {
	t := time.Now().Add(d)
	err := r.call(ctx, "PATCH", "/pods/"+url.PathEscape(p.Pod), map[string]any{"stopAt": t.UTC().Format(time.RFC3339)}, nil)
	if err == nil {
		p.StopAt = t.UnixMilli()
	}
	return err
}

// look brings the book up to date, unless somebody did so less than fresh ago.
func (r *runpod) look(ctx context.Context, fresh time.Duration) error {
	glance := fresh >= gpuLook // berth status only wants to know: it asks least
	var todo []gpuPod
	skip, money := false, false
	err := withBook(func(b *gpuBook) error {
		now := time.Now().UnixMilli()
		if age := now - b.Look; age >= 0 && age < fresh.Milliseconds() {
			skip = true
			return nil
		}
		b.Look = now // others need not ask the same now
		for _, p := range b.live() {
			todo = append(todo, *p)
		}
		skip = glance && len(todo) == 0
		money = now-b.BalanceMS > 5*60_000 && len(todo) > 0
		return nil
	})
	if err != nil || skip {
		return err
	}
	old := slices.Clone(todo)
	all, listErr := r.pods(ctx)
	if listErr == nil && glance && r.low.Load() {
		return errors.New("few requests to Runpod are left: they are kept for deleting machines")
	}
	var wg sync.WaitGroup
	errs := make([]error, len(todo))
	slots := make(chan struct{}, 8)
	for i := range todo {
		if listErr != nil {
			break
		}
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			errs[i] = r.lookAtPod(ctx, &todo[i], all)
		})
	}
	var left float64
	var moneyErr error
	if money {
		wg.Go(func() { left, moneyErr = r.balance(ctx) })
	}
	wg.Wait()
	err = errors.Join(append(errs, listErr)...)
	return errors.Join(err, moneyErr, withBook(func(b *gpuBook) error {
		now := time.Now().UnixMilli()
		if money && moneyErr == nil {
			b.Balance, b.BalanceMS = &left, now
		}
		if err == nil {
			b.Good = now
		}
		b.Trouble = ""
		if e := errors.Join(err, moneyErr); e != nil {
			b.Trouble = short(e.Error(), 300)
		}
		if listErr != nil {
			return nil
		}
		for i := range todo {
			if p := b.pod(todo[i].ID); p != nil {
				p.take(&old[i], &todo[i])
			}
		}
		b.Strays = nil
		for _, s := range all {
			id, ours := strings.CutPrefix(s.Name, "berth-")
			if p := b.pod(id); ours && gpuIDRe.MatchString(id) && (p == nil || p.Ended > 0 && now-p.Ended > 5*60_000) {
				b.Strays = append(b.Strays, s.Name+" ("+clean(s.ID)+")")
			}
		}
		return nil
	}))
}

// ---- the second layer ----

// sentence says why a machine must go now, or "".
func (p *gpuPod) sentence(now int64) string {
	switch {
	case p.Ended > 0 || p.Pod == "" || p.Missing > 0:
		return ""
	case p.Deadline > 0:
		if now > p.Deadline {
			return "it did not become ready"
		}
	case p.stopped():
		return "it had stopped"
	case now-p.Seen > gpuSilent.Milliseconds():
		return "" // no fresh news, no verdict
	case now > p.expires()+gpuGrace.Milliseconds():
		if p.silent() {
			return "its guard is dead and no work was seen"
		}
		return "its time was over and it was still there"
	}
	return ""
}

// GPUWatch is the second layer, which runs on the machine with the key: it deletes what
// should have deleted itself, and writes the journal.
func GPUWatch(ctx context.Context) error {
	r, err := openRunpod()
	if err != nil {
		return err
	}
	done, err := lockFile("watch.lock", syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil {
		return errors.New("berth gpu watch already runs on this machine")
	}
	defer done()
	journal("the second layer starts")
	var hooks sync.WaitGroup
	defer hooks.Wait()
	hooks.Go(func() { keepMeasuring(ctx) })
	last, broken := "", false
	for {
		news, err := r.sweep(ctx)
		if ctx.Err() != nil {
			return nil
		}
		_, bad := readBook()
		if bad != nil && !broken {
			news = append(news, bookWarning(bad))
		}
		broken = bad != nil
		for _, w := range news {
			hooks.Go(func() { tellOwner(w) })
		}
		if msg := fmt.Sprint(err); err != nil && msg != last {
			journal("trouble: %s", msg)
			last = msg
		} else if err == nil {
			last = ""
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(gpuSweep):
		}
	}
}

func bookWarning(err error) api.GPUWarning {
	return api.GPUWarning{Code: "book", Text: plain(err.Error()) + ". Without it berth neither rents, watches nor deletes GPU machines"}
}

// tellOwner hands a warning to the program on-warning next to the book, if there is one. What
// it does with the text on its stdin is the owner's business.
func tellOwner(w api.GPUWarning) {
	p := filepath.Join(gpuDir(), "on-warning")
	if st, err := os.Stat(p); err != nil || !st.Mode().IsRegular() || st.Mode()&0o100 == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), gpuHook)
	defer cancel()
	cmd := exec.CommandContext(ctx, p)
	cmd.Stdin = strings.NewReader(w.Text + "\n")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) } // with its children
	cmd.WaitDelay = time.Second
	if err := cmd.Run(); err != nil {
		journal("on-warning: %v", err)
	}
}

// sweep is one round of the second layer. It returns the warnings that are new.
func (r *runpod) sweep(ctx context.Context) (news []api.GPUWarning, err error) {
	errs := []error{r.look(ctx, 0)}
	var doomed []gpuPod
	errs = append(errs, withBook(func(b *gpuBook) error {
		now := time.Now().UnixMilli()
		b.Sweep = now
		for _, p := range b.live() {
			if why := p.sentence(now); why != "" {
				p.Why = why
				doomed = append(doomed, *p)
			}
		}
		news = b.news()
		return nil
	}))
	for _, p := range doomed {
		b, err := readBook() // up may have finished it meanwhile, or somebody kept it
		if x := b.pod(p.ID); x != nil && x.sentence(time.Now().UnixMilli()) != "" {
			err = r.remove(ctx, p.ID, p.Why+", so the second layer deleted it")
		}
		errs = append(errs, err)
	}
	return news, errors.Join(errs...)
}

// remove deletes a machine of the book with its disk and makes sure that it is gone. It asks
// Runpod for the name first: an ID alone is not enough to delete something for good.
func (r *runpod) remove(ctx context.Context, id, why string) error {
	b, err := readBook()
	if err != nil {
		return err
	}
	p := b.pod(id)
	if p == nil || p.Ended > 0 {
		return nil
	}
	asked := false // Runpod has accepted the order to delete it
	for try := 0; ; try++ {
		var s *rpPod
		var all []rpPod
		if p.Pod == "" { // the answer to its creation was lost
			if all, err = r.pods(ctx); err == nil {
				if s = p.find(all); s != nil {
					p.Pod = s.ID
				} else if err = error(&runpodError{404, "there is no machine of this name"}); time.Now().UnixMilli() < p.Deadline {
					err = fmt.Errorf("Runpod has not said whether it made it: it is looked for until %s", time.UnixMilli(p.Deadline).Format("15:04"))
				}
			}
		} else {
			s, err = r.pod(ctx, p.Pod)
		}
		if err == nil {
			if s.Name != p.name() {
				return fmt.Errorf("%s is NOT deleted: it has another name at Runpod now, so it is left alone", id)
			}
			if err = r.call(ctx, "DELETE", "/pods/"+url.PathEscape(p.Pod), nil, nil); err == nil && !asked {
				asked = true
				continue // look at once
			}
			err = cmp.Or(err, errors.New("Runpod still shows the machine"))
		}
		if gone(err) {
			if asked {
				break
			}
			if !p.absent() {
				try-- // the second 404 has to come later
			} else if all, err = r.pods(ctx); err == nil {
				if p.find(all) == nil {
					break
				}
				err = errors.New("Runpod still lists the machine")
			}
		}
		if try >= 5 || ctx.Err() != nil {
			return fmt.Errorf("%s is NOT deleted: %w", id, err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(gpuPause):
		}
	}
	return withBook(func(b *gpuBook) error {
		if p := b.pod(id); p != nil && p.Ended == 0 {
			p.end(why)
			journal("%s of %s@%s is gone: %s; $%.2f", p.ID, p.Agent, p.Client, why, p.spent(0, p.Ended))
		}
		return nil
	})
}
