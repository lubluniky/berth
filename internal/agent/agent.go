package agent

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Runtime is what the agent needs from the container engine.
type Runtime interface {
	Create(ctx context.Context, s BoxSpec) error
	Exec(ctx context.Context, id string, e ExecSpec) (int, error)
	KillAll(id string) error
	// KillNow ends every process of the box at once, without asking the container engine.
	KillNow(id string) error
	// KillEverything does so with all boxes, and with what is being made for them.
	KillEverything() error
	// Weigh says how many MB each box holds that only its end gives back. Like the two
	// above it waits for no lock and no program.
	Weigh() map[string]int
	// KillPack ends the packing, or the search for pieces, that was started with this key.
	KillPack(id, key string) error
	// Destroy removes everything of a box. It calls stopped, if not nil, as soon as nothing
	// of it runs any more: deleting its files from a disk can take minutes after that.
	Destroy(id string, stopped func()) error
	Alive(id string) bool
	Usage(id string) Usage
	// SetCores gives a box these cores for its own, or sets it aside when there are none: it
	// may then run on all of them, for one core's worth of time, and behind everybody else.
	// Without an error the kernel has confirmed it.
	SetCores(id string, cpus []int) error
	SetWeight(id string, weight int) error
	// Cgroup is the directory of the box's own cgroup, or "".
	Cgroup(id string) string
	List() ([]string, error)
}

type BoxSpec struct {
	ID       string
	CPUs     []int
	Late     bool // cores come later: CPUs are all that it may ever get, and it is set aside
	MemMB    int
	DiskGB   int  // for the files of the task
	InMemory bool // these files are kept in memory
	Image    string
	CacheKey string
	// FreshCache throws the shared cache away before the box uses it.
	FreshCache bool
	cacheNote  *string // output of Create, only on the copy passed to the runtime
	UIDBase    int
	// Vouched is code that the owner vouches for. One that says nothing about it is not.
	Vouched bool `json:",omitempty"`
}

// limitMB is what the kernel holds the task to, files in memory included.
func (s *BoxSpec) limitMB() int {
	if s.InMemory {
		return s.MemMB + filesMB(s.DiskGB)
	}
	return s.MemMB
}

// poolGB is the task's share of the disk pool.
func (s *BoxSpec) poolGB() int {
	if s.InMemory {
		return rootGB(s.DiskGB)
	}
	return s.DiskGB
}

type ExecSpec struct {
	Args   []string // arguments of the box helper
	Root   bool
	Cwd    string
	Env    map[string]string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Begun  func() // of box-exec: called when the command itself begins

	// For commands that go on when the agent is replaced. Child gets the program that runs it,
	// Ended is called after its end and before its exit code is taken.
	Child func(*Child)
	Ended func()
}

type Usage struct {
	CPUSeconds float64
	MemMB      int
	PeakMB     int
	DiskMB     int // files in memory included
	LayerMB    int // the part of it that is in the pool
	OOMKills   int
	OOMs       int64
	OOMKnown   bool // both counters available, including a real zero
	Full       bool // no room left for files
	LayerFull  bool // nor for what was installed as root, when that has a limit of its own
	CacheFull  bool // nor in the package cache of the project
}

// Host reports on the whole machine.
type Host interface {
	Stats() api.Machine
	// Strain says why the machine takes no new tasks now, or "", and whether the ones it has
	// must go too.
	Strain() (why string, evict bool)
	// Memory is what can still be had on the machine, and how much must stay so, in MB.
	// Cheap enough for ten calls a second.
	Memory() (free, floor int)
	// Cores is how busy each core was since the last call, from 0 to 1.
	Cores() map[int]float64
	// Isolated re-checks the firewall that keeps tasks away from private networks.
	Isolated() error
	// Busy is called on every heartbeat while tasks run.
	Busy()
}

const (
	lease        = api.LeaseSeconds * time.Second
	waiterTTL    = 45 * time.Second // one round of a client with slow servers takes a while
	backfillFor  = 2 * time.Minute  // how long small tasks may overtake a waiting big one
	keepMax      = 24 * time.Hour
	calmFor      = 60 * time.Second // quiet time before a strained guest takes tasks again
	historyKept  = 200
	maxExecLog   = 64 << 20
	uidRange     = 65536
	uidFirst     = 1 << 20
	maxProjects  = 30000
	tempRanges   = 2000
	createBudget = 20 * time.Minute
)

type boxState struct {
	api.Box
	spec     BoxSpec
	peer     string
	hold     time.Duration
	expires  time.Time
	hardStop time.Time
	created  time.Time
	ready    chan struct{} // closed when creation ended either way
	fail     *api.Fail
	execs    int
	cur      *execState
	prep     *execState // our own step, beside the command or before it
	choice   *api.Choice
	filling  chan struct{} // held while a tree comes in
	last     string        // id of the latest exec
	closing  bool
	cancel   chan struct{}     // closed when removal starts: stops a creation
	stopped  chan struct{}     // closed when its cores and memory are free again
	gone     chan struct{}     // closed when its disk is free too
	execReq  map[string]string // request id -> exec id, for repeated requests
	usage    Usage
	layer    bool // no room for what is installed as root
	full     bool // the current command ran out of room for files at some moment
	noCache  bool // the same for the package cache
	sampled  time.Time
	reqID    string
	result   string // of its removal, and why
	reason   string
	procs    *procWatch
	tally    tally
	hands
	will

	pastMB     int           // initial process booking; zero for a fixed box
	quietCPU   bool          // measured over a complete interval
	memoryWake chan struct{} // a command starts while the watcher is idle
	pressure   memoryPressure
	memoryLow  time.Time // since when the box could return a step
}

// The kernel reports cumulative counters across commands and agent swaps.
type memoryPressure struct {
	OOMs        int64
	OOMUntil    time.Time
	High        int64
	Quiet       bool
	Kills       int
	KillLimit   int
	Unconfirmed int
}

type execState struct {
	id       string
	box      *boxState
	req      api.ExecRequest
	same     string
	pattern  string
	advice   *api.Advice
	pastMB   int // process booking of this command, including while it waits
	started  time.Time
	base     Usage
	stop     string // result forced from outside: timeout, stopped, evicted, client-lost
	reason   string
	begun    bool // it runs, or has run: before that an exit code is podman's own
	over     bool // it has ended, and nothing from outside changes how
	cancel   context.CancelFunc
	log      *execLog
	finished chan struct{}
	waited   api.Waited
	inLine
	alone time.Time // the last word of its client, once that is silent
	ran   bool      // it has run and is over
	done  *api.Done // from finished on
	pass  *pass     // from its start on
	child *Child    // while it runs, if it can go on without us
	crash *crashRun
}

type waiter struct {
	api.Waiter
	diskGB      int
	front       bool // somebody said that it is next, see Front
	first, last time.Time
	ask         *api.BoxRequest
	lacks       []string                 // what was missing at the last refusal
	lacked      map[string]time.Duration // and for how long since the first
	sent        api.Waited               // what has come for it already
	sending     int                      // transfers under way: its client is not silent
	left        chan struct{}            // closed when it is called off or forgotten, if anybody wants to know
}

type Agent struct {
	Cfg      *Config
	RT       Runtime
	Host     Host
	Dir      string // state directory
	LogDir   string
	Now      func() time.Time
	cores    []int
	physical [][]int // hardware threads by physical core, nil without SMT
	mu       sync.Mutex
	boxes    map[string]*boxState
	taken    chan struct{} // a new task: wakes the memory guard
	waiters  map[string]*waiter
	history  []api.Done
	appended int       // lines added to the file since it was last rewritten
	saved    time.Time // when Macs were last written down
	logs     map[string]*execLog
	persist  persisted
	owners   owners
	strain   string
	ending   string // why the agent stops, once it does: nothing begins any more
	calm     time.Time
	evicted  time.Time
	guard    sync.Mutex // only for killed, and never held for long
	killed   map[string]guardKill
	allAt    time.Time // when Guard last ended everything, also under guard
	rec      *Recorder
	fs       procFS
	crashes  *crashWatch
	book     *book

	steps         memorySteps
	notifications *memoryEvents
	// see the constants of the same name
	extraCores, extraMem int
	hears                time.Time // see Hear
	kept                 *keeper   // nil: no command outlives its client
	trees                *trees    // nil: no tree is kept but in the cache of its project
	gate                 gate
	swapping             sync.Mutex // one replacement at a time
	swapped              int        // how many times the agent has been replaced in this process
	felt
}

type persisted struct {
	Drain bool `json:"drain"`
	// OnlyFor is whose tasks are still taken while Drain is set.
	OnlyFor string         `json:"only_for,omitempty"`
	UIDs    map[string]int `json:"uids"` // cache key -> first uid of its range
	// Macs are the machines that tasks come from, with their last words. One that falls
	// silent stays, and is taken off only by a person.
	Macs map[string]api.Machine `json:"macs,omitempty"`
}

// New prepares an agent. cores lists the CPU numbers it may hand out, best first.
func New(cfg *Config, rt Runtime, h Host, dir, logDir string, cores []int) (*Agent, error) {
	return open(cfg, rt, h, dir, logDir, cores, nil)
}

// open is New for an agent that may take the place of another, which was is from then.
func open(cfg *Config, rt Runtime, h Host, dir, logDir string, cores []int, was *handover) (*Agent, error) {
	a := &Agent{Cfg: cfg, RT: rt, Host: h, Dir: dir, LogDir: logDir, Now: time.Now, boxes: map[string]*boxState{}, taken: make(chan struct{}, 1),
		waiters: map[string]*waiter{}, logs: map[string]*execLog{}, killed: map[string]guardKill{},
		rec: newRecorder(cfg.Class != "guest"), fs: procFS{"/proc", "/sys/fs/cgroup"}, extraCores: extraCores, extraMem: extraMem}
	if len(cores) < cfg.CPU {
		return nil, fmt.Errorf("config gives %d cores, the machine has %d", cfg.CPU, len(cores))
	}
	a.cores = cores[:cfg.CPU]
	if host, ok := h.(interface{ threadGroup(int) string }); ok && cfg.Class != "guest" {
		a.physical = physicalCores(a.cores, host.threadGroup)
	}
	a.crashes = newCrashWatch(a.fs)
	if b, err := os.ReadFile(a.statePath()); err == nil {
		if err := json.Unmarshal(b, &a.persist); err != nil {
			return nil, fmt.Errorf("%s: %w", a.statePath(), err)
		}
	}
	if a.persist.UIDs == nil {
		a.persist.UIDs = map[string]int{}
	}
	if a.persist.Macs == nil {
		a.persist.Macs = map[string]api.Machine{}
	}
	a.severalOwners() // writes down who is on the list now
	a.knowForWhom()

	a.book = openBook(filepath.Join(dir, "record"), a.historyPath(), time.Now()) // before the history is shortened
	a.loadHistory()
	if c, ok := rt.(carrier); ok {
		c.Under(&a.gate)
	}
	if was != nil {
		if err := a.adopt(was); err != nil {
			return nil, fmt.Errorf("what the agent before was doing: %w", err)
		}
	}
	a.recall(was)
	if err := a.rec.load(a.recordPath(), time.Now()); err != nil {
		log.Printf("the record of the load starts anew: %v", err)
	}
	// Every container left from before has no owner, except for those that were handed over.
	left, err := rt.List()
	if err != nil {
		return nil, err
	}
	for _, id := range left {
		if was.has(id) {
			continue
		}
		log.Printf("removing %s, left by the previous run", id)
		if err := rt.Destroy(id, nil); err != nil {
			return nil, fmt.Errorf("cannot remove leftover %s: %w", id, err)
		}
	}
	if was == nil {
		a.book.write(api.Record{TimeMS: time.Now().UnixMilli(), Kind: api.RecordStart, Machine: cfg.Name, Version: api.Version})
	}
	go a.book.run()
	return a, nil
}

func (a *Agent) statePath() string   { return filepath.Join(a.Dir, "state.json") }
func (a *Agent) historyPath() string { return filepath.Join(a.Dir, "history.jsonl") }
func (a *Agent) recordPath() string  { return filepath.Join(a.Dir, "load.gob") }

func (a *Agent) saveLocked() error {
	b, _ := json.Marshal(a.persist)
	_, err := WriteFileAtomic(a.statePath(), b, 0o600)
	if err != nil {
		log.Printf("state: %v", err)
	}
	return err
}

func (a *Agent) loadHistory() {
	f, err := os.Open(a.historyPath())
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var d api.Done
		if json.Unmarshal(sc.Bytes(), &d) == nil {
			a.history = append(a.history, d)
		}
	}
	if n := len(a.history); n > historyKept {
		a.history = a.history[n-historyKept:]
	}
	a.writeHistoryLocked()
}

func (a *Agent) writeHistoryLocked() {
	a.appended = 0
	var b strings.Builder
	for _, d := range a.history {
		j, _ := json.Marshal(d)
		b.Write(j)
		b.WriteByte('\n')
	}
	_, _ = WriteFileAtomic(a.historyPath(), []byte(b.String()), 0o600)
}

// addHistoryLocked fails if the command would be forgotten with the next start of the agent.
func (a *Agent) addHistoryLocked(d api.Done) error {
	a.history = append(a.history, d)
	if n := len(a.history); n > historyKept {
		for _, old := range a.history[:n-historyKept] {
			if l := a.logs[old.ID]; l != nil && !a.owedLocked(old.ID) {
				l.remove()
				delete(a.logs, old.ID)
			}
		}
		a.history = append([]api.Done(nil), a.history[n-historyKept:]...)
	}
	f, err := os.OpenFile(a.historyPath(), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err == nil {
		j, _ := json.Marshal(d)
		_, err = f.Write(append(j, '\n'))
		err = errors.Join(err, f.Close())
	}
	if err != nil {
		log.Printf("history: %v", err)
	}
	a.book.done(d)
	if a.appended++; a.appended > 5*historyKept {
		a.writeHistoryLocked()
	}
	return err
}

// trimLogsLocked keeps all outputs together within a small share of the pool, dropping
// those of the oldest finished commands.
func (a *Agent) trimLogsLocked() {
	limit := int64(max(256, min(2048, a.Cfg.DiskGB<<10/20))) << 20
	var total int64
	for _, l := range a.logs {
		total += l.bytes()
	}
	for _, d := range a.history {
		if total <= limit {
			return
		}
		if l := a.logs[d.ID]; l != nil && !a.owedLocked(d.ID) {
			total -= l.bytes()
			l.remove()
			delete(a.logs, d.ID)
		}
	}
}

// owedLocked says whether somebody may still come for this output, and find it nowhere else:
// that of the last command of a box that is there, until it is put away or delivered.
func (a *Agent) owedLocked(id string) bool {
	box, _, _ := strings.Cut(id, ".")
	b := a.boxes[box]
	return b != nil && !b.acked && (b.last == id || b.mine != nil && b.mine.id == id) && a.kept.get(id) == nil
}

// dropLogsLocked removes the outputs of a box that is gone, as far as the history has
// forgotten them already.
func (a *Agent) dropLogsLocked(b *boxState) {
	for id, l := range a.logs {
		if box, _, _ := strings.Cut(id, "."); box == b.ID && !slices.ContainsFunc(a.history, func(d api.Done) bool { return d.ID == id }) {
			l.remove()
			delete(a.logs, id)
		}
	}
}

func newID() string {
	const abc = "0123456789abcdefghjkmnpqrstvwxyz"
	var b [6]byte
	_, _ = rand.Read(b[:])
	for i := range b {
		b[i] = abc[b[i]&31]
	}
	return string(b[:])
}

func cut(s string, n int) string {
	s = strings.ToValidUTF8(s, "?")
	if len(s) > n {
		s = strings.ToValidUTF8(s[:n], "") + "…"
	}
	return s
}

func (a *Agent) check(r *api.BoxRequest) *api.Fail {
	c := a.Cfg
	switch {
	case r.CPU < 1 || r.MemMB < 256 || r.DiskGB < 1:
		return api.Failf("bad-request", "a task needs at least 1 core, 256 MB of memory and 1 GB of disk")
	case r.Files != "" && r.Files != api.FilesAuto && r.Files != api.FilesMemory && r.Files != api.FilesDisk:
		return api.Failf("bad-request", "files go to memory, disk or auto")
	case c.Class == "guest" && r.Foreign == nil:
		return api.Failf("never-fits", "%s runs live services and needs to know whose code this is: update berth on this machine", c.Name)
	case c.Class == "guest" && *r.Foreign:
		return api.Failf("never-fits", "%s runs live services and takes no foreign code (--clone, --no-cache)", c.Name)
	case c.Class == "guest" && r.Image != BaseName:
		// Gigabytes from a registry would come past every limit of the tasks.
		return api.Failf("never-fits", "%s runs live services and takes only the base image", c.Name)
	case r.CPU > len(a.physical) && a.wholeCores(r):
		return api.Failf("never-fits", "%s gives measurements at most %d physical cores", c.Name, len(a.physical))
	case r.CPU > c.CPU || r.MemMB > a.mostMB() || r.DiskGB > max(c.TaskDiskGB(), c.FilesMemMB()>>10):
		return api.Failf("never-fits", "%s gives tasks at most %d cores, %d MB of memory and %d GB of disk", c.Name, c.CPU, a.mostMB(), c.TaskDiskGB())
	case !(c.alone(r) && fits(r, true, a.mostMB(), c.FilesMemMB(), c.TaskDiskGB())) && !fits(r, false, a.mostMB(), 0, c.TaskDiskGB()):
		if r.Files == api.FilesDisk {
			return api.Failf("never-fits", "%s gives tasks at most %d GB of disk", c.Name, c.TaskDiskGB())
		}
		return api.Failf("never-fits", "%s cannot hold %d GB of files in memory: it has %d MB for files, and %d MB for files and processes together", c.Name, r.DiskGB, c.FilesMemMB(), c.MemMB)
	case r.CacheKey != "" && !api.KeyRe.MatchString(r.CacheKey):
		return api.Failf("bad-request", "bad cache key")
	case r.RequestID == "" || len(r.RequestID) > 64:
		return api.Failf("bad-request", "bad request id")
	case !c.ImageAllowed(r.Image):
		return api.Failf("image", "image %q is not allowed on %s (allowed: base, %s*)", r.Image, c.Name, strings.Join(c.Images, "*, "))
	}
	r.Agent, r.Project, r.Command = cut(r.Agent, 60), cut(r.Project, 80), cut(r.Command, 2000)
	return nil
}

// fits says whether the request, with its files in memory or on disk, fits into so much.
func fits(r *api.BoxRequest, inMemory bool, mem, files, disk int) bool {
	if inMemory && r.Files == api.FilesDisk || !inMemory && r.Files == api.FilesMemory {
		return false
	}
	s := BoxSpec{MemMB: r.MemMB, DiskGB: r.DiskGB, InMemory: inMemory}
	if inMemory {
		mem, files = mem-bookedMB(r.DiskGB), files-bookedMB(r.DiskGB)
	}
	return r.MemMB <= mem && files >= 0 && s.poolGB() <= disk
}

// limitMB includes any extra memory. The original request never changes.
func (b *boxState) limitMB() int { return max(b.spec.limitMB(), b.MemMaxMB) }

// bookedMB is what the box counts for among the others, and how much of it
// is for files. By the first grant even the allowance for files may have
// gone to processes. Count the whole limit until the box gives it back.
func (b *boxState) bookedMB() (mem, files int) {
	mem = b.spec.MemMB
	if b.spec.InMemory {
		files = min(filesMB(b.spec.DiskGB), max(bookedMB(b.spec.DiskGB), b.usage.DiskMB-b.usage.LayerMB))
	}
	if b.MemMaxMB > b.spec.limitMB() {
		return b.MemMaxMB, files
	}
	return min(b.spec.limitMB(), max(mem+files, b.usage.MemMB)), files
}

// overMB is how much more the box holds, files in memory included, than was counted on
// when it came in. A later grant protects admission, not eviction priority.
func (b *boxState) overMB(holds int) int {
	n := holds - b.spec.MemMB
	if b.spec.InMemory {
		n -= bookedMB(b.spec.DiskGB)
	}
	return max(0, n)
}

// Recover borrowed memory first, largest excess over the original
// limit first. Without a grant keep the usual order by urgency and
// booking. Weigh includes files in memory, unlike the last heartbeat.
func mostOver(l []*boxState, held map[string]int) *boxState {
	return slices.MinFunc(l, func(x, y *boxState) int {
		class := func(b *boxState) int {
			switch over := b.overMB(held[b.ID]) > 0; {
			case over && !b.urgent && (b.cur == nil || !b.cur.urgent()):
				return 0
			case over:
				return 1
			}
			return 2
		}
		// First recover borrowed memory. A box using its full tmpfs
		// allowance may be above its partial booking without borrowing.
		excess := func(b *boxState) int {
			if b.MemMaxMB <= b.spec.limitMB() {
				return 0
			}
			return max(0, held[b.ID]-b.spec.limitMB())
		}
		return cmp.Or(cmp.Compare(excess(y), excess(x)), cmp.Compare(class(x), class(y)),
			cmp.Compare(y.overMB(held[y.ID]), x.overMB(held[x.ID])),
			cmp.Compare(held[y.ID], held[x.ID]),
			y.created.Compare(x.created))
	})
}

// really keeps new tasks away from memory that is there on paper only: the tasks
// together may take more than there is. New ones stop at 15 % of the machine, and at 5 %
// one of those that are there has to go, see mostOver.
func (a *Agent) really(mem, free, floor int) int {
	if a.Cfg.Class == "guest" || floor == 0 {
		return mem
	}
	return min(mem, a.Cfg.MemMB-3*floor, max(0, free-3*floor))
}

// mostMB is the memory that the largest task can ask for: more is never free, see really.
func (a *Agent) mostMB() int {
	_, floor := a.Host.Memory()
	return a.really(a.Cfg.MemMB, a.Cfg.MemMB, floor)
}

// freeLocked counts what nobody has: cores, MB of memory, how many of these files may
// take, and GB of disk.
func (a *Agent) freeLocked() (cores, mem, files, disk int) {
	cores, _ = a.coresLeftLocked(a.Now())
	budget, files, disk := a.spaceLocked()
	return cores, budget.free(), files, disk
}

// Device faults block new work, but unlike loss of the firewall they
// must not evict running tasks during an upgrade.
func (a *Agent) checkDevices() error {
	if h, ok := a.Host.(interface{ Devices() error }); ok {
		return h.Devices()
	}
	return nil
}

// Reserve books room for a task, or explains why there is none. The decision and the
// booking happen under one lock, so two callers can never get the same core.
func (a *Agent) Reserve(peer string, r api.BoxRequest) (*api.Box, *api.Fail) {
	if f := a.check(&r); f != nil {
		return nil, f
	}
	devices := a.checkDevices()
	prediction := a.pastOf(peer, &r)
	open := a.Host.Isolated()                            // may run nft: not under the lock
	selfTest := peer == "root" && r.Agent == "self-test" // from setup, on the server
	free, floor := a.Host.Memory()
	held := a.RT.Weigh()
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.Now()
	if w := a.waiters[r.RequestID]; w != nil && !a.sameOwner(peer, w.Client) {
		return nil, api.Failf("bad-request", "bad request id") // its place would go to somebody else
	}
	for _, b := range a.boxes {
		if b.reqID == r.RequestID && b.peer == peer && !b.closing {
			c := b.Box // the reply to an earlier try was lost
			return &c, nil
		}
	}
	if a.ending != "" {
		return nil, api.Failf("draining", "the agent on %s is about to stop", a.Cfg.Name)
	}
	if devices != nil {
		return nil, api.Failf("pressured", "%s: %v", a.Cfg.Name, devices)
	}
	if a.closedTo(peer, r.Agent) && !selfTest {
		return nil, api.Failf("draining", "%s is taken out of work", a.Cfg.Name)
	}
	if !selfTest && a.unproven() { // under the lock: setup writes the mark and then counts the tasks
		return nil, api.Failf("draining", "%s has not passed its self-test yet", a.Cfg.Name)
	}
	if a.strain != "" {
		return nil, api.Failf("pressured", "%s is busy with its own services: %s", a.Cfg.Name, a.strain)
	}
	if open != nil {
		return nil, api.Failf("internal", "%s cannot isolate tasks: %v", a.Cfg.Name, open)
	}
	a.silentLocked(now)
	me, first, urgent := a.waiters[r.RequestID], waitBegan(now, &r), r.Urgent
	if me != nil {
		// During the preference window the client keeps polling. A later
		// sample can recover time lost to the first round trip. waitBegan
		// bounds the age just as it does when a client joins after a restart.
		if r.Prefer && first.Before(me.first) {
			me.first, me.SinceMS = first, first.UnixMilli()
		}
		first = me.first
		r.Urgent = r.Urgent || me.front
	}
	front := me != nil && me.front
	cores, _ := a.coresLeftLocked(now)
	budget, files, disk := a.spaceLocked()
	mem := a.really(budget.free(), free, floor)
	if a.steps.Stop.Active {
		mem = 0
	}
	space := budget.room(mem, files, disk)
	room, late, extra := cores, r.LateCores && a.Cfg.Class != "guest", false
	if late {
		room, space.mem, space.full, extra = a.roomLocked(&r, now, space.mem, space.full)
	} else if r.Alone() {
		_, room = a.coresLeftLocked(now)
	}
	size, mem, available := space.size(r, prediction)
	refuse := func(f *api.Fail) (*api.Box, *api.Fail) {
		if me == nil {
			if len(a.waiters) >= 1000 {
				return nil, f
			}
			me = &waiter{first: first, ask: &r, diskGB: r.DiskGB, Waiter: api.Waiter{RequestID: r.RequestID, Agent: r.Agent, Client: peer,
				Project: r.Project, Command: r.Command, CPU: r.CPU, MemMB: r.MemMB, SinceMS: first.UnixMilli(), Machines: []string{a.Cfg.Name}}}
			a.waiters[r.RequestID] = me
		}
		if me.ask.Prefer != r.Prefer {
			ask := *me.ask
			ask.Prefer = r.Prefer
			me.ask = &ask
		}
		lacks := a.lacks(&size, room, mem, available, disk)
		if me.Client == peer { // another machine may know the name, but the files are not its
			if me.Coming = r.Coming; f.Code == "files" {
				lacks = []string{api.WaitFiles}
			}
		}
		me.refused(now, lacks)
		me.last = now
		a.dispatchLocked() // idle boxes may have cores for it
		return nil, f
	}
	if a.Cfg.Class == "guest" {
		// Room on paper is not enough: it must be there after every task took all of its own.
		free = a.unpromisedLocked(free, held)
		if free-r.MemMB < floor {
			// Nobody queues for this: it is not a task that has to end first.
			return nil, api.Failf("pressured", "%s needs its memory for its own services: %d MB are free for tasks now", a.Cfg.Name, max(0, free-floor))
		}
	}
	inMemory := a.Cfg.alone(&r) && a.fitsMemoryLocked(&size, mem, available, disk)
	if room < r.CPU || !inMemory && !fits(&size, false, mem, available, disk) {
		if extra {
			return refuse(api.Failf("full", "%s has given its cores to others; there is room to wait for them with %d cores, %d MB and %d GB", a.Cfg.Name, room, mem, disk))
		}
		return refuse(api.Failf("full", "%s has %d cores, %d MB and %d GB free", a.Cfg.Name, room, mem, disk))
	}
	if now.Before(a.hears) && !selfTest {
		return refuse(api.Failf("full", "%s has just started and asks who else is waiting", a.Cfg.Name))
	}
	place := placeOf(first, r.Urgent, front)
	bars := a.barsLocked(now)
	if (!late || r.CoresNow) && bars.afterWhole(place) && a.wholeCores(&r) && !selfTest {
		return refuse(api.Failf("full", "%s is waiting for an earlier measurement", a.Cfg.Name))
	}
	lastPlace := extra && !r.Urgent && a.lastPlaceLocked(now, place, r.CPU, room, space)
	if (bars.stop(late, place) || lastPlace) && !selfTest {
		return refuse(api.Failf("full", "%s keeps the free room for a task that has waited longer", a.Cfg.Name))
	}
	if r.Coming && len(a.filesFirst()) > 0 { // else its client goes on inside the box
		return refuse(api.Failf("files", "%s has room and waits for the files", a.Cfg.Name))
	}
	base, ok := a.uidLocked(r.CacheKey)
	if !ok {
		return nil, api.Failf("internal", "%s ran out of user id ranges", a.Cfg.Name)
	}
	h := a.handsFor(&r, late, first, now)
	h.front, h.urgent = front, urgent
	if !late && h.cores == nil { // others share theirs with nobody
		return refuse(api.Failf("full", "%s has %d cores, %d MB and %d GB free", a.Cfg.Name, 0, mem, disk))
	}
	delete(a.waiters, r.RequestID)
	id := a.Cfg.Name + "-" + newID()
	for a.boxes[id] != nil {
		id = a.Cfg.Name + "-" + newID()
	}
	cpus := h.cores
	if late {
		cpus = a.cores
	}
	b := &boxState{hands: h, peer: peer, reqID: r.RequestID, created: now, ready: make(chan struct{}), cancel: make(chan struct{}), filling: make(chan struct{}, 1), stopped: make(chan struct{}), gone: make(chan struct{}), last: id, execReq: map[string]string{}, procs: newProcWatch(),
		spec: BoxSpec{ID: id, CPUs: cpus, Late: late, MemMB: r.MemMB, DiskGB: r.DiskGB, InMemory: inMemory, Image: r.Image, CacheKey: r.CacheKey, FreshCache: r.FreshCache, UIDBase: base},
		Box: api.Box{MemoryStep: a.steps.level(), ID: id, Machine: a.Cfg.Name, State: "creating", Agent: r.Agent, Client: peer, Project: r.Project, Command: r.Command,
			Image: r.Image, Keep: r.Keep, CPU: r.CPU, CPUs: coreList(h.cores), MemMB: r.MemMB, DiskGB: r.DiskGB, Files: api.FilesDisk, CreatedMS: now.UnixMilli()}}
	if inMemory {
		b.Files = api.FilesMemory
	}
	b.pastMB = prediction
	b.choice = r.Choice
	b.spec.Vouched = vouched(&r)
	b.hold = lease
	b.hardStop = now.Add(keepMax)
	if r.Keep {
		b.holders, b.named = map[string]string{}, r.Named
		b.hold = min(max(time.Duration(r.HoldS)*time.Second, 5*time.Minute), 12*time.Hour)
	}
	b.setExpires(now.Add(lease)) // the hold starts once the client has seen the box ready
	b.waited(me, now)
	b.tally.heldTo = now
	a.boxes[id] = b
	select {
	case a.taken <- struct{}{}:
	default:
	}
	a.step(func() { a.create(b) })
	c := b.Box
	return &c, nil
}

// coreList writes cores the way Linux does: "1-8,10".
func coreList(v []int) string {
	v = slices.Sorted(slices.Values(v))
	var s []string
	for i := 0; i < len(v); {
		j := i
		for j+1 < len(v) && v[j+1] == v[j]+1 {
			j++
		}
		if i == j {
			s = append(s, strconv.Itoa(v[i]))
		} else {
			s = append(s, fmt.Sprintf("%d-%d", v[i], v[j]))
		}
		i = j + 1
	}
	return strings.Join(s, ",")
}

func joinInts(v []int) string {
	s := make([]string, len(v))
	for i, n := range v {
		s[i] = strconv.Itoa(n)
	}
	return strings.Join(s, ",")
}

// uidLocked gives every project its own range of host uids, so that even a process that
// got out of its container could not touch another project's files.
func (a *Agent) uidLocked(key string) (int, bool) {
	if key == "" {
		// No shared files: any range that nobody uses right now.
		used := map[int]bool{}
		for _, b := range a.boxes {
			used[b.spec.UIDBase] = true
		}
		for i := maxProjects; i < maxProjects+tempRanges; i++ {
			if u := uidFirst + i*uidRange; !used[u] {
				return u, true
			}
		}
		return 0, false
	}
	if u, ok := a.persist.UIDs[key]; ok {
		return u, true
	}
	if len(a.persist.UIDs) >= maxProjects {
		return 0, false
	}
	u := uidFirst + len(a.persist.UIDs)*uidRange
	a.persist.UIDs[key] = u
	a.saveLocked()
	return u, true
}

func (b *boxState) setExpires(t time.Time) {
	if t.After(b.hardStop) {
		t = b.hardStop
	}
	b.expires, b.ExpiresMS = t, t.UnixMilli()
}

func (a *Agent) create(b *boxState) {
	ctx, cancel := context.WithTimeout(context.Background(), createBudget)
	defer cancel()
	go func() {
		select {
		case <-b.cancel:
			cancel()
		case <-ctx.Done():
		}
	}()
	spec := b.spec
	var cacheNote string
	spec.cacheNote = &cacheNote
	err := a.RT.Create(ctx, spec)
	a.mu.Lock()
	closing, evicted := b.closing, false
	if err != nil && closing {
		// It was called off. That is no fault of the server, and Wait says that the box is gone.
	} else if err != nil {
		log.Printf("%s: create: %v", b.ID, err)
		why := a.guarded(b.ID)
		if why == "" && a.endedAll(b.created) {
			why = "it ended all tasks"
		}
		if evicted = why != ""; evicted {
			b.fail = api.Failf("pressured", "%s is busy with its own services: %s", a.Cfg.Name, why)
		} else if f, ok := err.(*api.Fail); ok {
			b.fail = f
		} else {
			b.fail = api.Failf("internal", "%s could not start a container: %v", a.Cfg.Name, err)
		}
		b.Error = b.fail.Msg
	} else if !closing {
		b.CacheNote = cacheNote
		b.State, b.readyAt = "idle", a.Now()
		b.setExpires(b.readyAt.Add(lease))
		a.watchMemoryLocked(b)
	}
	close(b.ready)
	a.mu.Unlock()
	if err != nil && !closing {
		a.closeSoon(b.ID, map[bool]string{false: "lost", true: "evicted"}[evicted], b.fail.Msg)
	}
}

func (b *boxState) isStopped() bool {
	select {
	case <-b.stopped:
		return true
	default:
		return false
	}
}

// Stop is Close for a caller who only wants the task to end: it does not wait for the
// deletion of its files.
func (a *Agent) Stop(id, result, reason string) *api.Fail {
	a.mu.Lock()
	b := a.boxes[id]
	a.mu.Unlock()
	if b == nil {
		return a.Close(id, result, reason)
	}
	done := make(chan *api.Fail, 1)
	go func() { done <- a.Close(id, result, reason) }()
	select {
	case f := <-done:
		return f
	case <-b.stopped:
		return nil
	}
}

// Close stops whatever runs in the box and removes it. Room is given back only after
// the container is really gone, cores and memory already when all its processes are.
func (a *Agent) Close(id, result, reason string) *api.Fail {
	a.mu.Lock()
	b := a.boxes[id]
	if b == nil {
		a.mu.Unlock()
		return api.Failf("not-found", "%s is not here: it finished, expired or never existed", id)
	}
	if b.closing {
		gone := b.gone
		a.mu.Unlock()
		<-gone
		return nil
	}
	a.beginClosingLocked(b, result, reason)
	execs := b.running()
	a.mu.Unlock()
	log.Printf("%s: closing (%s) %s", id, result, reason)
	a.remove(b, execs)
	return nil
}

// closeSoon is Close for a caller who does not wait, and who may hold the agent's lock. That
// the box has to go is known to the next agent too.
func (a *Agent) closeSoon(id, result, reason string) {
	a.gate.join()
	go func() {
		a.mu.Lock()
		b := a.boxes[id]
		if b == nil || b.closing {
			a.mu.Unlock()
			a.gate.leave()
			return
		}
		a.beginClosingLocked(b, result, reason)
		execs := b.running()
		a.mu.Unlock()
		a.gate.leave()
		log.Printf("%s: closing (%s) %s", id, result, reason)
		a.remove(b, execs)
	}()
}

func (b *boxState) running() (l []*execState) {
	for _, e := range []*execState{b.cur, b.prep} {
		if e != nil {
			l = append(l, e)
		}
	}
	return
}

func (a *Agent) beginClosingLocked(b *boxState, result, reason string) {
	b.closing, b.result, b.reason = true, result, reason
	close(b.cancel)
	b.State = "removing"
	for _, e := range b.running() {
		a.cutLocked(e, result, reason)
	}
	a.dropAllLocked(b, result, reason)
}

// remove takes a closing box away. It can take minutes and is no step: another agent begins
// it once more. Only what podman does in it is one, see Destroy.
func (a *Agent) remove(b *boxState, execs []*execState) {
	id := b.ID
	if len(execs) > 0 {
		// Podman says how a command ended some 60 ms after its end. So its processes are ended
		// first and podman is heard out: a command that was faster is done, and must not run again.
		_ = a.RT.KillNow(id) // if that fails Destroy does it
		defer time.AfterFunc(hearOut, func() {
			for _, e := range execs {
				e.cancel()
			}
		}).Stop()
	}
	stopped := sync.OnceFunc(func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if !b.isStopped() { // the agent before this one may have come so far
			b.tally.freed = a.Now()
			close(b.stopped)
		}
		a.dispatchLocked()
	})
	// A box that is still being created is let go first, b.cancel makes that soon. A podman
	// that is cut off beside the one that removes it could open the images to it, see shutDoors.
	<-b.ready
	for i := 0; ; i++ {
		err := a.RT.Destroy(id, stopped)
		if err == nil {
			break
		}
		log.Printf("%s: destroy: %v", id, err)
		time.Sleep(min(time.Duration(i+1)*time.Second, 30*time.Second))
	}
	for _, e := range execs {
		<-e.finished
	}
	a.lastWord(b)
	stopped()
	a.mu.Lock()
	delete(a.boxes, id)
	if l := a.logs[id+".0"]; l != nil {
		l.remove()
		delete(a.logs, id+".0")
	}
	// An abandoned probe goes in the box record below with zero commands.
	// Reporting exit 125 as well would invent a failed run on this server.
	if result, reason := b.result, b.reason; b.execs == 0 && reason != unusedProbe || b.Keep && strings.HasPrefix(reason, api.MemoryStop) && !slices.ContainsFunc(a.history, memoryReceipt(id)) {
		// The first command already owns the bare id. Use the reserved
		// setup suffix for the box itself, never a user's command number.
		if b.execs > 0 {
			id += ".0"
		}
		now := a.Now()
		a.addHistoryLocked(api.Done{ID: id, Machine: a.Cfg.Name, Agent: b.Agent, Client: b.Client, Project: b.Project, Command: b.Command,
			MemoryGrowth: b.MemoryGrowth, Result: result, Reason: reason, ExitCode: 125, CPU: b.CPU, CPUs: b.CPUs, MemMB: b.spec.limitMB(), Files: b.Files, StartedMS: b.CreatedMS, FinishedMS: now.UnixMilli(), DurationMS: now.UnixMilli() - b.CreatedMS, Waited: b.takeTallyLocked()})
	}
	a.dropLogsLocked(b)
	a.endedLocked(b, b.result)
	close(b.gone)
	a.mu.Unlock()
}

// Wait returns the box once it left the creating state, or after d.
func (a *Agent) Wait(ctx context.Context, id string, d time.Duration) (*api.Box, *api.Fail) {
	a.mu.Lock()
	b := a.boxes[id]
	a.mu.Unlock()
	if b == nil {
		if why := a.guarded(id); why != "" {
			return nil, api.Failf("pressured", "%s is gone: %s", id, why)
		}
		return nil, a.missingBox(id, "%s is not here: it finished, expired or never existed")
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-b.ready:
	case <-t.C:
	case <-ctx.Done():
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if b.fail != nil {
		return nil, b.fail
	}
	if b.closing {
		if why := a.guarded(id); why != "" {
			return nil, api.Failf("pressured", "%s is gone: %s", id, why)
		}
		return nil, a.missingBoxLocked(b, id)
	}
	if b.State != "creating" {
		a.touchLocked(b) // the client knows about the box now
	}
	c := b.Box
	return &c, nil
}

// choice is what the tree of a box was sent with, or nil.
func (a *Agent) choice(id string) *api.Choice {
	a.mu.Lock()
	defer a.mu.Unlock()
	if b := a.boxes[id]; b != nil {
		return b.choice
	}
	return nil
}

// exclude adds to what later trees for the box must leave out.
func (a *Agent) exclude(id, holder string, more []string) *api.Fail {
	a.mu.Lock()
	defer a.mu.Unlock()
	b := a.boxes[id]
	if b == nil || b.closing {
		return api.Failf("not-found", "%s is gone", id)
	}
	if b.strangerLocked("", holder) {
		return tookOver(id)
	}
	c := api.Choice{} // a new one: the old may be on its way to somebody
	if b.choice != nil {
		c = *b.choice
	}
	all := slices.Concat(c.Exclude, more)
	slices.Sort(all)
	c.Exclude = slices.Compact(all)
	b.choice = &c
	return nil
}

// Renew keeps a box, and the command its client is watching, alive.
func (a *Agent) Renew(id string, hold time.Duration) (*api.Box, *api.Fail) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.renewLocked(id, hold)
}

func (a *Agent) renewLocked(id string, hold time.Duration) (*api.Box, *api.Fail) {
	b := a.boxes[id]
	if b == nil || b.closing {
		return nil, a.missingBoxLocked(b, id)
	}
	if hold > 0 && b.Keep {
		b.hold = min(max(hold, 5*time.Minute), 12*time.Hour)
	}
	b.heardLocked("")
	a.touchLocked(b)
	c := b.Box
	return &c, nil
}

func (a *Agent) touchLocked(b *boxState) {
	h := b.hold
	if b.State == "creating" || b.cur != nil || len(b.queue) > 0 {
		h = lease // somebody must be watching; the long hold is for idle time
	}
	b.setExpires(a.Now().Add(h))
}

// ready returns a live box for file transfer or a command.
func (a *Agent) usable(id, holder string) (*boxState, *api.Fail) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.usableLocked(id, holder)
}

func (a *Agent) usableLocked(id, holder string) (*boxState, *api.Fail) {
	b := a.boxes[id]
	if b == nil || b.closing {
		return nil, a.missingBoxLocked(b, id)
	}
	if b.strangerLocked("", holder) {
		return nil, tookOver(id)
	}
	if b.State == "creating" {
		return nil, api.Failf("busy", "%s is still being created", id)
	}
	a.touchLocked(b)
	return b, nil
}

// Start takes a command for the box. They run one at a time, each when there are cores for
// it. A client that cannot wait for the one before is refused. A step of our own needs no
// cores and goes beside them.
func (a *Agent) Start(id string, r api.ExecRequest) (string, *api.Fail) {
	if r.Command == "" || len(r.Command) > 128<<10 {
		return "", api.Failf("bad-request", "the command is empty or longer than 128 KB")
	}
	if r.Cwd != "" && !filepath.IsLocal(r.Cwd) {
		return "", api.Failf("bad-request", "the directory must be inside the tree")
	}
	for k := range r.Env {
		if !api.EnvRe.MatchString(k) {
			return "", api.Failf("bad-request", "bad variable name %q", k)
		}
	}
	if r.TimeoutS <= 0 || r.TimeoutS > int(keepMax/time.Second) {
		r.TimeoutS = 1800
	}
	if f := a.willing(&r); f != nil {
		return "", f
	}
	// The box's project, agent, image and limits never change. Read them
	// without the lock, then check the box is still ours and usable.
	a.mu.Lock()
	box := a.boxes[id]
	a.mu.Unlock()
	if box == nil {
		return "", a.missingBox(id, "%s is gone")
	}
	past := a.pastRunsOf(box.peer)
	same := sameKey(box.Project, box.spec.Image, &r)
	var pattern string
	var advice *api.Advice
	var short, brief bool
	if !r.Prep && box.late {
		short, brief = recentLengths(past, same)
	}
	prediction := 0
	if !r.Prep && box.pastMB > 0 {
		prediction = reserveHistory(past, box.Project, cut(api.ShownCommand(r.Command), 2000), box.spec.MemMB)
	}
	if !r.Prep && !a.adviceOff() {
		pattern = patternKey(box.Project, api.ShownCommand(r.Command))
		advice = predict(past, keysFor(same, pattern, box.Agent, box.Project), box.spec.limitMB())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	b, f := a.usableLocked(id, r.Holder)
	if f != nil {
		return "", f
	}
	if b != box {
		return "", api.Failf("not-found", "%s is gone", id)
	}
	if eid := b.execReq[r.RequestID]; eid != "" && r.RequestID != "" {
		return eid, nil // the reply to an earlier try was lost
	}
	if a.ending != "" && r.Prep {
		return "", api.Failf("not-found", "%s is gone: %s", id, a.ending) // the word after which older clients begin again
	}
	if r.Prep && b.prep != nil {
		return "", api.Failf("busy", "%s is just being filled", id)
	}
	if !r.Prep && !r.Queue && (b.cur != nil || len(b.queue) > 0) {
		return "", api.Failf("busy", "%s already runs a command", id)
	}
	if !r.Prep && len(b.queue) >= maxQueued {
		return "", api.Failf("busy", "%d commands already wait in %s", len(b.queue), id)
	}
	eid := id + ".0"
	if !r.Prep {
		if b.execs++; b.execs == 1 {
			eid = id
		} else {
			eid = fmt.Sprintf("%s.%d", id, b.execs)
		}
	}
	if old := a.logs[eid]; old != nil {
		old.remove()
		delete(a.logs, eid) // a closed one could not be handed to the next agent
	}
	l, err := newExecLog(filepath.Join(a.LogDir, eid+".log"), maxExecLog)
	if err != nil {
		return "", api.Failf("internal", "log: %v", err)
	}
	a.logs[eid] = l
	a.trimLogsLocked()
	b.execReq[r.RequestID] = eid
	ctx, cancel := context.WithCancel(context.Background())
	b.quietCPU = false
	e := &execState{id: eid, box: b, req: r, same: same, pattern: pattern, advice: advice, pastMB: prediction,
		started: a.Now(), cancel: cancel, log: l, finished: make(chan struct{}), inLine: inLine{ctx: ctx, short: short, brief: brief}}
	if !r.Prep {
		e.waited = b.takeTallyLocked()
		b.bequeathLocked(e)
		if b.Keep {
			b.holders[eid] = r.Holder
		}
		if a.ending != "" {
			e.queued = e.started
			a.endLocked(e, "lost", 0, a.ending) // it keeps its place in the line, which a refusal would cost it
			return eid, nil
		}
		a.queueLocked(e)
		return eid, nil
	}
	if b.cur == nil {
		b.State, b.StartedMS = "running", e.started.UnixMilli()
	}
	// Whoever watches the box still sees its command, and that keeps its own lease.
	b.prep = e
	if b.execs == 0 {
		b.last = eid
	}
	e.pass = newPass(&a.gate)
	go a.run(ctx, e)
	return eid, nil
}

func (a *Agent) run(ctx context.Context, e *execState) {
	defer e.pass.over()
	if !e.req.Prep && !a.enter(e) {
		return
	}
	// A quiet box only samples once per second. Wake its listener
	// before the command can fill memory.
	wakeMemory(e.box)
	cg := a.RT.Cgroup(e.box.ID)
	if e.req.Prep {
		cg = "" // a step of ours: a crash beside it is the command's
	}
	e.crash = a.crashes.begin(cg)
	a.watch(ctx, e, func(s ExecSpec) (int, error) {
		if err := a.mark(e); err != nil {
			return -1, err
		}
		s.Args, s.Root, s.Cwd, s.Env = []string{"box-exec", e.req.Command}, e.req.Root, e.req.Cwd, e.req.Env
		return a.RT.Exec(ctx, e.box.ID, s)
	})
}

// left is how much of its time a command still has.
func (e *execState) left(now time.Time) time.Duration {
	return time.Duration(e.req.TimeoutS)*time.Second - now.Sub(e.started)
}

// watch is with a command until its end, and tells how that was. exec is the way to run it, or
// to go on with one that runs.
func (a *Agent) watch(ctx context.Context, e *execState, exec func(ExecSpec) (int, error)) {
	b := e.box
	tm := time.AfterFunc(e.left(a.Now()), func() {
		a.mu.Lock()
		a.cutLocked(e, "timeout", fmt.Sprintf("time limit of %d s", e.req.TimeoutS))
		over := e.over
		a.mu.Unlock()
		if over { // podman has yet to say how
			time.AfterFunc(hearOut, e.cancel)
			return
		}
		e.cancel()
	})
	code, err := exec(ExecSpec{Stdout: e.log.writer(api.FrameStdout), Stderr: e.log.writer(api.FrameStderr), Begun: func() {
		a.mu.Lock()
		e.begun = true
		a.mu.Unlock()
		e.pass.runs()
	}, Child: func(c *Child) {
		a.mu.Lock()
		e.child = c
		begun := e.begun
		a.mu.Unlock()
		if begun { // under the agent before this one
			e.pass.runs()
		}
	}, Ended: e.pass.ends})
	e.pass.ends()
	// How it ended is settled here. What follows takes time, and a stop that comes meanwhile
	// would make a client run a second time what has been done.
	a.mu.Lock()
	unheard := e.over || err != nil && a.unheard(e)
	e.over, e.child = true, nil
	stop, reason, evicted := e.stop, e.reason, false
	// 137 is our own SIGKILL, and 143 the SIGTERM for all of a server that goes down. From 125
	// on it may be podman that failed before the command began. Even
	// after it began, podman can report 255 if eviction removed the
	// container before it could return the exit status. Only a recorded
	// memory step qualifies: Guard kills before checking for an already
	// finished command, which may have returned 255 on its own.
	removed := code == 255 && e.stop == "evicted" && b.closing && strings.HasPrefix(e.reason, api.MemoryStop)
	ours := !unheard && (err != nil || code == 137 || code == 143 || removed || code >= 125 && !e.begun)
	if !ours {
		stop, reason = "", "" // it has ended by itself: whoever wanted to stop it came too late
	} else if stop == "" {
		if why := a.guarded(b.ID); why != "" {
			stop, reason, evicted = "evicted", why, true // Guard also closes the box
		}
	}
	a.mu.Unlock()
	crashed := a.crashes.end(e.crash)
	tm.Stop()
	e.cancel()
	a.warnLeft(e)
	u := a.RT.Usage(b.ID)
	a.mu.Lock()
	closing, layer, full, noCache := b.closing || evicted, b.layer || u.LayerFull, b.full || u.Full, b.noCache || u.CacheFull
	way := e.way()
	growth, limit := b.MemoryGrowth, b.limitMB()
	if u.CPUSeconds == 0 { // the container is already gone
		// A memory eviction can erase the counters between Exec and
		// Usage. Keep a known stop or local OOM. A late eviction alone
		// cannot justify replaying a command with a final reading.
		if code == 137 && err == nil && stop == "" && b.closing && memoryEviction(b.result, b.reason) &&
			!u.OOMKnown && b.usage.OOMKills <= e.base.OOMKills {
			stop, reason = b.result, b.reason
		}
		u = b.usage
	}
	if u.OOMKills > e.base.OOMKills && b.pressure.KillLimit > 0 && (b.pressure.Kills == u.OOMKills || b.pressure.OOMUntil.After(a.Now())) {
		limit = b.pressure.KillLimit
	} else if u.OOMKills > e.base.OOMKills && b.pressure.Unconfirmed > 0 && u.PeakMB <= b.pressure.Unconfirmed {
		limit = b.pressure.Unconfirmed
	}
	cpus := b.CPUs // a step of ours may run while the box is given others
	begun, neighborBusy := e.begun, b.prep != nil || len(b.filling) > 0
	a.mu.Unlock()
	lostLauncher := err != nil && !unheard && begun && !neighborBusy
	if (stop != "" || lostLauncher) && !closing && !e.req.Prep {
		// The command was cut or lost its launcher while the box stays: nothing of the command
		// may survive. A step of ours ends by itself, and the command beside it must not be hit.
		if kerr := a.RT.KillAll(b.ID); kerr != nil {
			log.Printf("%s: killall: %v", b.ID, kerr)
			closeResult, closeReason := stop, reason
			if closeResult == "" {
				closeResult, closeReason = "lost", cut(err.Error(), 300)
			}
			a.closeSoon(b.ID, closeResult, closeReason)
		}
	}
	d := api.Done{ID: e.id, Machine: a.Cfg.Name, Agent: b.Agent, Client: b.Client, Project: b.Project, Command: cut(api.ShownCommand(e.req.Command), 2000),
		MemoryGrowth: growth, CPU: b.CPU, CPUs: cpus, MemMB: b.spec.limitMB(), Files: b.Files, StartedMS: e.started.UnixMilli(), ExitCode: code, Result: "ok", Reason: reason, Wanted: e.req.Wanted, Way: way, PatienceS: e.patience()}
	d.MemPeakMB, d.CPUSeconds = u.PeakMB, max(0, u.CPUSeconds-e.base.CPUSeconds)
	oom := u.OOMKills > e.base.OOMKills
	// A kill by an ancestor raises oom_kill here without raising oom.
	// Compare this command's snapshots: a kept box can have earlier OOMs.
	// Fall back to the old peak estimate only for incomplete counters
	// (including a command handed over by an older agent).
	serverOOM := d.MemPeakMB < limit*9/10
	if u.OOMKnown && e.base.OOMKnown && u.OOMs >= e.base.OOMs {
		serverOOM = u.OOMs == e.base.OOMs
	}
	room := fmt.Sprintf("%d MB of memory", limit)
	if b.spec.InMemory {
		room = fmt.Sprintf("%d MB of memory, %d MB of them for files", limit, filesMB(b.DiskGB))
	}
	switch {
	case stop != "":
		d.Result = stop
		d.ExitCode = map[string]int{"timeout": 124, "stopped": 130}[stop]
		if d.ExitCode == 0 {
			d.ExitCode = 125
		}
	case err != nil && unheard:
		d.Result, d.ExitCode, d.Reason = "failed", 125, nobodyKnows
	case err != nil:
		d.Result, d.ExitCode, d.Reason = "lost", 125, cut(err.Error(), 300)
	case code == 137 && oom && serverOOM:
		d.Result, d.ExitCode, d.Reason = "evicted", 125, "the server itself ran out of memory"
		if _, _, _, enabled := a.memorySample(); enabled {
			// A reading taken after the kill includes the memory it freed.
			d.Reason = memoryReason(b, d.MemPeakMB, nil)
		}
	case code != 0 && oom && serverOOM:
		// The shell may have caught a child's death and run more commands.
		// Preserve its exit code and never replay the whole script.
		d.Result = "failed"
		d.Reason = "the server itself ran out of memory and killed a process in this command. " +
			memoryCharge(b, d.MemPeakMB, nil) + ". Berth will not retry a partially completed command automatically."
		e.note("%s: a process was killed for low server memory. Check which steps finished before running the command again.", e.id)
	case code != 0 && oom:
		d.Result, d.Reason = "oom", "needed more than its "+room
	case code != 0 && (full || layer && !b.spec.InMemory):
		d.Result, d.Reason = "failed", fmt.Sprintf("its files filled all %d GB it had for them (ask for more with --disk)", b.DiskGB)
	case code != 0 && layer && b.spec.InMemory:
		d.Result, d.Reason = "failed", fmt.Sprintf("what it installed as root filled all %d GB there are for that (repeat with --files disk and more --disk)", b.spec.poolGB())
	case code != 0 && noCache:
		d.Result, d.Reason = "failed", fmt.Sprintf("the package cache of the project is full, %d GB (repeat it: a new task gets an empty one)", a.Cfg.ProjectCacheGB())
	case code != 0:
		d.Result = "failed"
	case oom:
		d.Reason = killedAnyway + room + ", yet the command returned 0"
	}
	d.Crash = crashOf(&d, crashed)
	a.mu.Lock()
	end := a.Now()
	d.FinishedMS = end.UnixMilli()
	d.DurationMS = d.FinishedMS - d.StartedMS
	d.Same, d.Pattern, d.Advice = e.same, e.pattern, e.advice
	d.CoreRule, d.TimeoutS = e.coreRule, e.req.TimeoutS
	d.Waited, b.tally.cpu = e.waited, max(b.tally.cpu, u.CPUSeconds)
	var forgotten error
	if e.req.Prep {
		b.prep = nil
	} else {
		b.cur, b.idleAt = nil, end
		if !b.closing {
			a.touchLocked(b)
		}
		forgotten = a.addHistoryLocked(d)
		a.ranLocked(e)
	}
	if b.cur == nil && b.prep == nil {
		b.StartedMS = 0
		if !b.closing {
			b.State = "idle"
		}
	}
	a.dispatchLocked()
	a.mu.Unlock()
	a.unmark(e, forgotten) // before anybody hears of it
	if !e.req.Prep && !b.Keep {
		d.Hint = a.hintFor(&d, b.spec.MemMB)
	}
	e.finish(&d)
}

// stopLocked says why a command has to end. The first word counts, and none does once it has
// ended by itself.
func (e *execState) stopLocked(result, reason string) {
	if e.stop == "" && !e.over {
		e.stop, e.reason = result, reason
	}
}

// hearOut is how long podman gets to say how a command ended that was killed.
const hearOut = 5 * time.Second

// guardPatience is how long the memory of a killed task counts as good as free.
const guardPatience = 1500 * time.Millisecond

// quiet says that there are no tasks. It never waits: who holds the lock may be busy with one.
func (a *Agent) quiet() bool {
	if !a.mu.TryLock() {
		return false
	}
	defer a.mu.Unlock()
	return len(a.boxes) == 0
}

// Guard gives memory back before the kernel has to look for it: it would push out what the
// services of the server need first. Tenths of a second count here, so it runs between
// heartbeats, kills first and cleans up later, and never waits for the agent's lock, which
// may be held while the disk is at work.
func (a *Agent) Guard() {
	free, floor := a.Host.Memory()
	if free >= floor {
		return
	}
	a.gate.join()
	defer a.gate.leave()
	now, held := a.Now(), a.RT.Weigh()
	why := shortOf(free)
	all := free < floor/2 // too late to choose
	var kill []string
	coming, biggest := 0, ""
	a.guard.Lock()
	if all {
		a.allAt = now
	}
	for id, k := range a.killed {
		if now.Sub(k.at) > time.Hour {
			delete(a.killed, id)
		}
	}
	for id, mb := range held {
		if k, ok := a.killed[id]; ok {
			if now.Sub(k.at) < guardPatience {
				coming += mb
			}
			continue
		}
		if all {
			kill = append(kill, id)
		} else if biggest == "" || mb > held[biggest] || mb == held[biggest] && id < biggest {
			biggest = id
		}
	}
	// Ending a task that holds next to nothing helps nobody.
	if !all && free+coming < floor && biggest != "" && held[biggest] >= 64 {
		kill = append(kill, biggest)
	}
	for _, id := range kill {
		a.killed[id] = guardKill{now, why} // before its end is noticed
	}
	a.guard.Unlock()
	if all {
		if err := a.RT.KillEverything(); err != nil && len(kill) > 0 {
			log.Printf("kill all tasks: %v", err)
		}
	}
	for _, id := range kill {
		if !all {
			if err := a.RT.KillNow(id); err != nil {
				log.Printf("%s: kill: %v", id, err)
			}
		}
		a.closeSoon(id, "evicted", why)
	}
	if len(kill) > 0 || all {
		a.step(func() { // no new tasks for a while
			a.mu.Lock()
			defer a.mu.Unlock()
			a.strain, a.calm, a.evicted = why, now, now
			for id, b := range a.boxes {
				// Those still being made are not weighed yet, and lost their container too.
				if all && b.State == "creating" && !b.closing && a.markKilled(id, now, why) {
					a.closeSoon(id, "evicted", why)
				}
			}
		})
	}
}

type guardKill struct {
	at  time.Time
	why string
}

// markKilled says false if Guard has ended this box before.
func (a *Agent) markKilled(id string, now time.Time, why string) bool {
	a.guard.Lock()
	defer a.guard.Unlock()
	if _, ok := a.killed[id]; ok {
		return false
	}
	a.killed[id] = guardKill{now, why}
	return true
}

// endedAll says whether Guard has ended everything since then. A box that was being made at
// that moment has no other sign of it.
func (a *Agent) endedAll(since time.Time) bool {
	a.guard.Lock()
	defer a.guard.Unlock()
	return !a.allAt.IsZero() && !a.allAt.Before(since)
}

// guarded says why Guard ended a box, or "".
func (a *Agent) guarded(id string) string {
	a.guard.Lock()
	defer a.guard.Unlock()
	return a.killed[id].why
}

func shortOf(freeMB int) string {
	return fmt.Sprintf("only %d MB of memory left on the machine", freeMB)
}

// The pressure steps, Guard and guest services each give a different reason.
func memoryEviction(result, reason string) bool {
	return result == "evicted" && (strings.HasPrefix(reason, api.MemoryStop) ||
		strings.HasSuffix(reason, " MB of memory left on the machine") ||
		strings.HasPrefix(reason, "its services wait for memory "))
}

// unprovenPath exists from an installation or update until the self-test has passed.
func unprovenPath(dir string) string { return filepath.Join(dir, "unproven") }

func (a *Agent) unproven() bool {
	_, err := os.Lstat(unprovenPath(a.Dir))
	return err == nil
}

// Tick is the agent's heartbeat: leases, strain, samples.
func (a *Agent) Tick() {
	a.gate.join()
	defer a.gate.leave()
	now := a.Now()
	strain, evict := a.Host.Strain()
	free, floor, total, steps := a.memorySample()
	open, busy := a.Host.Isolated(), a.Host.Cores()
	a.keepOwners()
	weightsOff := a.Cfg.Class == "guest" || a.weightsOff()
	if open != nil {
		strain = "tasks are not isolated: " + open.Error()
	}
	type victim struct{ id, result, reason string }
	var kill []victim
	a.mu.Lock()
	a.sampleStepsLocked(now, free, floor, total, steps)
	// If memory recovered between Strain and the sample, a transient
	// reading alone need not suspend admission for a minute.
	if steps && open == nil && evict && !a.steps.Evict.Active {
		strain, evict = "", false
	}
	switch {
	case strain != "":
		a.strain, a.calm = strain, now
	case a.strain != "" && now.Sub(a.calm) > calmFor:
		a.strain = ""
	}
	var live []*boxState
	for _, b := range a.boxes {
		if b.closing {
			continue
		}
		if now.After(b.expires) && !a.aloneLocked(b, now) {
			switch {
			case b.Keep && (b.cur != nil || len(b.queue) > 0) && now.Before(b.hardStop):
				// The caller vanished: stop its command, keep the box for its idle time.
				a.abandonBoxLocked(b)
			case b.Keep:
				kill = append(kill, victim{b.ID, "stopped", "its time ran out"})
			default:
				kill = append(kill, victim{b.ID, "client-lost", nobodyAsks})
			}
			continue
		}
		if b.cur != nil && now.After(b.cur.expires) {
			a.abandonLocked(b.cur)
		}
		live = append(live, b)
	}
	if open != nil {
		for _, b := range live {
			kill = append(kill, victim{b.ID, "evicted", strain})
		}
	} else if evict && len(live) > 0 && now.Sub(a.evicted) > 8*time.Second {
		// One at a time. A guest has more reasons than memory, see Strain: there the youngest
		// goes, which loses the least work. A main server has only this one, and the memory may
		// be back by now: the one before was still being cleaned up, or the lock was busy.
		var b *boxState
		if a.Cfg.Class == "guest" {
			b = slices.MaxFunc(live, func(x, y *boxState) int { return x.created.Compare(y.created) })
		} else if left, floor := a.Host.Memory(); left < floor {
			held := a.RT.Weigh()
			if steps {
				b = memoryVictim(live, held, floor-left)
				strain = memoryReason(b, held[b.ID], &left)
			} else {
				b = mostOver(live, held)
			}
		}
		if b != nil {
			kill = append(kill, victim{b.ID, "evicted", strain})
			a.evicted = now
		}
	}
	a.recallLocked(live)
	a.feelLocked(busy, now)
	a.dispatchLocked()
	scan := make(map[string]*execState)
	ids := make([]string, 0, len(live))
	for _, b := range live {
		if b.State != "creating" {
			ids = append(ids, b.ID)
			if e := b.cur; !weightsOff && b.late && b.CPU > 1 && e != nil && e.urgent() && !e.entered.IsZero() && !e.over && !b.unsure && !b.moving {
				scan[b.ID] = e
			}
		}
	}
	a.mu.Unlock()
	if len(ids) > 0 {
		a.Host.Busy()
	}
	for _, v := range kill {
		a.closeSoon(v.id, v.result, v.reason)
	}
	for _, id := range ids {
		u := a.RT.Usage(id)
		var sample demandSample
		if scan[id] != nil && u.CPUSeconds > 0 {
			sample = a.fs.demand(a.RT.Cgroup(id))
		}
		a.mu.Lock()
		b := a.boxes[id]
		if b != nil {
			b.quietCPU = false
		}
		if b != nil && !b.closing && u.CPUSeconds > 0 {
			t := a.Now()
			a.holdsLocked(b, t)
			if dt := t.Sub(b.sampled).Seconds(); !b.sampled.IsZero() && dt > 0 {
				b.quietCPU = b.State == "idle" && b.cur == nil && b.prep == nil && len(b.queue) == 0 && len(b.filling) == 0 && u.CPUSeconds == b.usage.CPUSeconds
				b.CPUUsed = float64(int(max(0, u.CPUSeconds-b.usage.CPUSeconds)/dt*100)) / 100
				if e := b.cur; b.late && e != nil && e.urgent() && !e.entered.IsZero() && !e.over && !b.moving && !b.unsure {
					if scan[id] != e {
						sample = nil
					}
					a.observeWeightLocked(b, sample, t.Sub(b.sampled))
				}
			}
			b.usage, b.sampled, b.layer, b.full, b.noCache = u, t, b.layer || u.LayerFull, b.full || u.Full, b.noCache || u.CacheFull
			b.MemUsedMB, b.DiskUsedMB = u.MemMB, u.DiskMB
		}
		if b != nil {
			a.adjustWeightLocked(b, now, weightsOff)
		}
		a.mu.Unlock()
		if u.CPUSeconds == 0 && !a.RT.Alive(id) {
			a.closeSoon(id, "lost", "the container stopped by itself")
		}
	}
	// Apply the switch before spreading. A box may be chosen for a
	// move every heartbeat, and cannot change weight while it moves.
	a.mu.Lock()
	a.spreadLocked(now)
	a.mu.Unlock()
	a.minute()
	a.kept.sweep(now)
}

// Shutdown stops everything; used when the agent is told to exit.
func (a *Agent) Shutdown(reason string) {
	a.mu.Lock()
	a.ending = reason
	for _, b := range a.boxes {
		a.dropAllLocked(b, "lost", reason) // they can look for another server at once
	}
	a.mu.Unlock()
	a.putAllAway()
	a.mu.Lock()
	a.saveLocked()
	var ids []string
	for id := range a.boxes {
		ids = append(ids, id)
	}
	a.mu.Unlock()
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Go(func() { a.Close(id, "lost", reason) })
	}
	wg.Wait()
	a.book.flush(true)
}

func (a *Agent) SetDrain(on bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.persist.Drain, a.persist.OnlyFor = on, ""
	if a.saveLocked() == nil {
		a.keptForNobody()
	}
}

func (a *Agent) Unwait(req string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.leaveLocked(req, api.LeftWithdrawn)
	a.dispatchLocked()
}

func (a *Agent) ReportClient(m api.Machine) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.Now()
	_, known := a.persist.Macs[m.Name]
	if !known && len(a.persist.Macs) >= maxMacs {
		return
	}
	m.LastSeenMS = now.UnixMilli()
	a.persist.Macs[m.Name] = m
	a.rec.report(m.Name, m.LastSeenMS, m.CPUUsed)
	if !known || now.Sub(a.saved) >= saveEvery || now.Before(a.saved) {
		a.saveLocked()
		a.saved = now
	}
}

const (
	maxMacs  = 100
	macQuiet = 90 * time.Second // they report every 30
)

// ForgetMac takes a machine off the list that only starts tasks.
func (a *Agent) ForgetMac(name string) *api.Fail {
	a.mu.Lock()
	defer a.mu.Unlock()
	m, ok := a.persist.Macs[name]
	if !ok {
		return api.Failf("not-found", "%s does not know %s", a.Cfg.Name, name)
	}
	if a.Now().Sub(time.UnixMilli(m.LastSeenMS)) < macQuiet {
		return api.Failf("busy", "%s reported a moment ago and would be back at once: end berth and Berth.app there first", name)
	}
	delete(a.persist.Macs, name)
	a.saveLocked()
	return nil
}

func (a *Agent) Status() api.ServerStatus {
	devices := a.checkDevices()
	m := a.Host.Stats()
	guest := a.Cfg.Class == "guest"
	var left, floor int
	var held map[string]int
	left, floor = a.Host.Memory()
	if guest {
		held = a.RT.Weigh()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.Now()
	cores, _ := a.coresLeftLocked(now)
	budget, files, disk := a.spaceLocked()
	mem := budget.free()
	c := a.Cfg
	m.MemoryStep = a.steps.level()
	m.Name, m.Kind, m.Class, m.State, m.AgentVersion = c.Name, "server", c.Class, "online", api.Version
	if a.strain != "" {
		m.State, m.Error, m.ErrorCode = "pressured", a.strain, "busy"
	}
	if a.persist.Drain {
		m.State = "draining"
	} else if m.State == "online" && a.unproven() {
		m.State, m.Error = "draining", "it has not passed its self-test yet"
	}
	if devices != nil {
		m.State, m.Error, m.ErrorCode = "pressured", devices.Error(), "busy"
	}
	m.LastSeenMS = now.UnixMilli()
	m.CPUsTasks = coreList(a.cores)
	m.CPULimit, m.CPUReserved = c.CPU, a.busyLocked(cores)
	m.MemLimitMB, m.MemReserved = c.MemMB, min(c.MemMB, c.MemMB-mem)
	if budget.enabled {
		full := budget.limit - budget.ordinary
		mem = min(mem, max(full, budget.headroom()))
		files = min(files, max(0, full, budget.headroom()/4))
	}
	mem = max(0, a.really(mem, left, floor))
	m.DiskLimitGB, m.DiskReserved = c.TaskDiskGB(), c.TaskDiskGB()-disk
	m.Free, m.OnlyFor = &api.Free{}, a.onlyForLocked()
	takes := devices == nil && (m.State == "online" || m.OnlyFor != nil && a.strain == "" && !a.unproven())
	if takes && !a.steps.Stop.Active {
		unpromised, _ := a.unpromisedCoresLocked(now)
		*m.Free = api.Free{DiskFirst: a.steps.Disk.Active, CPU: max(0, unpromised), MemMB: mem, FilesMB: files, DiskGB: disk}
		if !guest {
			m.Free.LateCPU, m.Free.LateMemMB, _ = a.extraLocked(now, false)
		}
		if guest {
			m.Free.MemMB = max(0, min(mem, a.unpromisedLocked(left, held)-floor))
		}
	}
	pool := m.DiskStoreGB // all that is in the pool, as the host sees it
	for _, b := range a.boxes {
		m.DiskTasksGB += b.usage.LayerMB
	}
	m.DiskTasksGB = min(m.DiskTasksGB>>10, pool)
	m.DiskStoreGB = pool - m.DiskTasksGB
	s := api.ServerStatus{Swapped: a.swapped, Machine: m, Boxes: []api.Box{}, Queue: []api.Waiter{}, History: []api.Done{}, Clients: []api.Machine{}, Features: slices.Concat(a.features(), a.canTrees(), a.filesFirst())}
	for _, b := range a.boxes {
		if !b.isStopped() { // its cores may have another task already
			c := b.Box
			m, f := b.bookedMB()
			c.MemBookedMB = b.chargeMB(budget.enabled, m, f)
			if b.Keep && b.State == "idle" && len(b.queue) == 0 {
				c.IdleMS = cmp.Or(b.idleAt, b.readyAt).UnixMilli()
			}
			s.Boxes = append(s.Boxes, c)
		}
	}
	sort.Slice(s.Boxes, func(i, j int) bool { return s.Boxes[i].CreatedMS < s.Boxes[j].CreatedMS })
	a.silentLocked(now)
	if takes {
		m.Free.KeptFor = a.barsLocked(now).id // m.Free is also in s
	}
	for _, w := range a.waiters {
		s.Queue = append(s.Queue, w.Waiter)
	}
	s.Queue = append(s.Queue, a.waitingLocked()...)
	sort.Slice(s.Queue, func(i, j int) bool { return s.Queue[i].SinceMS < s.Queue[j].SinceMS })
	for i := len(a.history) - 1; i >= 0; i-- {
		d := a.history[i]
		hideRecordFields(&d)
		s.History = append(s.History, d)
	}
	for _, m := range a.persist.Macs {
		s.Clients = append(s.Clients, m)
	}
	return s
}

// Log finds the log of an exec, or of the latest exec of a box, and the exec's id.
func (a *Agent) Log(id string, exact bool) (*execLog, string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if b := a.boxes[id]; b != nil && !exact {
		id = b.last
	}
	if r := a.kept.get(id); r != nil && a.logs[id] == nil {
		return r.log, id
	}
	return a.logs[id], id
}
