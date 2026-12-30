package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// The agent is replaced in place: it writes down what it knows only by heart and becomes the
// next version, in the same process. The commands of tasks are children of that process and
// notice nothing. Their output waits in the pipes, their clients connect again.
//
// What is written down goes through memory only: there may be keys in the environment of a
// command. Whatever is not in here the next agent finds on the disk or measures anew.

// handoverFormat changes when an agent could misread what another has written down, and also
// when the helper in the boxes is called in another way: boxes that are there get the new one.
const handoverFormat = 1

type handover struct {
	Steps   memorySteps `json:"memory_steps,omitzero"`
	Format  int         `json:"format"`
	Version string      `json:"version"`
	At      time.Time   `json:"at"`
	Swapped int         `json:"swapped"`

	Boxes   []heldBox           `json:"boxes"`
	Waiters []heldWaiter        `json:"waiters"`
	Logs    []heldLog           `json:"logs"`
	Killed  map[string]heldKill `json:"killed"`
	AllAt   time.Time           `json:"all_at"`
	Strain  string              `json:"strain"`
	Calm    time.Time           `json:"calm"`
	Evicted time.Time           `json:"evicted"`
	Runtime json.RawMessage     `json:"runtime"`

	// Descriptors of what listens, 0 for none.
	Socket  int    `json:"socket"`
	Tailnet int    `json:"tailnet"`
	Address string `json:"address"` // what Tailnet is bound to
}

type heldBox struct {
	Weight   int               `json:"weight,omitempty"`
	Box      api.Box           `json:"box"`
	Spec     BoxSpec           `json:"spec"`
	Peer     string            `json:"peer"`
	Hold     time.Duration     `json:"hold"`
	Expires  time.Time         `json:"expires"`
	HardStop time.Time         `json:"hard_stop"`
	Created  time.Time         `json:"created"`
	Fail     *api.Fail         `json:"fail"`
	Execs    int               `json:"execs"`
	Choice   *api.Choice       `json:"choice"`
	Last     string            `json:"last"`
	Closing  bool              `json:"closing"`
	Stopped  bool              `json:"stopped"`
	Result   string            `json:"result"`
	Reason   string            `json:"reason"`
	ExecReq  map[string]string `json:"exec_req"`
	Usage    Usage             `json:"usage"`
	Layer    bool              `json:"layer"`
	Full     bool              `json:"full"`
	NoCache  bool              `json:"no_cache"`
	Sampled  time.Time         `json:"sampled"`
	ReqID    string            `json:"req_id"`

	// Always present on primary servers: an older agent must decline a live box rather than
	// leave its memory.high armed without a watcher.
	MemoryLow *time.Time     `json:"memory_low,omitempty"`
	Pressure  memoryPressure `json:"pressure,omitzero"`

	Tally struct {
		All   api.Waited `json:"all"`
		Next  api.Waited `json:"next"`
		CPU   float64    `json:"cpu"`
		Freed time.Time  `json:"freed"`
	} `json:"tally"`

	Whole    bool          `json:"whole,omitempty"`
	Siblings []int         `json:"siblings,omitempty"`
	Late     bool          `json:"late"`
	Keeps    bool          `json:"keeps"`
	Own      bool          `json:"own"`
	Urgent   bool          `json:"urgent"`
	Front    bool          `json:"front"`
	Cores    []int         `json:"cores"`
	Leaves   []int         `json:"leaves"`
	Aims     []int         `json:"aims"`
	Unsure   bool          `json:"unsure"`
	Fails    int           `json:"fails"`
	Again    time.Time     `json:"again"`
	Asked    time.Time     `json:"asked"`
	RoomWait time.Duration `json:"room_wait"`
	ReadyAt  time.Time     `json:"ready_at"`
	IdleAt   time.Time     `json:"idle_at"`
	Left     int           `json:"left"`

	Swept   string            `json:"swept"`
	Saved   bool              `json:"saved"`
	Tries   int               `json:"tries"`
	Why     string            `json:"why"`
	Holders map[string]string `json:"holders"`
	Named   bool              `json:"named"`
	Acked   bool              `json:"acked"`

	// The others are places in Commands, from 1 on.
	Commands []heldExec `json:"commands"`
	Cur      int        `json:"cur"`
	Prep     int        `json:"prep"`
	Mine     int        `json:"mine"`
	Queue    []int      `json:"queue"`
}

type heldExec struct {
	Short   bool            `json:"short,omitempty"`
	ID      string          `json:"id"`
	Req     api.ExecRequest `json:"req"`
	Holder  string          `json:"holder"` // these two are left out of Req on their way
	Wanted  bool            `json:"wanted"`
	Same    string          `json:"same"`
	Pattern string          `json:"pattern"`
	Advice  *api.Advice     `json:"advice"`
	Started time.Time       `json:"started"`
	Base    Usage           `json:"base"`
	Stop    string          `json:"stop"`
	Reason  string          `json:"reason"`
	Begun   bool            `json:"begun"`
	Over    bool            `json:"over"`
	Waited  api.Waited      `json:"waited"`
	Queued  time.Time       `json:"queued"`
	Until   time.Time       `json:"until"`
	Front   bool            `json:"front"`
	Own     bool            `json:"own"`
	Expires time.Time       `json:"expires"`
	Entered time.Time       `json:"entered"`
	Given   bool            `json:"given"`
	Alone   time.Time       `json:"alone"`
	Ran     bool            `json:"ran"`
	Done    *api.Done       `json:"done"`
	Crash   string          `json:"crash"`
	PID     int             `json:"pid"` // of the podman that runs it, 0 for none
	Out     int             `json:"out"`
	Err     int             `json:"err"`
}

type heldWaiter struct {
	Waiter api.Waiter               `json:"waiter"`
	DiskGB int                      `json:"disk_gb"`
	Front  bool                     `json:"front"`
	First  time.Time                `json:"first"`
	Last   time.Time                `json:"last"`
	Ask    *api.BoxRequest          `json:"ask"`
	Lacks  []string                 `json:"lacks"`
	Lacked map[string]time.Duration `json:"lacked"`
}

type heldLog struct {
	ID    string `json:"id"`
	Size  int64  `json:"size"`
	Limit int64  `json:"limit"`
	Full  bool   `json:"full"`
	Done  bool   `json:"done"`
	Exit  []byte `json:"exit"`
	File  int    `json:"file"` // of a command that goes on: its name may be gone
}

type heldKill struct {
	At  time.Time `json:"at"`
	Why string    `json:"why"`
}

// passOn is how a file gets to the next program: its number there, which is the one it has.
type passOn func(*os.File) (int, error)

// stateLocked writes everything down. Nothing may be under way, see gate.
func (a *Agent) stateLocked(pass passOn) (*handover, error) {
	h := &handover{Steps: a.steps, Format: handoverFormat, Version: api.Version, At: a.Now(), Swapped: a.swapped, Strain: a.strain, Calm: a.calm, Evicted: a.evicted, Killed: map[string]heldKill{}}
	if c, ok := a.RT.(carrier); ok {
		var err error
		if h.Runtime, err = c.Carry(); err != nil {
			return nil, err
		}
	}
	a.guard.Lock()
	h.AllAt = a.allAt
	for id, k := range a.killed {
		h.Killed[id] = heldKill{k.at, k.why}
	}
	a.guard.Unlock()
	for _, w := range a.waiters {
		// Older readers reject these fields. That its files are on their way is told by what it
		// lacks, see adopt, and the next poll restores the rest. What had come before there was a
		// box is lost to berth record.
		x, ask, lacks := w.Waiter, w.ask, w.lacks
		if x.Coming {
			x.Coming, lacks = false, []string{api.WaitFiles}
		}
		if ask != nil && (ask.Prefer || ask.Coming) {
			plain := *ask
			plain.Prefer, plain.Coming = false, false
			ask = &plain
		}
		h.Waiters = append(h.Waiters, heldWaiter{x, w.diskGB, w.front, w.first, w.last, ask, lacks, w.lacked})
	}
	for id, l := range a.logs {
		l.mu.Lock()
		x := heldLog{ID: id, Size: l.size, Limit: l.limit, Full: l.full, Done: l.done, Exit: l.exit}
		fi, err := l.f.Stat()
		if err == nil && !l.done && fi.Size() < l.size {
			err = fmt.Errorf("%d of %d bytes are there", fi.Size(), l.size)
		}
		if err == nil {
			x.File, err = pass(l.f)
		}
		l.mu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("the output of %s: %w", id, err)
		}
		h.Logs = append(h.Logs, x)
	}
	for _, id := range slices.Sorted(maps.Keys(a.boxes)) {
		b, err := a.held(a.boxes[id], pass)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", id, err)
		}
		h.Boxes = append(h.Boxes, *b)
	}
	return h, nil
}

// older leaves out what an agent from before does not know and would not take over with. A
// sending that goes on is counted anew from when its box was ready; of one that has ended the
// record does not say then what it held.
func older(w api.Waited) api.Waited {
	w.SendCoreS, w.SendMemGBS = nil, nil
	return w
}

func olderDone(d *api.Done) *api.Done {
	if d == nil {
		return nil
	}
	c := *d
	c.Waited, c.CoreRule, c.TimeoutS = older(c.Waited), "", 0
	return &c
}

func (a *Agent) held(b *boxState, pass passOn) (*heldBox, error) {
	if b.State == "creating" && !b.closing || b.moving {
		return nil, errors.New("it is just being changed")
	}
	h := &heldBox{Box: b.Box, Spec: b.spec, Pressure: b.pressure, Peer: b.peer, Hold: b.hold, Expires: b.expires, HardStop: b.hardStop, Created: b.created, Fail: b.fail, Execs: b.execs,
		Choice: b.choice, Last: b.last, Closing: b.closing, Stopped: b.isStopped(), Result: b.result, Reason: b.reason, ExecReq: b.execReq, Usage: b.usage, Layer: b.layer,
		Full: b.full, NoCache: b.noCache, Sampled: b.sampled, ReqID: b.reqID,
		Weight: b.weight, Late: b.late, Keeps: b.keeps, Own: b.own, Urgent: b.urgent, Front: b.front, Cores: b.cores, Leaves: b.leaves, Aims: b.aims, Unsure: b.unsure, Fails: b.fails,
		Again: b.again, Asked: b.asked, RoomWait: b.roomWait, ReadyAt: b.readyAt, IdleAt: b.idleAt, Left: b.left,
		Swept: b.swept, Saved: b.saved, Tries: b.tries, Why: b.why, Holders: b.holders, Named: b.named, Acked: b.acked}
	// Client notices and status fields would prevent an older agent from taking over.
	h.Box.CacheNote, h.Box.MemoryStep, h.Box.MemBookedMB = "", 0, 0
	h.Whole, h.Siblings = b.whole, b.siblings
	if a.Cfg.Class != "guest" {
		low := b.memoryLow
		h.MemoryLow = &low
	}
	h.Tally.All, h.Tally.Next, h.Tally.CPU, h.Tally.Freed = older(b.tally.all), older(b.tally.next), b.tally.cpu, b.tally.freed
	if b.saving != nil {
		h.Tries-- // the next one packs the result once more
	}
	known := map[*execState]int{}
	put := func(e *execState) (int, error) {
		if e == nil || known[e] != 0 {
			return known[e], nil
		}
		x := heldExec{ID: e.id, Req: e.req, Holder: e.req.Holder, Wanted: e.req.Wanted, Same: e.same, Pattern: e.pattern, Advice: e.advice, Started: e.started, Base: e.base, Stop: e.stop, Reason: e.reason, Begun: e.begun, Over: e.over,
			Waited: older(e.waited), Queued: e.queued, Until: e.until, Front: e.front, Own: e.own, Expires: e.expires, Entered: e.entered, Given: e.given, Short: e.short, Alone: e.alone, Ran: e.ran, Done: olderDone(e.done), Crash: a.crashes.seen(e.crash)}
		if c := e.child; c != nil {
			var err1, err2 error
			x.PID = c.PID
			x.Out, err1 = pass(c.Out)
			x.Err, err2 = pass(c.Err)
			if err := errors.Join(err1, err2); err != nil {
				return 0, err
			}
		} else if e == b.cur || e == b.prep {
			return 0, fmt.Errorf("%s is just beginning or ending", e.id)
		}
		h.Commands = append(h.Commands, x)
		known[e] = len(h.Commands)
		return known[e], nil
	}
	var errs [3]error
	h.Cur, errs[0] = put(b.cur)
	h.Prep, errs[1] = put(b.prep)
	h.Mine, errs[2] = put(b.mine)
	for _, e := range b.queue {
		i, err := put(e)
		if err != nil {
			return nil, err
		}
		h.Queue = append(h.Queue, i)
	}
	return h, errors.Join(errs[:]...)
}

// readHandover is strict: what this version does not know it could only lose.
func readHandover(b []byte) (*handover, error) {
	var f struct {
		Format int `json:"format"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	if f.Format != handoverFormat {
		return nil, fmt.Errorf("it is written in format %d, this version reads %d", f.Format, handoverFormat)
	}
	h := &handover{}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(h); err != nil {
		return nil, err
	}
	return h, h.check()
}

// check looks for what adopt would stumble over.
func (h *handover) check() error {
	for _, l := range h.Logs {
		if l.File <= 0 {
			return fmt.Errorf("the output of %s did not come along", l.ID)
		}
	}
	for i := range h.Boxes {
		b := &h.Boxes[i]
		for _, n := range append(slices.Clone(b.Queue), b.Cur, b.Prep, b.Mine) {
			if n < 0 || n > len(b.Commands) {
				return fmt.Errorf("%s: no command %d", b.Box.ID, n)
			}
		}
		if !api.IDRe.MatchString(b.Box.ID) || b.Box.ID != b.Spec.ID {
			return fmt.Errorf("bad task id %q", b.Box.ID)
		}
	}
	return nil
}

// files are the descriptors that came along.
func (h *handover) files() (l []int) {
	add := func(n int) {
		if n > 0 {
			l = append(l, n)
		}
	}
	add(h.Socket)
	add(h.Tailnet)
	for _, l := range h.Logs {
		add(l.File)
	}
	for _, b := range h.Boxes {
		for _, x := range b.Commands {
			add(x.Out)
			add(x.Err)
		}
	}
	return
}

// has says whether a box, or the box of a command, goes on.
func (h *handover) has(id string) bool {
	if h == nil {
		return false
	}
	box, _, _ := strings.Cut(id, ".")
	return slices.ContainsFunc(h.Boxes, func(b heldBox) bool { return b.Box.ID == box })
}

// adopt takes up what the agent before has written down. Commands go on only with resume.
func (a *Agent) adopt(h *handover) error {
	if h.Runtime != nil {
		c, ok := a.RT.(carrier)
		if !ok {
			return errors.New("nothing can go on here")
		}
		if err := c.Adopt(h.Runtime); err != nil {
			return err
		}
	}
	a.swapped = h.Swapped + 1
	a.steps = h.Steps
	a.strain, a.calm, a.evicted, a.allAt = h.Strain, h.Calm, h.Evicted, h.AllAt
	for id, k := range h.Killed {
		a.killed[id] = guardKill{k.At, k.Why}
	}
	for _, w := range h.Waiters {
		w.Waiter.Coming = slices.Contains(w.Lacks, api.WaitFiles) // only one whose files travel lacks them
		a.waiters[w.Waiter.RequestID] = &waiter{w.Waiter, w.DiskGB, w.Front, w.First, w.Last, w.Ask, w.Lacks, w.Lacked, api.Waited{}, 0, nil}
	}
	for _, l := range h.Logs {
		n, err := oldExecLog(filepath.Join(a.LogDir, l.ID+".log"), &l)
		if err != nil {
			log.Printf("%s: its output is lost: %v", l.ID, err)
			continue
		}
		a.logs[l.ID] = n
	}
	for i := range h.Boxes {
		b, err := a.box(&h.Boxes[i])
		if err != nil {
			return fmt.Errorf("%s: %w", h.Boxes[i].Box.ID, err)
		}
		// Old snapshots do not distinguish auto tmpfs from forced memory.
		// Keep all inherited tmpfs bookings fixed until the box goes.
		if !b.spec.InMemory && !b.own && !b.keeps && a.Cfg.Class != "guest" {
			past := a.pastRunsOf(b.peer)
			b.pastMB = reserveHistory(past, b.Project, b.Command, b.spec.MemMB)
			for _, e := range append(slices.Clone(b.queue), b.cur) {
				if e != nil {
					e.pastMB = reserveHistory(past, b.Project, cut(api.ShownCommand(e.req.Command), 2000), b.spec.MemMB)
				}
			}
		}
		a.boxes[b.ID] = b
	}
	return nil
}

// oldExecLog opens an output that another agent has begun.
func oldExecLog(path string, l *heldLog) (*execLog, error) {
	if l.File <= 0 {
		return nil, errors.New("its file did not come along")
	}
	f := os.NewFile(uintptr(l.File), path)
	fi, err := f.Stat()
	if err == nil && fi.Size() < l.Size {
		err = fmt.Errorf("%d of %d bytes are there", fi.Size(), l.Size)
	}
	if err == nil && !l.Done {
		err = f.Truncate(l.Size)
	}
	if err == nil {
		_, err = f.Seek(l.Size, 0)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return &execLog{path: path, f: f, size: l.Size, limit: l.Limit, full: l.Full, done: l.Done, exit: l.Exit, change: make(chan struct{})}, nil
}

func (a *Agent) box(h *heldBox) (*boxState, error) {
	b := &boxState{Box: h.Box, spec: h.Spec, pressure: h.Pressure, peer: h.Peer, hold: h.Hold, expires: h.Expires, hardStop: h.HardStop, created: h.Created, fail: h.Fail, execs: h.Execs,
		choice: h.Choice, last: h.Last, closing: h.Closing, result: h.Result, reason: h.Reason, execReq: h.ExecReq, usage: h.Usage, layer: h.Layer, full: h.Full, noCache: h.NoCache,
		sampled: h.Sampled, reqID: h.ReqID, procs: newProcWatch(),
		tally: tally{all: h.Tally.All, next: h.Tally.Next, cpu: h.Tally.CPU, freed: h.Tally.Freed},
		hands: hands{weight: h.Weight, late: h.Late, keeps: h.Keeps, own: h.Own, urgent: h.Urgent, front: h.Front, cores: h.Cores, leaves: h.Leaves, aims: h.Aims, unsure: h.Unsure, fails: h.Fails,
			again: h.Again, asked: h.Asked, roomWait: h.RoomWait, readyAt: h.ReadyAt, idleAt: h.IdleAt, left: h.Left},
		ready: make(chan struct{}), filling: make(chan struct{}, 1), cancel: make(chan struct{}), stopped: make(chan struct{}), gone: make(chan struct{})}
	if b.late && len(b.cores) > 0 && b.weight == 0 { // before weights were recorded
		b.weight = normalWeight
	}
	if h.MemoryLow != nil {
		b.memoryLow = *h.MemoryLow
	}
	b.swept, b.saved, b.tries, b.why, b.holders, b.named, b.acked = h.Swept, h.Saved, h.Tries, h.Why, h.Holders, h.Named, h.Acked
	b.whole, b.siblings = h.Whole, h.Siblings
	if b.execReq == nil {
		b.execReq = map[string]string{}
	}
	if b.Keep && b.holders == nil {
		b.holders = map[string]string{}
	}
	close(b.ready)
	if b.closing {
		close(b.cancel)
	}
	if h.Stopped {
		close(b.stopped)
	}
	l := make([]*execState, len(h.Commands)+1)
	for i := range h.Commands {
		x := &h.Commands[i]
		ctx, cancel := context.WithCancel(context.Background())
		e := &execState{id: x.ID, box: b, req: x.Req, same: x.Same, pattern: x.Pattern, advice: x.Advice, started: x.Started, base: x.Base, stop: x.Stop, reason: x.Reason, begun: x.Begun, over: x.Over, cancel: cancel,
			log: a.logs[x.ID], finished: make(chan struct{}), waited: x.Waited, alone: x.Alone, ran: x.Ran, done: x.Done, crash: &crashRun{what: x.Crash},
			inLine: inLine{ctx: ctx, queued: x.Queued, until: x.Until, front: x.Front, own: x.Own, expires: x.Expires, entered: x.Entered, given: x.Given, short: x.Short}}
		e.req.Holder, e.req.Wanted = x.Holder, x.Wanted
		if e.log == nil {
			if e.done == nil {
				return nil, fmt.Errorf("%s has no output", e.id)
			}
			e.log = &execLog{path: filepath.Join(a.LogDir, e.id+".log"), done: true, change: make(chan struct{})}
		}
		if e.done != nil {
			close(e.finished)
		}
		if x.PID != 0 {
			e.child = &Child{PID: x.PID, Out: os.NewFile(uintptr(x.Out), e.id+" stdout"), Err: os.NewFile(uintptr(x.Err), e.id+" stderr")}
		}
		l[i+1] = e
	}
	b.cur, b.prep, b.mine = l[h.Cur], l[h.Prep], l[h.Mine]
	for _, i := range h.Queue {
		b.queue = append(b.queue, l[i])
	}
	return b, nil
}

// resume goes on with what the agent before had running. It is called once, when everything
// else is in place.
func (a *Agent) resume() {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	off := a.weightsOff()
	for _, b := range a.boxes {
		a.watchMemoryLocked(b)
	}
	for _, b := range a.boxes {
		if b.cur != nil && b.weight > urgentWeight {
			a.adjustWeightLocked(b, a.Now(), off)
		}
		execs := b.running()
		for _, e := range execs {
			n++
			a.resumeLocked(e)
		}
		if b.closing {
			go a.remove(b, execs)
		}
	}
	log.Printf("took the place of the agent before: %d tasks, %d commands go on", len(a.boxes), n)
}

func (a *Agent) resumeLocked(e *execState) {
	cg := a.RT.Cgroup(e.box.ID)
	if e.req.Prep {
		cg = ""
	}
	was := e.crash.what
	e.crash = a.crashes.begin(cg)
	a.crashes.saw(e.crash, was)
	e.pass = newPass(&a.gate)
	if e.stop != "" && !e.over && !e.box.closing {
		e.cancel() // the word may not have reached podman
	}
	child := e.child
	go func() {
		defer e.pass.over()
		a.watch(e.ctx, e, func(s ExecSpec) (int, error) { return a.RT.(carrier).Resume(e.ctx, child, s) })
	}()
}
