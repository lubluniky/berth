// Package api holds the types shared by the CLI and the server agent.
// The JSON of Snapshot is a contract with the desktop app: docs/status-json.md.
package api

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"regexp"
)

// Version is set by the build.
var Version = "dev"

const (
	Schema      = 1
	DefaultPort = 7733
	// Header is required on every request. Browsers cannot add it to a cross-site
	// request without a preflight, which the agent never answers.
	Header       = "Berth-Api"
	ClientHeader = "Berth-Client"
	// ExecHeader names the command whose output a log reply carries.
	ExecHeader = "Berth-Exec"
	// HolderHeader names who holds a command that may outlive its client. After somebody
	// else has taken it over, requests under the old name are refused with "taken".
	HolderHeader = "Berth-Holder"
	LeaseSeconds = 120
)

// MemoryStop starts the durable reason. Only the client knows whether it will retry.
const MemoryStop = "the server stopped this task for low memory, not a command error"

type Machine struct {
	MemoryStep   int     `json:"memory_step,omitempty"`
	Name         string  `json:"name"`
	Label        string  `json:"label,omitempty"` // what people see instead of Name; only in Snapshot
	Kind         string  `json:"kind"`
	Class        string  `json:"class"`
	State        string  `json:"state"`
	Error        string  `json:"error"`
	ErrorCode    string  `json:"error_code"` // connecting, unreachable, denied, busy, silent or empty
	Self         bool    `json:"self"`
	LastSeenMS   int64   `json:"last_seen_ms"`
	LatencyMS    int64   `json:"latency_ms"`
	AgentVersion string  `json:"agent_version"`
	CPUTotal     int     `json:"cpu_total"`
	CPULimit     int     `json:"cpu_limit"`
	CPUReserved  int     `json:"cpu_reserved"`
	CPUUsed      float64 `json:"cpu_used"`
	MemTotalMB   int     `json:"mem_total_mb"`
	MemLimitMB   int     `json:"mem_limit_mb"`
	MemReserved  int     `json:"mem_reserved_mb"`
	MemUsedMB    int     `json:"mem_used_mb"`
	DiskTotalGB  int     `json:"disk_total_gb"`
	DiskLimitGB  int     `json:"disk_limit_gb"`
	DiskReserved int     `json:"disk_reserved_gb"`
	DiskUsedGB   int     `json:"disk_used_gb"`
	DiskStoreGB  int     `json:"disk_store_gb"`     // of these: package caches, images and outputs
	DiskTasksGB  int     `json:"disk_tasks_gb"`     // and what tasks have there now
	BootMS       int64   `json:"boot_ms,omitempty"` // when it was started
	// CPUsTasks are the cores that tasks can get, as Linux lists them: "1-7,9".
	CPUsTasks string `json:"cpus_tasks,omitempty"`
	// Node is the Tailscale node ID of a launcher, so that another launcher can ask
	// its own tailscaled whether this one is reachable.
	Node string `json:"node,omitempty"`
	// Free is what a new task can really get at this moment. Older agents do not say.
	Free *Free `json:"free,omitempty"`
	// OnlyFor is set on a server that is out of work for everybody but one: a measurement.
	OnlyFor *OnlyFor `json:"only_for,omitempty"`
}

// OnlyFor names who still gets a server that is drained. Agent stands for itself and for
// everything that starts with it and a dash.
type OnlyFor struct {
	Agent  string `json:"agent"`
	Others int    `json:"others"` // boxes of somebody else that are still there
}

// Free counts cores that no task holds or was promised, and on a guest only the memory that
// its services leave. It is all zero while the server takes no tasks.
type Free struct {
	DiskFirst bool `json:"disk_first,omitempty"`
	CPU       int  `json:"cpu"`
	MemMB     int  `json:"mem_mb"`
	FilesMB   int  `json:"files_mb"` // how much of the memory files may take
	DiskGB    int  `json:"disk_gb"`
	// KeptFor is the request that has waited so long that the room is kept for it.
	KeptFor string `json:"kept_for,omitempty"`
	// LateCPU and LateMemMB are for a task that can wait for its cores and wants more than CPU.
	LateCPU   int `json:"late_cpu,omitempty"`
	LateMemMB int `json:"late_mem_mb,omitempty"`
}

// MemoryGrowth counts grants over the whole life of a box. Max and Largest
// include the unchanged allowance for files in memory.
type MemoryGrowth struct {
	MemGrows     int `json:"mem_grows,omitempty"`
	MemFilesMB   int `json:"mem_files_mb,omitempty"`
	MemMaxMB     int `json:"mem_max_mb,omitempty"`
	MemLargestMB int `json:"mem_largest_mb,omitempty"`
}

type Box struct {
	MemoryStep int `json:"memory_step,omitempty"` // at admission
	MemoryGrowth
	ID      string `json:"id"`
	Machine string `json:"machine"`
	State   string `json:"state"`
	Error   string `json:"error,omitempty"`
	Agent   string `json:"agent"`
	Client  string `json:"client"`
	Project string `json:"project"`
	Command string `json:"command"`
	Image   string `json:"image"`
	Keep    bool   `json:"keep"`
	CPU     int    `json:"cpu"`
	CPUs    string `json:"cpus"`
	MemMB   int    `json:"mem_mb"`
	DiskGB  int    `json:"disk_gb"`
	// Files says where /work, the home directory and /tmp are: memory or disk. In memory
	// they have DiskGB of room there on top of MemMB, and MemUsedMB does not count them.
	Files      string  `json:"files"`
	CPUUsed    float64 `json:"cpu_used"`
	MemUsedMB  int     `json:"mem_used_mb"`
	DiskUsedMB int     `json:"disk_used_mb"`
	CreatedMS  int64   `json:"created_ms"`
	StartedMS  int64   `json:"started_ms"`
	ExpiresMS  int64   `json:"expires_ms"`
	// IdleMS is since when a kept box has had nothing to do.
	IdleMS int64 `json:"idle_ms,omitempty"`
	// CacheNote is shown once when the box is ready, before the tree is sent.
	CacheNote string `json:"cache_note,omitempty"`
	// MemBookedMB is set only on status copies. It includes the file booking.
	MemBookedMB int `json:"mem_booked_mb,omitempty"`
}

type Waiter struct {
	RequestID string   `json:"request_id"`
	Agent     string   `json:"agent"`
	Client    string   `json:"client"`
	Project   string   `json:"project"`
	Command   string   `json:"command"`
	CPU       int      `json:"cpu"`
	MemMB     int      `json:"mem_mb"`
	SinceMS   int64    `json:"since_ms"`
	Machines  []string `json:"machines"`
	// Coming says that its files are on their way to this server. Until they are there it takes
	// no room and holds none back from others, but its place in the queue stays.
	Coming bool `json:"coming,omitempty"`
	// Box is set for a command that waits for cores: its files are there already. RequestID
	// is then the id of the command.
	Box string `json:"box,omitempty"`
}

// NeverStarted says that the command waited for its cores for as long as it could.
func (d *Done) NeverStarted() bool { return d.Result == "stopped" && d.ExitCode == ExitNoRoom }

// Began says whether the command ran at all before it ended.
func (d *Done) Began() bool { return d.CPUs != "" || d.DurationMS > 0 }

// ExitNoRoom is the exit code of a command that found no room in time.
const ExitNoRoom = 75

// Advice is what the agent would have booked from past runs at command arrival.
// A matching command may use the CPU estimate for shared-core admission.
type Advice struct {
	CPU   int    `json:"cpu"`
	MemMB int    `json:"mem_mb"` // includes files in memory, like Done.MemPeakMB
	How   string `json:"how"`    // same, pattern, agent or project
	Runs  int    `json:"runs"`   // successful runs used, from 3 to 20
}

type Done struct {
	MemoryGrowth
	ID         string  `json:"id"`
	Machine    string  `json:"machine"`
	Agent      string  `json:"agent"`
	Client     string  `json:"client"`
	Project    string  `json:"project"`
	Command    string  `json:"command"`
	Result     string  `json:"result"`
	Reason     string  `json:"reason,omitempty"`
	ExitCode   int     `json:"exit_code"`
	Crash      string  `json:"crash,omitempty"` // of a failed one: what crashed inside, "node: SIGTRAP" or only the signal
	CPU        int     `json:"cpu"`
	CPUs       string  `json:"cpus,omitempty"` // missing in what older agents wrote down
	MemMB      int     `json:"mem_mb"`
	MemPeakMB  int     `json:"mem_peak_mb"`
	Files      string  `json:"files,omitempty"` // memory: then the two above include the files
	CPUSeconds float64 `json:"cpu_seconds"`
	StartedMS  int64   `json:"started_ms"`
	FinishedMS int64   `json:"finished_ms"`
	DurationMS int64   `json:"duration_ms"`
	Waited
	Way
	// PatienceS is how long it would have waited for cores, in seconds.
	PatienceS int64 `json:"patience_s,omitempty"`
	// Same is equal for runs of the same command in the same place: a hash of the project, the
	// image, the directory, the variables and the command without commit hashes.
	Same string `json:"same,omitempty"`
	// Only in the record. Pattern hashes the full command without numbers and commit IDs
	// together with the project, even when Command itself had to be shortened.
	Pattern string  `json:"pattern,omitempty"`
	Advice  *Advice `json:"advice,omitempty"`
	// CoreRule records shared grants: full request, use, short backfill, or switch off.
	CoreRule string `json:"core_rule,omitempty"`
	// The effective command timeout, so replay can detect newly missed deadlines.
	TimeoutS int `json:"timeout_s,omitempty"`
	// Hint says what earlier runs of the same needed, when this one asked for much more. It
	// comes with the end of a command and is not kept.
	Hint string `json:"hint,omitempty"`
	// Wanted says that its client asked for files with --collect.
	Wanted bool `json:"wanted,omitempty"`
}

// GPUWarning is one line for the owner. Code is day, balance, balance_old, watch, trouble,
// silent, old, low_util, stray or book.
type GPUWarning struct {
	Code string `json:"code"`
	GPU  string `json:"gpu,omitempty"` // when it is about one machine
	Text string `json:"text"`
}

// Snapshot is what `berth status --json` prints.
type Snapshot struct {
	Schema     int       `json:"schema"`
	TimeMS     int64     `json:"time_ms"`
	IntervalMS int64     `json:"interval_ms"`
	Machines   []Machine `json:"machines"`
	Boxes      []Box     `json:"boxes"`
	Queue      []Waiter  `json:"queue"`
	History    []Done    `json:"history"`
	GPUs       []GPU     `json:"gpus"`
	// What somebody should know about the money and the watch over the machines above.
	GPUWarnings []GPUWarning `json:"gpu_warnings"`
	Tracks      []Track      `json:"tracks,omitempty"` // only with --watch
}

// Track is a piece of the load record of one machine. Sample i is about the StepMS that
// ended at FromMS + i*StepMS.
type Track struct {
	Machine string `json:"machine"`
	FromMS  int64  `json:"from_ms"` // a multiple of StepMS
	StepMS  int64  `json:"step_ms"`
	// Cores has a string for each core with one character for each sample: a is 0 %,
	// b 10 %, k 100 %, and a dot means that nobody measured.
	Cores []string `json:"cores,omitempty"`
	Total []int16  `json:"total"` // tenths of a core; -1: nobody measured
}

const (
	TrackStepMS = 2000
	TrackSlots  = 1800 // an hour
	NoLoad      = -1
	NoLevel     = '.'
)

// Proc is one process of a task.
type Proc struct {
	PID     int    `json:"pid"`
	PPID    int    `json:"ppid"` // 0: the parent is not in this list
	Core    int    `json:"core"` // where it ran last
	CPUPct  int    `json:"cpu_pct"`
	RSSMB   int    `json:"rss_mb"`
	Seconds int64  `json:"seconds"` // since it was started
	Command string `json:"command"`
}

// Procs is what berth ps prints: parents before their children.
type Procs struct {
	ID     string `json:"id"`
	TimeMS int64  `json:"time_ms"`
	More   int    `json:"more"` // processes left out
	Procs  []Proc `json:"procs"`
}

const (
	MaxProcs   = 200
	MaxCommand = 300 // characters
)

// ServerStatus is one agent's own view.
type ServerStatus struct {
	Machine Machine   `json:"machine"`
	Boxes   []Box     `json:"boxes"`
	Queue   []Waiter  `json:"queue"`
	History []Done    `json:"history"`
	Clients []Machine `json:"clients"`
	// Features names what this agent can do beyond older ones.
	Features []string `json:"features,omitempty"`
	// Swapped counts how often the agent was replaced without an end to any task.
	Swapped int `json:"swapped,omitempty"`
	// Cached is true when the agent holds a package cache for the asked key.
	Cached bool `json:"cached"`
	// Tracks is what was recorded since the asked moment, TracksNext the moment to ask for
	// next time. Only for those who ask.
	Tracks     []Track `json:"tracks,omitempty"`
	TracksNext string  `json:"tracks_next,omitempty"`
}

// Values of ServerStatus.Features.
const (
	LateCores = "late-cores" // cores for each command instead of for the life of a box
	OneAgent  = "drain-except"
	ExecQueue = "exec-queue" // commands may be sent to a box that runs one
	Front     = "front"      // one that waits can be put before all others
	Swap      = "swap"       // the agent can be replaced while tasks run
	Survive   = "survive"    // a command that has started outlives its client: berth fetch
	Trees     = "trees"      // one store for the pieces of all trees
	TreesWait = "trees-wait" // who asks can wait for pieces that somebody else is sending
	// FilesFirst: a request that waits for room can bring its files already, see BoxRequest.Coming.
	FilesFirst = "files-first"
)

// LongLived is the command of a box that is made without one (berth up).
const LongLived = "(long-lived box)"

// Where the files of a task go.
const (
	FilesAuto   = "auto" // memory while there is some, else disk
	FilesMemory = "memory"
	FilesDisk   = "disk"
)

type BoxRequest struct {
	RequestID string `json:"request_id"`
	Agent     string `json:"agent"`
	Project   string `json:"project"`
	Command   string `json:"command"`
	Image     string `json:"image"`
	CacheKey  string `json:"cache_key"` // empty: no shared cache
	CPU       int    `json:"cpu"`
	MemMB     int    `json:"mem_mb"`
	DiskGB    int    `json:"disk_gb"`
	// Files is FilesAuto (also when empty), FilesMemory or FilesDisk.
	Files string `json:"files"`
	Keep  bool   `json:"keep"`
	HoldS int    `json:"hold_s"` // idle time a kept box survives
	// Foreign code never runs beside the live services of a guest server. Clients that do
	// not say what theirs is are from before this field: a guest takes nothing from them.
	Foreign *bool `json:"foreign,omitempty"`
	// FreshCache throws the project's shared cache away first.
	FreshCache bool `json:"fresh_cache"`
	// WaitedMS is how long the client has waited so far, here or elsewhere. An agent that
	// has forgotten its queue in a restart puts it back in its place.
	WaitedMS int64 `json:"waited_ms,omitempty"`
	// Coming asks for a place in the queue and for no box yet: the client brings the files first,
	// under the RequestID. Where there would be room the answer is "files" instead of "full".
	Coming bool `json:"coming,omitempty"`
	// Choice is remembered with a kept box, for berth push from any Mac.
	Choice *Choice `json:"choice,omitempty"`

	// LateCores says that the client can wait for cores after its files are there. Without
	// it, and on a guest, a box gets all its cores at once and keeps them.
	LateCores bool `json:"late_cores,omitempty"`
	// Prefer keeps a place to queue for cores while the client can still move.
	Prefer    bool `json:"prefer,omitempty"`
	CoresNow  bool `json:"cores_now,omitempty"`  // refuse rather than let the command wait for cores
	HoldCores bool `json:"hold_cores,omitempty"` // from the first command on they stay with the box
	OwnCores  bool `json:"own_cores,omitempty"`  // nobody else runs on them meanwhile
	Urgent    bool `json:"urgent,omitempty"`     // as if it had come five minutes earlier

	// Named says that the client removes the box in its own name, see HolderHeader, so that
	// this can be refused once somebody else has a command there.
	Named bool `json:"named,omitempty"`
}

// Alone says whether nobody else may run on the cores of the box.
func (r *BoxRequest) Alone() bool { return r.OwnCores || r.HoldCores }

// Choice is what the owner of a tree decided about files that look like secrets.
type Choice struct {
	Exclude []string `json:"exclude,omitempty"`
	Allow   []string `json:"allow,omitempty"`
}

// BoxInfo is the answer to a question about one box. The names of files that somebody left
// out are for those who send the tree again, so Box, which everybody sees, has none.
type BoxInfo struct {
	Box
	Choice *Choice `json:"choice,omitempty"` // missing: the agent or the client that made the box is older
}

// Pieces has a 1 for each piece that was asked about and is on the server, and a 0 for each
// that is not.
type Pieces struct {
	Have string `json:"have"`
	// Room is how many bytes of the others the server can keep.
	Room int64 `json:"room,omitempty"`
	// Only for who said how long he waits: a 2 is a piece that the box By is sending, and Came
	// is how many bytes others have sent meanwhile.
	By   string `json:"by,omitempty"`
	Came int64  `json:"came,omitempty"`
	// Rest is why the server takes no new ones just now. Those it has are still of use.
	Rest string `json:"rest,omitempty"`
}

type ExecRequest struct {
	// RequestID makes a repeated request, sent because the reply was lost, harmless.
	RequestID string            `json:"request_id"`
	Command   string            `json:"command"`
	Cwd       string            `json:"cwd"` // relative to /work
	Env       map[string]string `json:"env"`
	TimeoutS  int               `json:"timeout_s"`
	Root      bool              `json:"root"`
	Prep      bool              `json:"prep"` // our own step before the command: kept out of the history

	// Queue says that the client can wait, WaitS seconds at most, for cores and for the
	// command before this one, and that it renews this command by its id. Without it a
	// second command is refused.
	Queue bool `json:"queue,omitempty"`
	WaitS int  `json:"wait_s,omitempty"`

	// Survive lets the command go on when its client is gone. What Collect names is then kept
	// with its output after the box is removed.
	Survive bool     `json:"survive,omitempty"`
	Collect []string `json:"collect,omitempty"`
	Holder  string   `json:"-"` // from HolderHeader
	Wanted  bool     `json:"-"` // Collect named something, also where it cannot be kept
}

type ExecReply struct {
	ID       string `json:"id"`
	Survives bool   `json:"survives,omitempty"` // the agent has agreed to Survive
}

// Fail is the body of every non-2xx reply.
type Fail struct {
	Code string `json:"code"` // full, files, draining, pressured, never-fits, bad-request, denied, not-found, busy, taken, image, unsupported, internal
	Msg  string `json:"error"`
}

func (f *Fail) Error() string { return f.Msg }

func Failf(code, format string, a ...any) *Fail { return &Fail{code, fmt.Sprintf(format, a...)} }

// CodeOf returns the Fail code inside err, or "".
func CodeOf(err error) string {
	var f *Fail
	if errors.As(err, &f) {
		return f.Code
	}
	return ""
}

var (
	NameRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,30}$`)
	IDRe    = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,30}-[a-z0-9]{6}(\.[0-9]{1,6})?$`)
	EnvRe   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
	ImageRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._/-]{0,200}(:[A-Za-z0-9_][A-Za-z0-9._-]{0,127})?(@sha256:[0-9a-f]{64})?$`)
	WhoRe   = regexp.MustCompile(`^[0-9a-f]{16}$`) // a sending of a tree
	KeyRe   = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

// ---- log frames ----

const (
	FrameStdout = 1
	FrameStderr = 2
	FrameNote   = 3 // text from berth itself
	FrameExit   = 4 // JSON Done, always last
	FramePing   = 5 // keepalive, never stored

	MaxFrame = 1 << 20
)

func WriteFrame(w io.Writer, kind byte, p []byte) (int, error) {
	b := make([]byte, 5+len(p))
	b[0] = kind
	binary.BigEndian.PutUint32(b[1:], uint32(len(p)))
	copy(b[5:], p)
	return w.Write(b)
}

func ReadFrame(r io.Reader) (kind byte, p []byte, err error) {
	var h [5]byte
	if _, err = io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(h[1:])
	if n > MaxFrame {
		return 0, nil, fmt.Errorf("frame of %d bytes is too large", n)
	}
	p = make([]byte, n)
	if _, err = io.ReadFull(r, p); err != nil {
		return 0, nil, err
	}
	return h[0], p, nil
}

// GPU is one rented GPU machine, in Snapshot and in the answers of the GPU broker.
type GPU struct {
	ID     string `json:"id"`
	Type   string `json:"type"`
	Count  int    `json:"count"`
	Agent  string `json:"agent"`
	Client string `json:"client"`
	// State is starting, busy (work was seen at the last look), idle (the clock runs),
	// unguarded (its own guard is silent, another Mac decides) or stopped (will be deleted).
	State       string  `json:"state"`
	Image       string  `json:"image"`
	DiskGB      int     `json:"disk_gb"`
	CreatedMS   int64   `json:"created_ms"`
	ExpiresMS   int64   `json:"expires_ms"` // when it is deleted if no more work is seen
	Keep        bool    `json:"keep"`
	KeepUntilMS int64   `json:"keep_until_ms"`
	CostPerHour float64 `json:"cost_per_hour"`
	Spent       float64 `json:"spent"`
	LastSeenMS  int64   `json:"last_seen_ms"`
	// Cards has the numbers of every card when CardsMS was the time; nothing when they are not known.
	Cards   []GPUCard `json:"cards,omitempty"`
	CardsMS int64     `json:"cards_ms,omitempty"`
	// LowUtilMin is for how many minutes in a row the five-minute mean of the busiest card
	// has been below 10 %. 0: it works. Missing: not measured, which is not idleness.
	LowUtilMin *int `json:"low_util_min,omitempty"`
}

// GPUCard is what one card says about itself. A number it does not tell is left out.
type GPUCard struct {
	UtilPct     *float64 `json:"util_pct,omitempty"`
	MemUsedMB   *float64 `json:"mem_used_mb,omitempty"`
	MemTotalMB  *float64 `json:"mem_total_mb,omitempty"`
	TempC       *float64 `json:"temp_c,omitempty"`
	PowerW      *float64 `json:"power_w,omitempty"`
	PowerLimitW *float64 `json:"power_limit_w,omitempty"`
}
