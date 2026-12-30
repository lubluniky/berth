package api

// Record is one line of what a server writes down about itself, and of `berth record`.
// The moment comes first: the agent finds it without decoding the line.
type Record struct {
	TimeMS  int64  `json:"time_ms"`
	Kind    string `json:"kind"`
	Machine string `json:"machine"`
	Version string `json:"version,omitempty"` // of the agent that starts
	Load    *Load  `json:"load,omitempty"`
	Box     *Ended `json:"box,omitempty"`
	Done    *Done  `json:"done,omitempty"`
	Left    *Left  `json:"left,omitempty"`
}

// Kinds of a Record.
const (
	RecordStart = "start" // the agent was started: whatever ran before is gone
	RecordLoad  = "load"  // once a minute; an empty server says it once
	RecordBox   = "box"   // a box is gone
	RecordDone  = "done"  // a command has ended, as in Snapshot.History
	RecordLeft  = "left"  // a request left the queue without room here
)

// Load is what is booked and used on a server at one moment, and who waits.
type Load struct {
	State        string       `json:"state"`
	CPULimit     int          `json:"cpu_limit"`
	CPUReserved  int          `json:"cpu_reserved"`
	CPUUsed      float64      `json:"cpu_used"` // by the whole machine
	MemLimitMB   int          `json:"mem_limit_mb"`
	MemReserved  int          `json:"mem_reserved_mb"`
	MemUsedMB    int          `json:"mem_used_mb"`
	DiskLimitGB  int          `json:"disk_limit_gb"`
	DiskReserved int          `json:"disk_reserved_gb"`
	Boxes        []LoadBox    `json:"boxes"`
	Queue        []LoadWaiter `json:"queue"`
	// Track is how busy the machine and each core was since the line before, every two
	// seconds, at most a minute and a half of it. A guest tells only the sum.
	Track *Track `json:"track,omitempty"`
}

// LoadBox is a box in Load. MemMB includes the files in memory, as in Done.
type LoadBox struct {
	MemoryGrowth
	MemRequestMB int `json:"mem_request_mb,omitempty"` // processes alone, as in Box.MemMB
	MemBookedMB  int `json:"mem_booked_mb,omitempty"`  // including the file booking

	ID         string  `json:"id"`
	RequestID  string  `json:"request_id,omitempty"` // as in Ended
	Agent      string  `json:"agent"`
	Project    string  `json:"project"`
	State      string  `json:"state"`
	Keep       bool    `json:"keep,omitempty"`
	CPU        int     `json:"cpu"`
	MemMB      int     `json:"mem_mb"`
	DiskGB     int     `json:"disk_gb"`
	Files      string  `json:"files"`
	CPUUsed    float64 `json:"cpu_used"`
	CPUSeconds float64 `json:"cpu_seconds"` // since it was created
	MemUsedMB  int     `json:"mem_used_mb"`
	CreatedMS  int64   `json:"created_ms"`
	StartedMS  int64   `json:"started_ms"` // of the current command, or 0
	Way
}

type LoadWaiter struct {
	RequestID string   `json:"request_id"`
	Box       string   `json:"box,omitempty"` // for a command that waits for cores, as in Waiter
	Agent     string   `json:"agent"`
	Client    string   `json:"client"`
	Project   string   `json:"project"`
	CPU       int      `json:"cpu"`
	MemMB     int      `json:"mem_mb"`
	DiskGB    int      `json:"disk_gb"`
	SinceMS   int64    `json:"since_ms"`
	For       []string `json:"for"` // what it lacked when it last asked
	Way
}

// Way is how a task stands in the queue and on its cores. Without it nobody can tell from the
// record why one passed another.
type Way struct {
	CPUWeight int  `json:"cpu_weight,omitempty"`
	Urgent    bool `json:"urgent,omitempty"`
	Front     bool `json:"front,omitempty"` // somebody put it first
	OwnCores  bool `json:"own_cores,omitempty"`
	HoldCores bool `json:"hold_cores,omitempty"`
}

// Left is a request that got no room on this server. While it stood in the queue it could
// hold room back from younger ones.
type Left struct {
	RequestID string `json:"request_id"`
	Agent     string `json:"agent"`
	Client    string `json:"client"`
	Project   string `json:"project"`
	CPU       int    `json:"cpu"`
	MemMB     int    `json:"mem_mb"` // files not included: nobody knows yet where they go
	DiskGB    int    `json:"disk_gb"`
	// How is withdrawn or silent. The server cannot tell a client that gave up from one that
	// got room on another server: both withdraw.
	How     string `json:"how"`
	SinceMS int64  `json:"since_ms"`
	LastMS  int64  `json:"last_ms"` // when it last asked for room
	Waited         // of a silent one: until it last asked
}

// Values of Left.How.
const (
	LeftWithdrawn = "withdrawn" // its client took it back
	LeftSilent    = "silent"    // its client stopped asking
)

// Ended is the whole life of a box.
type Ended struct {
	MemoryGrowth
	ID string `json:"id"`
	// RequestID is what its client asked with, at every server alike: a Left of another
	// server with the same one is the same task. Older agents did not write it down.
	RequestID  string  `json:"request_id,omitempty"`
	Agent      string  `json:"agent"`
	Client     string  `json:"client"`
	Project    string  `json:"project"`
	Keep       bool    `json:"keep,omitempty"`
	CPU        int     `json:"cpu"`
	MemMB      int     `json:"mem_mb"` // files in memory included
	DiskGB     int     `json:"disk_gb"`
	Files      string  `json:"files"`
	Result     string  `json:"result"`
	Commands   int     `json:"commands"`
	CPUSeconds float64 `json:"cpu_seconds"` // receiving the files included
	CreatedMS  int64   `json:"created_ms"`
	StoppedMS  int64   `json:"stopped_ms"` // when its cores and memory were free again
	Waited
}

// Waited is what a task went through before its command. A field that is missing is 0, or
// nobody measured it.
type Waited struct {
	WaitMS  int64  `json:"wait_ms,omitempty"`  // for room, from the first refusal of this server
	WaitFor string `json:"wait_for,omitempty"` // what it lacked the longest
	// When the first and the last byte of its files came, and how many bytes in all.
	SendFromMS int64 `json:"send_from_ms,omitempty"`
	SendToMS   int64 `json:"send_to_ms,omitempty"`
	SendBytes  int64 `json:"send_bytes,omitempty"`
	// What the box kept from others from the moment it was ready until its files were in it: the
	// cores it was promised or had, times seconds, and its memory in GB times seconds. Of files
	// that came before there was a box only the laying out is in it. Missing: nothing came, or the
	// agent is older.
	SendCoreS  *float64 `json:"send_core_s,omitempty"`
	SendMemGBS *float64 `json:"send_mem_gb_s,omitempty"`
	// CoresWaitMS is the wait for cores with the files already there.
	CoresWaitMS int64 `json:"cores_wait_ms,omitempty"`
}

// Values of Waited.WaitFor.
const (
	WaitCores  = "cores"
	WaitMemory = "memory"
	WaitDisk   = "disk"
	WaitOlder  = "older" // there was room, kept for a task that has waited longer
	WaitFiles  = "files" // there was room, and its files were not there yet
)
