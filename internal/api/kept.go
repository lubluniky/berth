package api

// Fetched is what an agent says to somebody who wants the result of a command.
type Fetched struct {
	ID   string `json:"id"`   // of the command
	Live bool   `json:"live"` // its box is there: follow the output, then take the files from it
	Keep bool   `json:"keep"` // and stays
	Done *Done  `json:"done,omitempty"`
	// Collect is what its client wanted back.
	Collect []string `json:"collect,omitempty"`
	// Files says whether these files are kept, Why why not, FilesSize how large the archive is.
	Files     bool   `json:"files"`
	Why       string `json:"why,omitempty"`
	FilesSize int64  `json:"files_size,omitempty"`
	UntilMS   int64  `json:"until_ms,omitempty"` // then all of it is deleted
}

// Leaving is what the agent makes of the command of a client that goes away on purpose.
type Leaving struct {
	State string `json:"state"`
}

// Values of Leaving.State.
const (
	LeavingRunning = "running" // it goes on
	LeavingEnded   = "ended"   // it had ended, the result is being put away
	LeavingDropped = "dropped" // it had not started and never will
)
