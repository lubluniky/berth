// Package house holds the few names by which one build of berth differs from another. Everything
// else is the same code.
package house

const (
	// Label is what launchd knows berth's own jobs by.
	Label = "io.github.lubluniky.berth"
	// ReachMac is the program that runs a command on another Mac and tells it who is calling.
	// Without one the key of a GPU account serves only the Mac it lies on.
	ReachMac = ""
	// CallerEnv is the variable in which it tells that.
	CallerEnv = ""
	// Boat says whether a run may go to the cloud of boat.dev when the servers are full: auto or never.
	Boat = "never"
	// BoatLock is the folder in ~/.cache whose lock spaces the starts there.
	BoatLock = "berth"
)
