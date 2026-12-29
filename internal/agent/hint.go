package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/lubluniky/berth/internal/api"
)

const (
	hintRuns   = 10 // how many of the latest good runs count
	hintNeed   = 3  // how many there must be
	adviceRuns = 20
	pastKept   = 5000
	// killedAnyway starts the Reason of a command that returned 0 although it ran out of memory.
	killedAnyway = "a process was killed for want of more than "
)

// pastRun is what one command needed. peakMB includes files in memory, and those on the disk
// that the kernel keeps in memory while there is room: more than the task could not do
// without, never less.
type pastRun struct {
	client     string // the machine it came from
	durationMS int64
	keys       runKeys
	peakMB     int
	cores      float64 // on average
	good       bool
	killedMB   int // do not suggest less for this command
}

// idRe finds commit hashes and the names made of them, the usual difference between two runs
// of the same. A bare number may be the size of the job and stays.
var idRe = regexp.MustCompile(`\b[0-9a-f]{7,64}(-[0-9]+)?\b`)

// sameKey is equal for runs that count as the same: one command in one project, directory and
// image, with the same variables. Not one agent: in a night 34 of them ran the same check.
// It is a hash because the values of variables are nobody's business.
func sameKey(project, image string, r *api.ExecRequest) string {
	plain := func(s string) string {
		return idRe.ReplaceAllStringFunc(s, func(s string) string {
			if strings.ContainsAny(s, "0123456789") && strings.ContainsAny(s, "abcdef") {
				return "#"
			}
			return s
		})
	}
	env := map[string]string{}
	for k, v := range r.Env {
		env[k] = plain(v)
	}
	b, _ := json.Marshal([]any{project, image, r.Cwd, r.Root, env, strings.Join(strings.Fields(plain(r.Command)), " ")}) // sorts env
	return shortHash(b)
}

func shortHash(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:8])
}

// The three broader matches can also be made from an older record. Do not mix
// unrelated jobs where there is no project, or treat a missing key as a match.
type runKeys [4]string

var adviceSteps = [...]string{"same", "pattern", "agent", "project"}
var numbersAndIDs = regexp.MustCompile(`(?i)\b[0-9a-f]{7,64}(-[0-9]+)?\b|[0-9]+`)

func patternKey(project, command string) string {
	if project == "" || command == "" {
		return ""
	}
	plain := strings.Join(strings.Fields(numbersAndIDs.ReplaceAllString(command, "#")), " ")
	return shortHash([]byte(project + "\x00" + plain))
}

func keysFor(same, pattern, agent, project string) runKeys {
	keys := runKeys{same, pattern}
	if project != "" {
		if agent != "" {
			keys[2] = shortHash([]byte(project + "\x00" + agent))
		}
		keys[3] = shortHash([]byte(project))
	}
	return keys
}

// remember keeps what a command needed. The hint at the end of a command uses
// only Same, with the original rules for which peaks it must cover.
func (k *book) remember(d *api.Done) {
	starved := d.Result == "oom" || strings.HasPrefix(d.Reason, killedAnyway)
	p := pastRun{client: d.Client, peakMB: d.MemPeakMB, durationMS: d.DurationMS}
	if starved {
		p.peakMB = max(p.peakMB, d.MemMB, d.MemMaxMB)
	}
	if starved || strings.HasPrefix(d.Reason, "the server itself ran out of memory") ||
		memoryEviction(d.Result, d.Reason) {
		p.killedMB = max(p.peakMB, d.MemMB, d.MemMaxMB)
	}
	p.good = d.Result == "ok" && !starved && p.peakMB > 0 && d.CPUSeconds > 0 && d.DurationMS > 0
	if p.good {
		p.cores = d.CPUSeconds * 1000 / float64(d.DurationMS)
	}
	pattern := d.Pattern
	if pattern == "" && !strings.HasSuffix(d.Command, "…") {
		pattern = patternKey(d.Project, d.Command)
	}
	p.keys = keysFor(d.Same, pattern, d.Agent, d.Project)
	k.pastMu.Lock()
	defer k.pastMu.Unlock()
	// Two lists: what only the advice looks at must not push out a run that the hint knows of.
	if d.Same != "" && p.peakMB > 0 {
		k.hints = keepLast(k.hints, p)
	}
	if (d.Same != "" || d.Project != "") && (p.peakMB > 0 || p.killedMB > 0) {
		k.past = keepLast(k.past, p)
	}
}

// keepLast never overwrites an entry: somebody may still be reading the old array.
func keepLast(l []pastRun, p pastRun) []pastRun {
	if len(l) >= pastKept {
		l = append(make([]pastRun, 0, pastKept), l[pastKept/10:]...)
	}
	return append(l, p)
}

// wholeCores rounds up what was busy on average. A sum of counters is not exact: a hair more
// than one core is one.
func wholeCores(cores float64) int { return max(1, int(math.Ceil(cores-1e-6))) }

// pastRuns takes a constant-time snapshot. Appends never change its contents.
func (k *book) pastRuns() []pastRun {
	k.pastMu.Lock()
	defer k.pastMu.Unlock()
	return k.past
}

// predict works on the snapshot from before the command queued, without either
// lock. An earlier kill of this command counts even beyond the last 20 successes.
func predict(past []pastRun, keys runKeys, requestedMB int) *api.Advice {
	var totals [len(adviceSteps)]api.Advice
	floor := 0
	for i := len(past) - 1; i >= 0; i-- {
		p := &past[i]
		if p.killedMB > 0 && keys[0] != "" && keys[0] == p.keys[0] {
			floor = max(floor, requestedMB, p.killedMB)
		}
		if !p.good {
			continue
		}
		for j := range keys {
			t := &totals[j]
			if t.Runs < adviceRuns && keys[j] != "" && p.keys[j] == keys[j] {
				t.Runs++
				t.MemMB = max(t.MemMB, p.peakMB)
				t.CPU = max(t.CPU, wholeCores(p.cores))
			}
		}
	}
	for i, t := range totals {
		if t.Runs >= hintNeed {
			t.How = adviceSteps[i]
			t.MemMB = max(256, floor, (13*t.MemMB+9)/10)
			return &t
		}
	}
	return nil
}

// adviceOff is checked for each new command, on guests and primary servers alike.
func (a *Agent) adviceOff() bool {
	_, err := os.Lstat(filepath.Join(a.Dir, "advice-off"))
	return err == nil
}

// hint says what the latest good runs of the same needed, if this one asked for much more, or
// "". memMB is what it asked for without its files.
func (k *book) hint(d *api.Done, memMB int) string { return hintFrom(k.hintRuns(), d, memMB) }

func (k *book) hintRuns() []pastRun {
	k.pastMu.Lock()
	defer k.pastMu.Unlock()
	return k.hints
}

func hintFrom(past []pastRun, d *api.Done, memMB int) string {
	if d.Result != "ok" || d.Same == "" {
		return ""
	}
	runs, peak, cores, most := 0, 0, 0.0, 0
	for i := len(past) - 1; i >= 0; i-- {
		p := &past[i]
		if p.keys[0] != d.Same {
			continue
		}
		most = max(most, p.peakMB) // of all that are remembered, however they ended
		if p.good && runs < hintRuns {
			runs++
			peak, cores = max(peak, p.peakMB), max(cores, p.cores)
		}
	}
	if runs < hintNeed {
		return ""
	}
	var say []string
	if cpu := max(1, int(math.Ceil(cores))); d.CPU-cpu >= 2 && 2*d.CPU >= 3*cpu {
		say = append(say, fmt.Sprintf("--cpu %d", cpu))
	}
	// Half as much again, in whole GB, and never too little for one that needed more or was
	// killed. Files in memory have room of their own beside --mem, but next time they may go
	// to the disk, so nothing is taken off for them.
	if gb := (peak*3/2 + 1023) / 1024; gb<<10 >= most*3/2 && memMB-gb<<10 >= 1024 && 2*memMB >= 3*gb<<10 {
		say = append(say, fmt.Sprintf("--mem %d", gb))
	}
	if len(say) == 0 {
		return ""
	}
	size, files := fmt.Sprintf("%.1f GB", float64(peak)/1024), ""
	if peak < 1024 {
		size = fmt.Sprintf("%d MB", peak)
	}
	if d.Files == api.FilesMemory {
		files = " with files"
	}
	return fmt.Sprintf("last %d good runs of this: peak %s%s, up to %.1f cores on average; %s would do", runs, size, files, cores, strings.Join(say, " "))
}
