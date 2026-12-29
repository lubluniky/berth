package agent

import (
	"bytes"
	"io"
	"log"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Ring holds the last hour of the load of one machine. Times are slots: multiples of
// api.TrackStepMS since 1970. A sample is a byte for each core and two for the machine.
type Ring struct {
	first, last int64 // slots that were recorded; last is 0 in an empty ring
	total       []int16
	cores       [][]byte
}

const slots = api.TrackSlots

func slotOf(ms int64) int64 { return ms / api.TrackStepMS }

// Last is the newest slot, 0 when there is none.
func (r *Ring) Last() int64 { return r.last }

// At returns the load in a slot.
func (r *Ring) At(slot int64) int16 {
	if r.last == 0 || slot > r.last || slot < r.oldest() {
		return api.NoLoad
	}
	return r.total[slot%slots]
}

func (r *Ring) oldest() int64 { return max(r.first, r.last-slots+1) }

// Put writes one slot. Slots that were jumped over have no data.
func (r *Ring) Put(slot int64, total int16, cores []byte) {
	if slot <= 0 || r.last > 0 && slot <= r.last-slots {
		return // older than what is kept
	}
	if r.total == nil {
		r.total = make([]int16, slots)
	}
	if r.last == 0 || slot-r.last >= slots {
		r.first, r.last = slot, slot-1
	}
	for ; r.last < slot; r.last++ {
		r.wipe(r.last + 1)
	}
	for ; r.first > slot; r.first-- {
		r.wipe(r.first - 1)
	}
	for len(r.cores) < len(cores) { // the first sample, or a core was plugged in
		r.cores = append(r.cores, bytes.Repeat([]byte{api.NoLevel}, slots))
	}
	i := slot % slots
	r.total[i] = total
	for n, c := range r.cores {
		c[i] = api.NoLevel
		if n < len(cores) {
			c[i] = cores[n]
		}
	}
}

func (r *Ring) wipe(slot int64) {
	r.total[slot%slots] = api.NoLoad
	for _, c := range r.cores {
		c[slot%slots] = api.NoLevel
	}
}

// Rewind forgets everything after a slot: the clock was set back.
func (r *Ring) Rewind(slot int64) {
	if slot >= r.last {
		return
	}
	if slot < r.oldest() {
		r.first, r.last = 0, 0
		return
	}
	r.last = slot
}

// Track copies the slots from lo to hi, as far as they were recorded, or returns nil.
func (r *Ring) Track(name string, lo, hi int64) *api.Track {
	if r.last == 0 {
		return nil
	}
	lo, hi = max(lo, r.oldest()), min(hi, r.last)
	if lo > hi {
		return nil
	}
	t := &api.Track{Machine: name, FromMS: lo * api.TrackStepMS, StepMS: api.TrackStepMS}
	a, b := lo%slots, hi%slots+1
	if a < b {
		t.Total = append(t.Total, r.total[a:b]...)
	} else {
		t.Total = append(append(make([]int16, 0, hi-lo+1), r.total[a:]...), r.total[:b]...)
	}
	for _, c := range r.cores {
		if a < b {
			t.Cores = append(t.Cores, string(c[a:b]))
		} else {
			t.Cores = append(t.Cores, string(c[a:])+string(c[:b]))
		}
	}
	return t
}

// ticks are the counters of /proc/stat, in hundredths of a second since the start.
type ticks struct{ idle, busy int64 }

var noTicks = ticks{-1, -1}

// parseStat reads the lines about cores at the beginning of /proc/stat. With each, cores is
// filled anew; a core that is switched off has no line and gets noTicks. whole is false when
// the text ends before these lines do.
func parseStat(b []byte, cores []ticks, each bool) (all ticks, _ []ticks, online int, whole bool) {
	all, cores = noTicks, cores[:0]
	for {
		end := bytes.IndexByte(b, '\n')
		if end < 0 {
			return all, cores, online, false
		}
		l := b[:end]
		b = b[end+1:]
		if !bytes.HasPrefix(l, []byte("cpu")) {
			return all, cores, online, all.idle >= 0 && online > 0
		}
		l = l[3:]
		n, l, named := number(l)
		if named {
			online++
			if !each || n >= 4096 {
				continue
			}
		}
		var t ticks
		for i := 0; ; i++ {
			v, rest, ok := number(bytes.TrimLeft(l, " "))
			if !ok {
				break
			}
			l = rest
			switch i {
			case 3, 4: // idle and waiting for the disk
				t.idle += v
			case 8, 9: // guest time is already in user time
			default:
				t.busy += v
			}
		}
		if !named {
			all = t
			continue
		}
		for int64(len(cores)) <= n {
			cores = append(cores, noTicks)
		}
		cores[n] = t
	}
}

func number(b []byte) (n int64, rest []byte, ok bool) {
	i := 0
	for ; i < len(b) && b[i] >= '0' && b[i] <= '9' && i < 18; i++ {
		n = n*10 + int64(b[i]-'0')
	}
	return n, b[i:], i > 0
}

// share is how much of the time between two readings was work, or a negative number when
// the counters do not fit the time that passed: a core that was switched off, a machine
// that stood still. want is that time in ticks of all the cores that were counted.
func share(old, now ticks, want float64) float64 {
	if old.idle < 0 || now.idle < 0 {
		return -1
	}
	// The kernel does not promise that the time spent waiting for the disk never shrinks.
	busy, idle := float64(now.busy-old.busy), float64(now.idle-old.idle)
	if busy < 0 || idle < -want/10 {
		return -1
	}
	idle = max(idle, 0)
	if sum := busy + idle; sum < want/4 || sum > want*2 {
		return -1
	}
	return busy / (busy + idle)
}

// Recorder keeps the load of this machine, and of the Macs that report theirs.
type Recorder struct {
	mu    sync.Mutex
	each  bool // every core by itself, not only the whole machine
	own   Ring
	macs  map[string]*Ring
	epoch int64 // another one means: what was sent before may be wrong, ask for everything

	// the reading before
	all    ticks
	cores  []ticks
	wallMS int64
	mono   time.Duration

	spare  []ticks
	levels []byte
}

// holdSlots is how long the number of a Mac, which reports every 30 seconds, stands for
// the time since its last one.
const holdSlots = 20

func newRecorder(each bool) *Recorder {
	return &Recorder{each: each, macs: map[string]*Ring{}, epoch: time.Now().UnixNano(), all: noTicks}
}

// add takes a reading of /proc/stat made at a moment that two clocks tell: the wall clock,
// which can be set, and one that only runs. It is false when the text was cut off.
func (r *Recorder) add(wallMS int64, mono time.Duration, stat []byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	all, cores, online, whole := parseStat(stat, r.spare, r.each)
	r.spare = cores
	if !whole {
		return false
	}
	const step = api.TrackStepMS
	slot := slotOf(wallMS + step/2)
	passed := (mono - r.mono).Milliseconds()
	shift := wallMS - r.wallMS - passed
	even := r.all.idle >= 0 && passed >= step/2 && passed <= step*3/2 && shift > -step/4 && shift < step/4
	if slot <= r.own.last { // the clock was set back
		even = false
		r.own.Rewind(slot - 1)
		for _, m := range r.macs {
			m.Rewind(slot - 1)
		}
		r.epoch++
	}
	total := int16(api.NoLoad)
	r.levels = r.levels[:0]
	if even {
		want := float64(passed) / 10
		if s := share(r.all, all, want*float64(online)); s >= 0 {
			total = int16(min(math.Round(s*float64(online)*10), math.MaxInt16))
		}
		for i, c := range cores {
			l := byte(api.NoLevel)
			if i < len(r.cores) {
				if s := share(r.cores[i], c, want); s >= 0 {
					l = 'a' + byte(math.Round(s*10))
				}
			}
			r.levels = append(r.levels, l)
		}
	}
	if r.all.idle >= 0 { // the first reading only says where the counters stand
		r.own.Put(slot, total, r.levels)
	}
	r.all, r.wallMS, r.mono = all, wallMS, mono
	r.cores, r.spare = cores, r.cores
	return true
}

// report writes down what a Mac says about itself.
func (r *Recorder) report(name string, nowMS int64, used float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := slotOf(nowMS)
	for n, m := range r.macs {
		if n != name && m.last < now-slots {
			delete(r.macs, n)
		}
	}
	m := r.macs[name]
	if m == nil {
		m = &Ring{}
		r.macs[name] = m
	}
	v := int16(math.Round(min(max(used, 0), 3000) * 10))
	from := now
	if m.last > 0 && now > m.last && now-m.last <= holdSlots {
		from = m.last + 1
	}
	for s := from; s <= now; s++ {
		m.Put(s, v, nil)
	}
}

// since returns what was recorded after the moment that an earlier answer named, or all of
// it, and the name of this moment. Pieces may overlap.
func (r *Recorder) since(name, moment string) (out []api.Track, next string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	epoch := strconv.FormatInt(r.epoch, 36)
	after := int64(0)
	if e, s, ok := strings.Cut(moment, "."); ok && e == epoch {
		after, _ = strconv.ParseInt(s, 10, 64)
	}
	if t := r.own.Track(name, after+1, r.own.last); t != nil {
		out = append(out, *t)
	}
	for n, m := range r.macs {
		// The report that came after that moment also spoke about some time before it.
		if m.last >= after {
			if t := m.Track(n, after-holdSlots, m.last); t != nil {
				out = append(out, *t)
			}
		}
	}
	return out, epoch + "." + strconv.FormatInt(r.own.last, 10)
}

// latelySlots is a minute and a half: a line of the book tells no more, so that the first one
// after a quiet night is no longer than the others.
const latelySlots = 45

// told is where a reader of lately stands.
type told struct{ slot, epoch int64 }

// lately returns the load of this machine since the last call, and where the next one begins.
func (r *Recorder) lately(name string, t told) (*api.Track, told) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.epoch != r.epoch { // the clock was set back, by now it may have caught up
		t.slot = 0
	}
	return r.own.Track(name, max(t.slot+1, r.own.last-latelySlots+1), r.own.last), told{r.own.last, r.epoch}
}

// run reads /proc/stat for ever, at every full two seconds of the clock.
func (r *Recorder) run() {
	f, err := os.Open("/proc/stat")
	if err != nil {
		log.Printf("no record of the load: %v", err)
		return
	}
	defer f.Close()
	begin := time.Now()
	buf := make([]byte, 8<<10)
	for {
		now := time.Now()
		n, err := f.ReadAt(buf, 0) // the kernel makes the text anew for offset 0
		if err != nil && err != io.EOF {
			log.Printf("the record of the load has a gap: %v", err)
		} else if !r.add(now.UnixMilli(), now.Sub(begin), buf[:n]) && len(buf) < 1<<20 {
			buf = make([]byte, 2*len(buf))
			continue
		}
		const step = api.TrackStepMS
		now = time.Now()
		next := (slotOf(now.UnixMilli()+step/2) + 1) * step
		time.Sleep(time.Duration(next-now.UnixMilli()) * time.Millisecond)
	}
}
