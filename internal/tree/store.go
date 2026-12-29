package tree

import (
	"archive/tar"
	"bufio"
	"cmp"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Store keeps the pieces of trees for a whole server, whatever project, checkout or image they
// came with. Only the agent reads and writes it, and no box ever sees it: a task gets its tree
// as an archive that was made out of it, see Shelf.Fill.
//
// A piece gets its name when all of it is there and has the sum of that name, and it is summed
// up again on its way into every tree. So neither a sender that was cut off nor a loss of power
// can spoil more than time.
//
// Trees whose code nobody here vouches for have shelves of their own, one for each project.
// What lies on one shelf is never found on another. They all share one limit: whatever was not
// used for the longest time goes first, wherever it lies.
type Store struct {
	// Modest is for a server with services of its own. The agent works outside of the limits of
	// the tasks, so it holds itself to what they may write in a second, and leaves nothing of
	// what it has written or read in the memory of the server.
	Modest bool

	dir    string
	limit  int64
	most   int                                 // pieces
	space  func() (free, total int64)          // of the disk below; tests have their own
	create func(name string) (*os.File, error) // so do tests of a disk that fails
	turn   func()                              // between two steps of long work, without the lock; so do tests of what others do then

	counted chan struct{} // closed when used and n are known
	seed    maphash.Seed
	mu      sync.Mutex
	used    int64 // with what names and half blocks take, and what is being written
	n       int
	// index has what was counted for each piece, under a hash of its path: that is given back
	// when it goes, whatever has become of it on the disk. Every look through the store puts it
	// right.
	index    map[uint64]counted
	look     uint32        // the number of that look
	sweeping chan struct{} // somebody makes room; closed when there may be some
	again    time.Time     // no use in looking for old pieces before
	aged     time.Time     // when what nobody uses any more was last looked for

	carry carriers
}

type counted struct {
	units uint32 // of 1 KB
	look  uint32 // the last one that has seen it
}

func (c counted) bytes() int64 { return int64(c.units) << 10 }

const (
	shelfPrefix = "shelf-"
	// Whoever was told that a piece is there has this long to use it.
	storeFresh = time.Hour
	sweepStep  = 64 // pieces go at a time, then others get the lock
	sweepPause = time.Minute
	agePause   = time.Hour
	// A modest store writes so much at a time, and not faster than 50 MB a second.
	modestStep = 16 << 20
	// maxPiece keeps a wrong number from being taken for a size.
	maxPiece = 1 << 40
)

// modestTime is what a modestStep takes at least. Tests have their own.
var modestTime = modestStep * time.Second / (50 << 20)

var (
	bucketRe = regexp.MustCompile(`^[0-9a-f]{2}$`)
	shelfRe  = regexp.MustCompile(`^` + shelfPrefix + `[0-9a-f]{32}$`)

	// ErrNoRoom ends a sending: what is still missing has to go into the box itself.
	ErrNoRoom = errors.New("the store of trees has no room")
)

// OpenStore opens the store in dir, or makes one. Counting what is there goes on beside.
func OpenStore(dir string, limit int64) (*Store, error) {
	if err := errors.Join(os.MkdirAll(dir, 0o700), os.Chmod(dir, 0o700)); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, limit: limit, most: int(limit / (32 << 10)), counted: make(chan struct{}),
		seed: maphash.MakeSeed(), index: map[uint64]counted{},
		carry: carriers{claims: map[pieceKey]*claim{}, by: map[string]*carrier{},
			from: map[string]bool{}, open: map[*Carrying]bool{}}}
	s.space = func() (free, total int64) {
		var st syscall.Statfs_t
		if syscall.Statfs(dir, &st) != nil {
			return 0, 0
		}
		return int64(st.Bavail) * int64(st.Bsize), int64(st.Blocks) * int64(st.Bsize)
	}
	s.create = func(name string) (*os.File, error) {
		return os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	}
	s.turn = runtime.Gosched
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents { // halves that the agent before has left; nobody writes yet
		if strings.HasPrefix(e.Name(), newPrefix) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	go func() {
		defer close(s.counted)
		s.survey(nil)
	}()
	return s, nil
}

// onDisk is what a piece takes with its half block and its name.
func onDisk(size int64) int64 { return (size+4095)&^4095 + 1024 }

// walk shows every piece of every shelf. Whatever else lies there is none of ours. It says
// whether it has seen everything.
func (s *Store) walk(f func(path string, fi fs.FileInfo)) bool {
	all := true
	list := func(dir string) []fs.DirEntry {
		l, err := os.ReadDir(dir)
		all = all && (err == nil || errors.Is(err, fs.ErrNotExist))
		return l
	}
	var in func(dir string, shelves bool)
	in = func(dir string, shelves bool) {
		for _, e := range list(dir) {
			sub := filepath.Join(dir, e.Name())
			if shelves && shelfRe.MatchString(e.Name()) {
				in(sub, false)
			}
			if !bucketRe.MatchString(e.Name()) {
				continue
			}
			s.turn()
			for _, p := range list(sub) {
				if fi, err := p.Info(); err == nil && fi.Mode().IsRegular() && sumRe.MatchString(p.Name()) {
					f(filepath.Join(sub, p.Name()), fi)
				}
			}
		}
	}
	in(s.dir, true)
	return all
}

// survey looks through the store without holding anybody up, puts the count right and shows
// each piece to f.
func (s *Store) survey(f func(path string, fi fs.FileInfo)) {
	s.mu.Lock()
	s.look++
	now := s.look
	s.mu.Unlock()
	all := s.walk(func(path string, fi fs.FileInfo) {
		s.mu.Lock()
		id := maphash.String(s.seed, path)
		c, known := s.index[id]
		if !known || c.bytes() != onDisk(fi.Size()) { // it may have come or gone since
			if fi, _ = os.Lstat(path); fi == nil {
				s.mu.Unlock()
				return
			}
			s.countLocked(path, onDisk(fi.Size()))
		} else {
			c.look = s.look
			s.index[id] = c
		}
		s.mu.Unlock()
		if f != nil {
			f(path, fi)
		}
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, c := range s.index {
		if all && int32(c.look-now) < 0 {
			delete(s.index, id)
			s.used, s.n = s.used-c.bytes(), s.n-1
		}
	}
}

// countLocked says what a piece takes, instead of what was known of it; 0 is for one that is gone.
func (s *Store) countLocked(path string, takes int64) {
	id := maphash.String(s.seed, path)
	if c, known := s.index[id]; known {
		s.used, s.n = s.used-c.bytes(), s.n-1
		delete(s.index, id)
	}
	if takes > 0 {
		s.index[id] = counted{uint32(min(takes>>10, math.MaxUint32)), s.look}
		s.used, s.n = s.used+s.index[id].bytes(), s.n+1
	}
}

// ready waits for the count, but nobody for long.
func (s *Store) ready() bool {
	select {
	case <-s.counted:
		return true
	case <-time.After(3 * time.Second):
		return false
	}
}

// topLocked is how much the store may hold now. Everybody else on the disk goes first: when
// less than a twentieth of it is free the store gives its own room back.
func (s *Store) topLocked() int64 {
	free, total := s.space()
	if total == 0 {
		s.reviveLocked()
		free, total = s.space()
	}
	return max(0, min(s.limit, s.used+free-total/20))
}

// reviveLocked begins anew when somebody has removed the whole store.
func (s *Store) reviveLocked() {
	if os.Mkdir(s.dir, 0o700) != nil { // it is there, or the disk below is not
		return
	}
	for id, c := range s.index { // what is being written still counts
		delete(s.index, id)
		s.used, s.n = s.used-c.bytes(), s.n-1
	}
}

// roomLocked drops the oldest pieces if so many bytes more would not fit, and says how many do.
// The lock is given up while it looks for them.
func (s *Store) roomLocked(size int64, n int) int64 {
	top := s.topLocked()
	fits := func() bool { return s.used+size <= top && s.n+n <= s.most }
	// Nothing goes for the sake of a piece that would not fit even then.
	for size > 0 && (n > 1 || size <= top) && !fits() {
		if c := s.sweeping; c != nil { // somebody else is at it
			s.mu.Unlock()
			<-c
			s.mu.Lock()
			top = s.topLocked()
			continue
		}
		if !time.Now().Before(s.again) {
			// Some more, so that it is not looked through again for the next piece. A tree that
			// is bigger than the store must not empty it.
			s.sweepLocked(top-min(size, top/2)-top/10, s.most-min(n, s.most/2)-s.most/10, false)
			if top = s.topLocked(); !fits() {
				s.again = time.Now().Add(sweepPause)
			}
		}
		break
	}
	if s.n >= s.most {
		return 0
	}
	return max(0, top-s.used)
}

// old is a piece that could go. There may be hundreds of thousands of them.
type old struct {
	at    int64
	shelf int32
	sum   [32]byte
}

// ahead says that a mark was made by a clock that has been put back since. Nobody has asked for
// that piece after it, or it would have a new mark. So it gives room like what is not in use, and
// only its age is not known: it counts from now.
func ahead(fi fs.FileInfo, now time.Time) bool { return fi.ModTime().Sub(now) > touchAfter }

// sweepLocked drops what was not used for the longest time until so much is left. What was in
// use a moment ago stays, unless the store has more than it may have. Others can use the store
// meanwhile: it is looked through without the lock, and what is asked for by then stays.
func (s *Store) sweepLocked(bytes int64, n int, over bool) {
	if s.sweeping != nil {
		return
	}
	s.sweeping = make(chan struct{})
	tell := func(next chan struct{}) { close(s.sweeping); s.sweeping = next }
	defer func() { tell(nil) }()
	s.mu.Unlock()
	now := time.Now()
	dirs, known, l := []string{}, map[string]int32{}, []old{}
	s.survey(func(path string, fi fs.FileInfo) {
		if now.Sub(fi.ModTime()) < storeFresh && !ahead(fi, now) && !over {
			return
		}
		dir := filepath.Dir(filepath.Dir(path))
		i, ok := known[dir]
		if !ok {
			i = int32(len(dirs))
			dirs, known[dir] = append(dirs, dir), i
		}
		p := old{at: fi.ModTime().UnixNano(), shelf: i}
		_, _ = hex.Decode(p.sum[:], []byte(filepath.Base(path)))
		l = append(l, p)
	})
	slices.SortFunc(l, func(a, b old) int { return cmp.Compare(a.at, b.at) })
	s.mu.Lock()
	enough := func() bool { return s.used <= bytes && s.n <= n }
	drop := func(l []old, again bool) (asked []old) {
		for i, p := range l {
			if enough() {
				break
			}
			if i%sweepStep == sweepStep-1 {
				tell(make(chan struct{}))
				s.mu.Unlock()
				s.turn()
				s.mu.Lock()
			}
			path := (&Shelf{s: s, dir: dirs[p.shelf]}).path(hex.EncodeToString(p.sum[:]))
			if fi, err := os.Lstat(path); err == nil && !again && fi.ModTime().UnixNano() != p.at {
				asked = append(asked, p) // meanwhile
				continue
			}
			s.dropLocked(path)
		}
		return asked
	}
	if asked := drop(l, false); over {
		drop(asked, true)
	}
	s.tidyLocked()
}

// tidyLocked removes shelves that are empty now. Others stay.
func (s *Store) tidyLocked() {
	shelves, _ := filepath.Glob(filepath.Join(s.dir, shelfPrefix+"*"))
	for _, d := range shelves {
		buckets, _ := os.ReadDir(d)
		for _, b := range buckets {
			_ = os.Remove(filepath.Join(d, b.Name()))
		}
		_ = os.Remove(d)
	}
}

// age drops what nobody has asked for in days, on every shelf: it may be the code of somebody
// who has long removed it everywhere else.
func (s *Store) age(now time.Time) {
	due := func(fi fs.FileInfo) bool { return now.Sub(fi.ModTime()) > storeAge || ahead(fi, now) }
	var l []string
	s.survey(func(path string, fi fs.FileInfo) {
		if due(fi) {
			l = append(l, path)
		}
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, path := range l {
		if i%sweepStep == sweepStep-1 {
			s.mu.Unlock()
			s.turn()
			s.mu.Lock()
		}
		fi, err := os.Lstat(path)
		if err != nil || !due(fi) { // meanwhile
			continue
		}
		if at := now.Add(-storeFresh); ahead(fi, now) && os.Chtimes(path, at, at) == nil {
			continue // its days begin, and it still gives room
		}
		s.dropLocked(path)
	}
	if len(l) > 0 {
		s.tidyLocked()
	}
}

func (s *Store) dropLocked(path string) {
	if err := os.Remove(path); err == nil || errors.Is(err, fs.ErrNotExist) {
		s.countLocked(path, 0)
	}
}

// Yield gives room back when the disk is short, and once an hour what is old. The agent calls it
// now and then: nobody may have asked the store for anything.
func (s *Store) Yield() {
	s.carry.forget(time.Now())
	select {
	case <-s.counted:
	default:
		return
	}
	s.mu.Lock()
	if top := s.topLocked(); s.used > top {
		s.sweepLocked(top, s.most, true)
	}
	now := time.Now()
	due := now.Sub(s.aged).Abs() >= agePause
	if due {
		s.aged = now
	}
	s.mu.Unlock()
	if due {
		s.age(now)
	}
}

// Used is how many bytes and pieces the store holds.
func (s *Store) Used() (int64, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used, s.n
}

// Shelf is one part of the store.
type Shelf struct {
	s      *Store
	dir    string
	shared bool
}

// Shared is for the trees of everybody whose code the owner vouches for.
func (s *Store) Shared() *Shelf { return &Shelf{s, s.dir, true} }

// SharedBy is the same for the trees of one owner, where a server has several. key is 32 hex
// digits, and never that of a project.
func (s *Store) SharedBy(key string) *Shelf {
	return &Shelf{s, filepath.Join(s.dir, shelfPrefix+key), true}
}

// Shelf is for the trees of one project, and of nobody else. key is 32 hex digits.
func (s *Store) Shelf(key string) *Shelf {
	return &Shelf{s, filepath.Join(s.dir, shelfPrefix+key), false}
}

// IsShared is not true of the shelf of one project.
func (h *Shelf) IsShared() bool { return h.shared }

func (h *Shelf) path(sum string) string { return filepath.Join(h.dir, sum[:2], sum) }

// has says whether a piece is there in its full length.
func (h *Shelf) has(sum string, size int64) (fs.FileInfo, bool) {
	fi, err := os.Lstat(h.path(sum))
	return fi, err == nil && fi.Mode().IsRegular() && fi.Size() == size
}

// sized is a piece that somebody asks for.
type sized struct {
	sum  [32]byte
	size int64
}

func readKeys(r io.Reader) ([]sized, error) {
	var l []sized
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		sum, size, err := pieceLine(sc.Bytes())
		if err != nil {
			return nil, err
		}
		p := sized{size: size}
		if _, err := hex.Decode(p.sum[:], []byte(sum)); err != nil {
			return nil, err
		}
		l = append(l, p)
	}
	return l, sc.Err()
}

// there says which pieces are there, and marks them as in use.
func (h *Shelf) there(l []sized) []bool {
	out := make([]bool, len(l))
	for i, p := range l {
		out[i] = h.uses(hex.EncodeToString(p.sum[:]), p.size)
	}
	return out
}

// room is how many bytes of those that are not there can be taken. It may make some.
func (h *Shelf) room(l []sized, there []bool) (room int64) {
	if h.s.ready() {
		var missing int64
		n := 0
		h.s.mu.Lock()
		top := h.s.topLocked()
		for i, p := range l {
			if takes := onDisk(p.size); !there[i] && takes <= top { // no room is made for others
				missing, n = missing+takes, n+1
			}
		}
		room = h.s.roomLocked(missing, n)
		h.s.mu.Unlock()
	}
	// What has gone meanwhile, for the sake of these or because the disk is short, is not there.
	for i, p := range l {
		if there[i] {
			_, there[i] = h.has(hex.EncodeToString(p.sum[:]), p.size)
		}
	}
	return room
}

// uses says whether a piece is there, and marks it as in use.
func (h *Shelf) uses(sum string, size int64) bool {
	fi, ok := h.has(sum, size)
	if !ok || time.Since(fi.ModTime()).Abs() <= touchAfter {
		return ok
	}
	h.s.mu.Lock() // whoever makes room looks at the mark and removes in one go
	defer h.s.mu.Unlock()
	now := time.Now()
	return os.Chtimes(h.path(sum), now, now) == nil
}

func pieceLine(l []byte) (string, int64, error) {
	sum, num, ok := strings.Cut(strings.TrimSuffix(string(l), "\n"), " ")
	size, err := strconv.ParseInt(num, 10, 64)
	if !ok || err != nil || size < 0 || size > maxPiece || !sumRe.MatchString(sum) {
		return "", 0, fmt.Errorf("%.80q is not a piece", l)
	}
	return sum, size, nil
}

// Take puts pieces on the shelf, each as soon as it has come: what was there when a sender is
// cut off need not be sent again. The first one that cannot be written ends it.
func (h *Shelf) Take(r io.Reader) error {
	y := h.Carry("", nil)
	defer y.Done()
	return y.Take(r)
}

// Take is that for a sending. r reads from it, with whatever is between.
func (y *Carrying) Take(r io.Reader) error {
	h := y.shelf
	if !h.s.ready() {
		return ErrNoRoom
	}
	gz, err := gzip.NewReader(r)
	if err != nil {
		return err
	}
	in, buf := bufio.NewReader(gz), make([]byte, 64<<10)
	pace := &modest{on: h.s.Modest, since: time.Now()}
	defer pace.step()
	for {
		l, err := in.ReadSlice('\n')
		if errors.Is(err, io.EOF) && len(l) == 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("the pieces end in the middle: %w", err)
		}
		sum, size, err := pieceLine(l)
		if err != nil {
			return err
		}
		body := &io.LimitedReader{R: in, N: size}
		_, there := h.has(sum, size)
		if err := y.next(sum, body, there); err != nil {
			return err
		}
		if there {
			h.landed(sum)
		} else if err := h.put(sum, size, body, buf, pace); err != nil {
			return err
		}
		y.landed()
		if _, err := io.CopyBuffer(struct{ io.Writer }{io.Discard}, body, buf); err != nil {
			return err
		}
		if body.N > 0 {
			return io.ErrUnexpectedEOF
		}
	}
}

// put gives a piece its name when all of it is there and right. One that is not is left out
// without a word: the sender asks afterwards what has arrived.
func (h *Shelf) put(sum string, size int64, r io.Reader, buf []byte, pace *modest) (err error) {
	s, takes := h.s, onDisk(size)
	s.mu.Lock()
	if s.roomLocked(takes, 1) < takes {
		s.mu.Unlock()
		return ErrNoRoom
	}
	s.used, s.n = s.used+takes, s.n+1 // before it is written: others may be writing too
	s.mu.Unlock()
	tmp, named := filepath.Join(s.dir, newPrefix+rand.Text()), false
	defer func() {
		if !named {
			_ = os.Remove(tmp)
			s.mu.Lock()
			s.used, s.n = s.used-takes, s.n-1
			s.mu.Unlock()
		}
	}()
	f, err := s.create(tmp)
	if errors.Is(err, fs.ErrNotExist) {
		s.mu.Lock()
		s.reviveLocked()
		s.mu.Unlock()
		f, err = s.create(tmp)
	}
	if err != nil {
		return err
	}
	got := sha256.New()
	n, err := io.CopyBuffer(io.MultiWriter(pace.over(f), got), r, buf)
	if err = errors.Join(err, pace.close(f)); err != nil {
		return err
	}
	if n != size || hex.EncodeToString(got.Sum(nil)) != sum {
		return nil
	}
	s.mu.Lock() // the sweeper removes empty directories, and somebody may have been quicker
	defer s.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(h.path(sum)), 0o700); err != nil {
		return err
	}
	if err := os.Rename(tmp, h.path(sum)); err != nil {
		return err
	}
	named = true
	s.used, s.n = s.used-takes, s.n-1 // from now on it is counted under its name
	s.countLocked(h.path(sum), takes)
	h.landed(sum)
	return nil
}

// modest holds the writing of one sender back, see Store.Modest.
type modest struct {
	on    bool
	f     *os.File   // being written
	done  []*os.File // written, and still open
	n     int
	since time.Time
}

func (m *modest) over(f *os.File) io.Writer {
	if m.f = f; !m.on {
		return f
	}
	return m
}

func (m *modest) Write(p []byte) (int, error) {
	n, err := m.f.Write(p)
	if m.n += n; m.n >= modestStep {
		m.step()
	}
	return n, err
}

// step ends when all that was written is on the disk, and not before its time.
func (m *modest) step() {
	if !m.on {
		return
	}
	l := m.done
	if m.f != nil {
		l = append(l, m.f)
	}
	settle(l)
	for _, f := range m.done {
		f.Close()
	}
	time.Sleep(modestTime*time.Duration(m.n)/modestStep - time.Since(m.since))
	m.done, m.n, m.since = nil, 0, time.Now()
}

func (m *modest) close(f *os.File) error {
	m.f = nil
	if !m.on {
		return f.Close()
	}
	if m.done = append(m.done, f); len(m.done) >= 256 {
		m.step()
	}
	return nil
}

// Fill turns what Thin has made into the whole archive again, with the pieces of the shelf.
// Each is summed up on its way. A bad one goes, and the archive ends in the middle: then the
// tree must be sent whole.
func (h *Shelf) Fill(w io.Writer, r io.Reader) error {
	return fill(w, r, func(sum string) (*os.File, error) {
		return os.OpenFile(h.path(sum), os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	}, func(f *os.File) {
		if h.s.Modest {
			forget(f)
		}
	}, func(sum string) {
		h.s.mu.Lock()
		h.s.dropLocked(h.path(sum))
		h.s.mu.Unlock()
	})
}

// Pour is the other end of Take: it writes the wanted pieces out of an archive of Snapshot.
func Pour(w io.Writer, r io.Reader, pieces []Piece, want map[string]bool) error {
	of, sent, open := map[string]int{}, map[string]bool{}, map[int][]byte{}
	for i, p := range pieces {
		if want[p.Sum] && !sent[p.Sum] { // the same content may be there twice
			sent[p.Sum] = true
			for _, f := range p.Paths {
				of[f] = i
			}
		}
	}
	in, err := gzip.NewReader(r)
	if err != nil {
		return err
	}
	out, _ := gzip.NewWriterLevel(w, gzip.BestSpeed)
	heard := time.Now()
	for tr, left := tar.NewReader(in), len(of); left > 0; {
		th, err := tr.Next()
		if err != nil {
			return err
		}
		i, ok := of[th.Name]
		if !ok || th.Typeflag != tar.TypeReg {
			if time.Since(heard) > time.Second { // the server listens for whoever others wait for
				if err := out.Flush(); err != nil {
					return err
				}
				heard = time.Now()
			}
			continue
		}
		heard = time.Now()
		left--
		p := pieces[i]
		if len(p.Paths) == 1 {
			if _, err := fmt.Fprintf(out, "%s %d\n", p.Sum, p.Size); err != nil {
				return err
			}
			if _, err := io.Copy(out, tr); err != nil {
				return err
			}
			continue
		}
		// Large files may stand between the parts of a piece of small ones.
		b, err := io.ReadAll(tr)
		if err != nil {
			return err
		}
		if open[i] = append(open[i], b...); int64(len(open[i])) < p.Size {
			continue
		}
		if _, err := fmt.Fprintf(out, "%s %d\n%s", p.Sum, p.Size, open[i]); err != nil {
			return err
		}
		delete(open, i)
	}
	return out.Close()
}
