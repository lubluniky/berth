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
	"hash"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
)

// A tree travels in pieces, and a server keeps those it has seen under their sha256. A
// large file is a piece of its own. Small ones are joined, neighbours together, so that
// thousands of them are a few hundred files in the store. Only the content makes the
// sum: another checkout, with other times, has the same pieces.
//
// On the way the archive of Snapshot keeps its order and its headers. A file whose piece
// is on the server comes empty, with a record that says where its content is. So a tree
// out of the store is made by the same steps as one that was sent whole.
type Piece struct {
	Sum   string
	Size  int64
	Paths []string // the files whose contents, one after the other, are the piece
}

const (
	// A piece ends after a file whose path says so, one in pieceCut, or at pieceMax. A new
	// or a longer file changes its own piece and at most a few after it.
	pieceCut = 8
	pieceMax = 128 << 10

	sentKey = "BERTH.sent" // sum and offset: keep this content on the server
	heldKey = "BERTH.held" // sum, offset and size: take it from there

	storeBytes = 1 << 30
	storeFiles = 20_000 // the cache of a project holds 3 million, package managers need them
	storeAge   = 72 * time.Hour
	halfAge    = time.Hour // of a half that a killed task has left
	newPrefix  = ".new-"
	touchAfter = 10 * time.Minute
)

var sumRe = regexp.MustCompile(`^[0-9a-f]{64}$`)

// cutter joins small files into pieces, in the order of the archive.
type cutter struct {
	done []Piece
	open Piece
	h    hash.Hash
}

func (c *cutter) hash() hash.Hash {
	if c.h == nil {
		c.h = sha256.New()
	}
	return c.h
}

// add takes a file whose content went into hash.
func (c *cutter) add(rel string, size int64) {
	if size == 0 {
		return
	}
	c.open.Paths, c.open.Size = append(c.open.Paths, rel), c.open.Size+size
	if at := sha256.Sum256([]byte(rel)); at[0]%pieceCut == 0 || c.open.Size >= pieceMax {
		c.end()
	}
}

func (c *cutter) end() {
	if len(c.open.Paths) > 0 {
		c.open.Sum = hex.EncodeToString(c.h.Sum(nil))
		c.done = append(c.done, c.open)
	}
	c.open, c.h = Piece{}, nil
}

// rewrite copies an archive. change may alter a header, and says whether the entry stays
// and whether its content does.
func rewrite(w io.Writer, r io.Reader, change func(h *tar.Header) (stays, full bool)) error {
	in, err := gzip.NewReader(r)
	if err != nil {
		return err
	}
	out := gzip.NewWriter(w)
	tr, tw := tar.NewReader(in), tar.NewWriter(out)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		stays, full := change(h)
		if !stays {
			continue
		}
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		if full {
			if _, err := io.Copy(tw, tr); err != nil {
				return err
			}
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return out.Close()
}

// Thin copies an archive of Snapshot and leaves out the content of the pieces that the
// server has. Lay is the other end.
func Thin(w io.Writer, r io.Reader, pieces []Piece, have map[string]bool) error {
	of, done := map[string]int{}, make([]int64, len(pieces))
	for i, p := range pieces {
		for _, f := range p.Paths {
			of[f] = i
		}
	}
	return rewrite(w, r, func(h *tar.Header) (bool, bool) {
		i, ok := of[h.Name]
		if !ok || h.Typeflag != tar.TypeReg {
			return true, true
		}
		h.Format = tar.FormatPAX
		if h.PAXRecords == nil {
			h.PAXRecords = map[string]string{}
		}
		sum, at := pieces[i].Sum, done[i]
		done[i] += h.Size
		if !have[sum] {
			h.PAXRecords[sentKey] = fmt.Sprintf("%s %d", sum, at)
			return true, true
		}
		h.PAXRecords[heldKey] = fmt.Sprintf("%s %d %d", sum, at, h.Size)
		h.Size = 0
		return true, false
	})
}

// StorePath is where the cache of a project has its store.
const StorePath = ".berth/files"

// Any task of a project can put a link in the place of the store, or change its rights, and
// can do so while another one is at work. Followed blindly, a link to /work would let the
// cleaning below loose on the tree. So the store is reached through os.Root, which lets no
// link lead out of the cache, and stays the directory that was opened, whatever happens to
// its name.
func openStore(cache string) (*os.Root, error) {
	c, err := os.OpenRoot(cache)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	for _, d := range []string{path.Dir(StorePath), StorePath} {
		fi, err := c.Lstat(d)
		if err == nil && !fi.IsDir() {
			err = errors.Join(c.RemoveAll(d), fs.ErrNotExist)
		} else if err == nil && fi.Mode().Perm()&0o700 != 0o700 {
			err = c.Chmod(d, 0o755)
		}
		if errors.Is(err, fs.ErrNotExist) {
			err = c.Mkdir(d, 0o755)
		}
		if err != nil && !errors.Is(err, fs.ErrExist) { // another task was quicker
			return nil, err
		}
	}
	store, err := c.OpenRoot(StorePath)
	if err != nil {
		return nil, err
	}
	// A link inside the cache leads to what belongs to a package manager.
	is, err1 := store.Stat(".")
	named, err2 := c.Lstat(StorePath)
	if err1 != nil || err2 != nil || !os.SameFile(is, named) {
		store.Close()
		return nil, errors.New("the store of the project is being replaced")
	}
	return store, nil
}

// MendStore runs as root before a task starts. A store that the task's user cannot use is
// thrown away: it costs one sending of the tree.
func MendStore(cache string, uid int) error {
	c, err := os.OpenRoot(cache)
	if err != nil {
		return err
	}
	defer c.Close()
	for _, d := range []string{path.Dir(StorePath), StorePath} {
		fi, err := c.Lstat(d)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); !ok || !fi.IsDir() || int(st.Uid) != uid || fi.Mode().Perm()&0o700 != 0o700 {
			return c.RemoveAll(d)
		}
	}
	return nil
}

// openStored opens a piece, or fails if something else is in its place or it cannot be read.
func openStored(store *os.Root, sum string) (*os.File, error) {
	if fi, err := store.Lstat(sum); err != nil || !fi.Mode().IsRegular() {
		return nil, errors.New("not a file")
	}
	f, err := store.OpenFile(sum, os.O_RDONLY|syscall.O_NONBLOCK, 0) // it may be a pipe by now
	if err != nil {
		return nil, err
	}
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		f.Close()
		return nil, errors.New("not a file")
	}
	return f, nil
}

// Have reads sums, one on a line, and writes a 1 for each that the store in cache has and a
// 0 for each that it has not. Those it has are in use again, which keeps them from being
// cleaned up.
func Have(r io.Reader, w io.Writer, cache string) error {
	store, err := openStore(cache)
	if err != nil {
		return err
	}
	defer store.Close()
	return have(r, w, store, true)
}

func have(r io.Reader, w io.Writer, store *os.Root, mend bool) error {
	out := bufio.NewWriter(w)
	now := time.Now()
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		sum := sc.Text()
		if !sumRe.MatchString(sum) {
			return fmt.Errorf("%.80q is not a sum", sum)
		}
		is := byte('0')
		if store == nil {
		} else if f, err := openStored(store, sum); err == nil {
			is = '1'
			if fi, err := f.Stat(); err == nil && now.Sub(fi.ModTime()).Abs() > touchAfter {
				_ = store.Chtimes(sum, now, now)
			}
			f.Close()
		} else if mend {
			_ = store.RemoveAll(sum) // nothing could take its place
		}
		if err := out.WriteByte(is); err != nil {
			return err
		}
	}
	return cmp.Or(sc.Err(), out.Flush())
}

// laid is a piece as it lies in the tree.
type laid struct {
	sum   string
	size  int64
	held  bool // came out of the store
	paths []string
	got   hash.Hash // of what was taken from the store
}

// record reads what Thin has written about a file: the piece that it is a part of, and where
// in it. No sum: the file is in no piece.
func record(name string, h *tar.Header) (sum string, at, size int64, held bool, err error) {
	held = h.PAXRecords[heldKey] != ""
	rec := strings.Fields(cmp.Or(h.PAXRecords[heldKey], h.PAXRecords[sentKey]))
	if len(rec) == 0 {
		return
	}
	if _, err := fmt.Sscan(strings.Join(rec[1:], " ")+" 0", &at, &size); err != nil || !sumRe.MatchString(rec[0]) || at < 0 || size < 0 {
		return "", 0, 0, false, fmt.Errorf("archive: bad record for %s", name)
	}
	if !held {
		size = h.Size
	}
	return rec[0], at, size, held, nil
}

// shelf reads pieces out of a store. The files of one piece follow each other, so it keeps
// the last one open.
type shelf struct {
	open func(sum string) (*os.File, error)
	read func(*os.File) // before it is closed; may be nil
	f    *os.File
	sum  string
	size int64
}

func (s *shelf) close() {
	if s.f != nil && s.read != nil {
		s.read(s.f)
	}
	s.f.Close()
}

// copy takes a part of a piece. When the piece is shorter it takes what there is: whoever
// sums it up finds out.
func (s *shelf) copy(w io.Writer, sum string, at, size int64) (err error) {
	if s.f == nil || s.sum != sum {
		s.close()
		if s.f, err = s.open(sum); err != nil {
			return fmt.Errorf("no longer on the server: %w", err)
		}
		fi, err := s.f.Stat()
		if err != nil {
			return err
		}
		s.sum, s.size = sum, fi.Size()
	}
	if _, err := s.f.Seek(at, io.SeekStart); err != nil {
		return err
	}
	src := &watchedReader{r: s.f}
	if _, err := io.CopyN(w, src, size); src.err != nil {
		return unreadable{src.err}
	} else if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// unreadable is a piece that the disk does not give back, and not a tree that nobody takes.
type unreadable struct{ error }

type watchedReader struct {
	r   io.Reader
	err error
}

func (w *watchedReader) Read(p []byte) (int, error) {
	n, err := w.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		w.err = err
	}
	return n, err
}

// Fill turns what Thin has made into the whole archive again, with the pieces of the store
// in cache. It is for a box that must not see that cache: foreign code could read there what
// belongs to other trees, and write to it. The client names only what it has itself, so it
// learns nothing. The store is only read. Each piece is summed up on its way, and when one is
// bad the archive ends in the middle: then the tree must be sent whole.
// Clients from before Store ask for this.
func Fill(w io.Writer, r io.Reader, cache string) error {
	store, serr := readStore(cache) // without one all of the tree has come, or it cannot be made
	if serr == nil {
		defer store.Close()
	}
	return fill(w, r, func(sum string) (*os.File, error) {
		if serr != nil {
			return nil, serr
		}
		return openStored(store, sum)
	}, nil, func(string) {})
}

// fill does the work of Fill. bad hears of a piece that is not what its name says.
func fill(w io.Writer, r io.Reader, open func(sum string) (*os.File, error), read func(*os.File), bad func(sum string)) (err error) {
	defer func() {
		if err != nil {
			_, _ = io.Copy(io.Discard, r) // as in Lay
		}
	}()
	in, err := gzip.NewReader(r)
	if err != nil {
		return err
	}
	out, _ := gzip.NewWriterLevel(w, gzip.NoCompression) // it goes no further than the box
	tr, tw := tar.NewReader(in), tar.NewWriter(out)
	from := shelf{open: open, read: read}
	defer from.close()
	type part struct {
		hash.Hash
		n int64
	}
	got := map[string]*part{} // pieces that are not complete yet
	whole := func(sum string) error {
		if p := got[sum]; p != nil && hex.EncodeToString(p.Sum(nil)) != sum {
			bad(sum)
			return fmt.Errorf("%.12s in the store is not whole", sum)
		}
		delete(got, sum)
		return nil
	}
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		sum, at, size, held, err := record(h.Name, h)
		if err != nil {
			return err
		}
		delete(h.PAXRecords, heldKey)
		delete(h.PAXRecords, sentKey)
		if held {
			h.Size = size
		}
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		if !held {
			if _, err := io.Copy(tw, tr); err != nil {
				return err
			}
			continue
		}
		if at == 0 { // or the same content once more
			if err := whole(sum); err != nil {
				return err
			}
		}
		p := got[sum]
		if p == nil {
			p = &part{Hash: sha256.New()}
			got[sum] = p
		}
		if err := from.copy(io.MultiWriter(tw, p), sum, at, size); err != nil {
			if errors.As(err, new(unreadable)) {
				bad(sum)
			}
			return fmt.Errorf("%s: %w", h.Name, err)
		}
		if p.n += size; p.n >= from.size {
			if err := whole(sum); err != nil {
				return err
			}
		}
	}
	// The sum of the archive stands behind its last entry. The box gets another archive, with a
	// sum of its own, so nobody else would find out.
	if _, err := io.Copy(io.Discard, in); err != nil {
		return err
	}
	for sum := range got {
		if err := whole(sum); err != nil {
			return err
		}
	}
	return errors.Join(tw.Close(), out.Close())
}

// readStore opens a store for somebody who is not the user of the tasks, and makes nothing.
func readStore(cache string) (*os.Root, error) {
	c, err := os.OpenRoot(cache)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	for _, d := range []string{path.Dir(StorePath), StorePath} {
		if fi, err := c.Lstat(d); err != nil || !fi.IsDir() {
			return nil, cmp.Or(err, errors.New("the store is not a directory"))
		}
	}
	return c.OpenRoot(StorePath)
}

// Held is Have for Fill. Where there is no store, there are no pieces.
func Held(r io.Reader, w io.Writer, cache string) error {
	store, err := readStore(cache)
	if err != nil {
		store = nil
	} else {
		defer store.Close()
	}
	return have(r, w, store, false)
}

// Lay unpacks what Thin has made into dir and takes the rest from the store in cache. Every
// task of a project can write to the store, so the very bytes that go into the tree are
// summed up, and a bad piece is dropped. The files are not read again for that: a command
// that runs beside may have changed them. After an error the tree must be sent whole.
func Lay(r io.Reader, dir, cache string) (err error) {
	defer func() {
		if err != nil {
			_, _ = io.Copy(io.Discard, r) // a sender that is cut off never hears why
		}
	}()
	store, serr := openStore(cache)
	if serr == nil {
		defer store.Close()
	}
	var all []*laid
	open := map[string]*laid{}
	from := shelf{open: func(sum string) (*os.File, error) { return openStored(store, sum) }}
	defer from.close()
	content := func(name string, h *tar.Header, in io.Reader, f *os.File) error {
		sum, at, size, held, err := record(name, h)
		if err != nil {
			return err
		}
		if sum == "" {
			_, err := io.Copy(f, in)
			return err
		}
		p := open[sum]
		if at == 0 {
			p = &laid{sum: sum, held: held, got: sha256.New()}
			all, open[p.sum] = append(all, p), p
		}
		if p == nil || p.size != at || p.held != held {
			return fmt.Errorf("archive: %s is out of order", name)
		}
		p.size, p.paths = p.size+size, append(p.paths, name)
		if !held {
			_, err := io.Copy(f, in)
			return err
		}
		if serr != nil {
			return serr
		}
		if err := from.copy(io.MultiWriter(f, p.got), sum, at, size); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		return nil
	}
	if err := Unpack(r, dir, UnpackOptions{Symlinks: true, content: content}); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	bad, fresh := "", false
	for _, p := range all {
		if p.held {
			if hex.EncodeToString(p.got.Sum(nil)) != p.sum {
				bad = p.paths[0]
				_ = store.Remove(p.sum)
			}
		} else if serr == nil && p.keep(root, store) {
			fresh = true
		}
	}
	if fresh {
		tidy(store, time.Now())
	}
	if bad != "" {
		return fmt.Errorf("%s did not come whole from the server", bad)
	}
	return nil
}

// copy reads the piece out of the tree and returns its sum.
func (p *laid) copy(w io.Writer, root *os.Root) (string, error) {
	h := sha256.New()
	for _, name := range p.paths {
		f, err := root.Open(name)
		if err != nil {
			return "", err
		}
		_, err = io.Copy(io.MultiWriter(w, h), f)
		f.Close()
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// keep puts a piece into the store. Several tasks may do so at once: it gets its name when
// it is complete. A store that cannot be written costs time later, not the task.
func (p *laid) keep(root, store *os.Root) bool {
	if f, err := openStored(store, p.sum); err == nil {
		f.Close()
		return false
	}
	_ = store.RemoveAll(p.sum)
	tmp := newPrefix + rand.Text()
	f, err := store.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return false
	}
	sum, err := p.copy(f, root)
	if e := f.Close(); err != nil || e != nil || sum != p.sum || store.Rename(tmp, p.sum) != nil {
		_ = store.Remove(tmp)
		return false
	}
	return true
}

// tidy drops what was not used for three days, and the oldest when there is more than 1 GB
// (an eighth of a small cache, which package managers need too) or too many files. It
// touches only names that a store gives, wherever it may be.
func tidy(store *os.Root, now time.Time) {
	d, err := store.Open(".")
	if err != nil {
		return
	}
	defer d.Close()
	ents, err := d.ReadDir(-1)
	if err != nil {
		return
	}
	limit := int64(storeBytes)
	var st syscall.Statfs_t
	if syscall.Fstatfs(int(d.Fd()), &st) == nil {
		limit = min(limit, int64(st.Blocks)*int64(st.Bsize)/8)
	}
	var l []fs.FileInfo
	for _, e := range ents {
		half := strings.HasPrefix(e.Name(), newPrefix)
		if !half && !sumRe.MatchString(e.Name()) {
			continue
		}
		fi, err := store.Lstat(e.Name())
		if err != nil || !fi.Mode().IsRegular() {
			continue
		}
		if !half {
			l = append(l, fi)
		} else if now.Sub(fi.ModTime()) > halfAge {
			_ = store.Remove(fi.Name())
		}
	}
	slices.SortFunc(l, func(a, b fs.FileInfo) int { return b.ModTime().Compare(a.ModTime()) })
	for i, fi := range l {
		if limit -= fi.Size(); limit < 0 || i >= storeFiles || now.Sub(fi.ModTime()) > storeAge {
			_ = store.Remove(fi.Name())
		}
	}
}
