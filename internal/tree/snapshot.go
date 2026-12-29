package tree

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"syscall"
)

// Marker in a directory, or in any directory above it, keeps the tree on this machine.
const Marker = ".noberth"

type Repo struct {
	Root    string // top of the work tree
	Sub     string // where the caller stands, relative to Root
	Project string // short name for people
	Key     string // identity for the package cache
}

func git(dir string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "core.fsmonitor=false"}, args...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %s", args[0], strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

func line(b []byte, err error) string {
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// FindRepo resolves the work tree that contains dir.
func FindRepo(dir string) (*Repo, error) {
	root := line(git(dir, "rev-parse", "--show-toplevel"))
	if root == "" {
		return nil, errors.New("not inside a git repository, so there is no reviewed list of files to send (use --clone URL for a public repository, or --no-tree)")
	}
	r := &Repo{Root: root, Sub: strings.TrimSuffix(line(git(dir, "rev-parse", "--show-prefix")), "/")}
	if home, err := os.UserHomeDir(); err == nil {
		if h, err := filepath.EvalSymlinks(home); err == nil {
			home = h
		}
		if rel, err := filepath.Rel(root, home); err == nil && filepath.IsLocal(rel) {
			return nil, errors.New("the repository is the home directory or contains it: refusing to send it")
		}
	}
	from := dir
	if d, err := filepath.EvalSymlinks(dir); err == nil {
		from = d
	}
	for d := from; ; d = filepath.Dir(d) {
		if _, err := os.Lstat(filepath.Join(d, Marker)); err == nil {
			return nil, fmt.Errorf("%s forbids sending this tree", filepath.Join(d, Marker))
		}
		if d == filepath.Dir(d) {
			break
		}
	}
	id := line(git(dir, "config", "--get", "remote.origin.url"))
	if id == "" {
		id = line(git(dir, "rev-parse", "--path-format=absolute", "--git-common-dir"))
	}
	r.Key = CleanURL(id)
	r.Project = strings.TrimSuffix(path.Base(strings.TrimSuffix(r.Key, "/.git")), ".git")
	return r, nil
}

// CleanURL drops credentials and spelling differences from a remote URL.
func CleanURL(u string) string {
	u = strings.TrimSuffix(strings.TrimSpace(u), "/")
	if _, rest, ok := strings.Cut(u, "://"); ok {
		u = rest
		if host, p, ok := strings.Cut(u, "/"); ok {
			if i := strings.LastIndex(host, "@"); i >= 0 {
				host = host[i+1:]
			}
			u = host + "/" + p
		}
	} else if i := strings.Index(u, "@"); i >= 0 && !strings.HasPrefix(u, "/") {
		u = strings.Replace(u[i+1:], ":", "/", 1)
	}
	return strings.TrimSuffix(u, ".git")
}

// CacheKey names the package cache of one project on one image.
func CacheKey(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(h[:16])
}

type Options struct {
	Exclude  []string // paths or directories left out
	Allow    []string // exact paths of committed files that only look like secrets
	MaxBytes int64
}

type Summary struct {
	Files   int
	Bytes   int64
	Allowed []Finding
	Marked  []string // directories left out because of Marker
	Left    int
	Large   []File // regular files of at least LargeFile bytes
	Pieces  []Piece
}

// LargeFile is the size from which a file is worth asking a server about before sending it.
const LargeFile = 32 << 10

// File is one regular file as it went into the archive.
type File struct {
	Path string
	Sum  string // sha256 of the content
	Size int64
	Mode fs.FileMode
	Unix int64
}

// SecretError lists the files that stopped a snapshot.
type SecretError struct{ Findings []Finding }

func (e *SecretError) Error() string {
	var b strings.Builder
	b.WriteString("refusing to send files that look like secrets:")
	for i, f := range e.Findings {
		if i == 20 {
			fmt.Fprintf(&b, "\n  … and %d more", len(e.Findings)-20)
			break
		}
		fmt.Fprintf(&b, "\n  %s: %s", f.Path, f.What)
		if f.Live {
			b.WriteString(" (can only be left out)")
		}
	}
	b.WriteString("\nLeave them out with --exclude PATH. A committed test fixture can be sent with --allow PATH. Add --remember to keep the choice for this project.")
	return b.String()
}

// Snapshot writes the current tree, uncommitted work included, as tar.gz. What is
// scanned is exactly what is written: each file is read once.
func Snapshot(w io.Writer, root string, o Options) (*Summary, error) {
	files, err := list(root, "")
	if err != nil {
		return nil, err
	}
	allow := map[string]bool{}
	for _, a := range o.Allow {
		allow[path.Clean(filepath.ToSlash(a))] = true
	}
	committed := map[string]bool{}
	if len(allow) > 0 {
		if err := addCommitted(committed, root, ""); err != nil {
			return nil, err
		}
	}
	marked := map[string]bool{}
	var isMarked func(d string) bool
	isMarked = func(d string) bool {
		if d == "." {
			return false // FindRepo has looked at the top
		}
		m, known := marked[d]
		if !known {
			if m = isMarked(path.Dir(d)); !m {
				if _, err := os.Lstat(filepath.Join(root, d, Marker)); err == nil {
					m = true
				}
			}
			marked[d] = m
		}
		return m
	}
	left := map[string]bool{}
	sum := &Summary{}
	var bad []Finding
	report := func(f Finding) {
		if !f.Live && allow[f.Path] && committed[f.Path] {
			sum.Allowed = append(sum.Allowed, f)
			return
		}
		if allow[f.Path] && !committed[f.Path] {
			f.What += "; --allow only works for files committed as they are"
		}
		bad = append(bad, f)
	}
	gz, _ := gzip.NewWriterLevel(w, gzip.BestSpeed)
	tw := tar.NewWriter(gz)
	buf := make([]byte, 1<<20)
	cut := &cutter{}
	for _, rel := range files {
		if rel == "berth-out" || strings.HasPrefix(rel, "berth-out/") {
			continue // files collected from earlier tasks
		}
		if excluded(rel, o.Exclude) {
			sum.Left++
			continue
		}
		if d := path.Dir(rel); isMarked(d) {
			for isMarked(path.Dir(d)) {
				d = path.Dir(d)
			}
			if !left[d] {
				left[d] = true
				sum.Marked = append(sum.Marked, d)
			}
			continue
		}
		p := filepath.Join(root, filepath.FromSlash(rel))
		fi, err := os.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			continue // deleted but still in the index
		}
		if err != nil {
			return nil, err
		}
		if what, ok := NameFinding(rel); ok {
			report(Finding{Path: rel, What: what})
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			link, err := os.Readlink(p)
			if err != nil {
				return nil, err
			}
			if err := tw.WriteHeader(header(fi, rel, link)); err != nil {
				return nil, err
			}
			sum.Files++
			continue
		}
		if !fi.Mode().IsRegular() {
			continue
		}
		f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			return nil, err
		}
		if fi, err = f.Stat(); err != nil {
			f.Close()
			return nil, err
		}
		if sum.Bytes += fi.Size(); o.MaxBytes > 0 && sum.Bytes > o.MaxBytes {
			f.Close()
			return nil, fmt.Errorf("the tree is larger than %d MB (at %s): leave big files out with --exclude, or raise --max-tree", o.MaxBytes>>20, rel)
		}
		s := &scanner{}
		err = tw.WriteHeader(header(fi, rel, ""))
		if err == nil {
			var n int64
			h := cut.hash()
			if fi.Size() >= LargeFile {
				h = sha256.New()
			}
			n, err = io.CopyBuffer(struct{ io.Writer }{io.MultiWriter(tw, s, h)}, struct{ io.Reader }{io.LimitReader(f, fi.Size())}, buf)
			if err == nil && n < fi.Size() {
				err = fmt.Errorf("%s changed while it was read, try again", rel)
			}
			if n < LargeFile {
				cut.add(rel, n)
			} else {
				f := File{rel, hex.EncodeToString(h.Sum(nil)), n, fi.Mode().Perm(), fi.ModTime().Unix()}
				sum.Large = append(sum.Large, f)
				cut.done = append(cut.done, Piece{f.Sum, n, []string{rel}})
			}
		}
		f.Close()
		if err != nil {
			return nil, err
		}
		if s.found {
			report(Finding{Path: rel, What: "contains " + article(s.what), Live: s.live})
		}
		sum.Files++
	}
	if len(bad) > 0 {
		return nil, &SecretError{bad}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	cut.end()
	sum.Pieces = cut.done
	return sum, gz.Close()
}

func article(s string) string {
	if strings.ContainsRune("aeiouAEO", rune(s[0])) {
		return "an " + s
	}
	return "a " + s
}

func excluded(rel string, ex []string) bool {
	for _, e := range ex {
		e = path.Clean(filepath.ToSlash(e))
		if rel == e || strings.HasPrefix(rel, e+"/") {
			return true
		}
	}
	return false
}

// addCommitted collects the files that are in the last commit exactly as they are on
// disk, submodules included.
func addCommitted(m map[string]bool, root, prefix string) error {
	dir := filepath.Join(root, prefix)
	out, err := git(dir, "ls-tree", "-r", "-z", "HEAD")
	if err != nil {
		return err
	}
	changed, err := git(dir, "diff", "-z", "--name-only", "HEAD")
	if err != nil {
		return err
	}
	for _, l := range strings.Split(string(out), "\x00") {
		meta, f, ok := strings.Cut(l, "\t")
		if !ok {
			continue
		}
		if strings.HasPrefix(meta, "160000 ") {
			if _, err := os.Lstat(filepath.Join(dir, f, ".git")); err == nil {
				if err := addCommitted(m, root, path.Join(prefix, f)); err != nil {
					return err
				}
			}
			continue
		}
		m[path.Join(prefix, f)] = true
	}
	for _, f := range strings.Split(string(changed), "\x00") {
		if f != "" {
			delete(m, path.Join(prefix, f))
		}
	}
	return nil
}

// outerIgnored drops what the outer repository ignores inside the nested one at dir/f,
// unless the nested one tracks it. All paths in sub start with prefix.
func outerIgnored(dir, prefix, f string, sub []string) ([]string, error) {
	var in strings.Builder
	for _, s := range sub {
		in.WriteString("./" + strings.TrimPrefix(strings.TrimPrefix(s, prefix), "/") + "\x00")
	}
	cmd := exec.Command("git", "-C", dir, "-c", "core.fsmonitor=false", "check-ignore", "--no-index", "-z", "--stdin")
	cmd.Stdin = strings.NewReader(in.String())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if cmd.ProcessState != nil && cmd.ProcessState.ExitCode() == 1 || err == nil && len(out) == 0 {
		return sub, nil // nothing is ignored
	}
	if err != nil {
		return nil, fmt.Errorf("git check-ignore: %s", strings.TrimSpace(stderr.String()))
	}
	drop := map[string]bool{}
	for _, p := range strings.Split(string(out), "\x00") {
		drop[path.Join(prefix, p)] = true
	}
	tracked, err := git(filepath.Join(dir, f), "ls-files", "-z", "--cached")
	if err != nil {
		return nil, err
	}
	for _, p := range strings.Split(string(tracked), "\x00") {
		delete(drop, path.Join(prefix, f, p))
	}
	return slices.DeleteFunc(sub, func(s string) bool { return drop[s] }), nil
}

// list returns tracked and unignored files, submodules included.
func list(root, prefix string) ([]string, error) {
	dir := filepath.Join(root, prefix)
	out, err := git(dir, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var files []string
	for _, f := range strings.Split(string(out), "\x00") {
		f = strings.TrimSuffix(f, "/")
		if f == "" || seen[f] {
			continue
		}
		seen[f] = true
		rel := path.Join(prefix, f)
		if fi, err := os.Lstat(filepath.Join(root, rel)); err == nil && fi.IsDir() {
			// A submodule or a nested repository. An empty one was never checked out.
			if _, err := os.Lstat(filepath.Join(root, rel, ".git")); err != nil {
				continue
			}
			sub, err := list(root, rel)
			if err != nil {
				return nil, err
			}
			if sub, err = outerIgnored(dir, prefix, f, sub); err != nil {
				return nil, err
			}
			files = append(files, sub...)
			continue
		}
		files = append(files, rel)
	}
	sort.Strings(files)
	return files, nil
}
