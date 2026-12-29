package client

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// boxes is an agent that really runs the scripts and really unpacks, in directories here.
type boxes struct {
	root   string
	mu     sync.Mutex
	logs   map[string][]byte
	pushed []int64
	before func(cmd string) // looks at a command, or at the name of a helper, before it runs
	n      int
	alone  bool // boxes have caches of their own (--no-cache)
	trees  bool // the agent takes pieces out of the cache of the project for them
	old    bool // an agent from before pieces and choices
	busy   bool // an old agent whose box runs a command
	choice *api.Choice
	store  *treeStore // nil: an agent that keeps no trees
}

func (b *boxes) work(id string) string { return filepath.Join(b.root, id) }

func (b *boxes) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/"), "/")
	switch {
	case p[0] == "trees" || p[len(p)-1] == "pieces" && r.URL.Query().Get("trees") != "":
		b.serveTrees(w, r)
	case r.Method == "GET" && p[0] == "log":
		b.mu.Lock()
		defer b.mu.Unlock()
		_, _ = w.Write(b.logs[p[1]])
	case p[0] == "box" && len(p) == 2 && r.Method == "GET":
		i := api.BoxInfo{Box: api.Box{ID: p[1], State: "idle"}}
		if !b.old {
			i.Choice = b.choice
		}
		_ = json.NewEncoder(w).Encode(i)
	case p[2] == "renew":
		fmt.Fprint(w, "{}")
	case p[2] == "exclude" && !b.old:
		var more []string
		_ = json.NewDecoder(r.Body).Decode(&more)
		if b.choice == nil {
			b.choice = &api.Choice{}
		}
		b.choice.Exclude = append(b.choice.Exclude, more...)
		fmt.Fprint(w, "{}")
	case b.old && (p[2] == "pieces" || p[2] == "exclude"):
		http.NotFound(w, r)
	case r.Method == "POST" && p[2] == "pieces":
		var out bytes.Buffer
		have := func() error { return tree.Have(r.Body, &out, b.cache()) }
		if b.trees && r.URL.Query().Get("store") != "" {
			have = func() error { return tree.Held(r.Body, &out, cacheOf()) }
		}
		if err := have(); err != nil {
			w.WriteHeader(500)
			_ = json.NewEncoder(w).Encode(api.Failf("internal", "%v", err))
			return
		}
		_ = json.NewEncoder(w).Encode(api.Pieces{Have: out.String()})
	case r.Method == "PUT":
		if r.URL.Query().Get("clean") == "1" {
			os.RemoveAll(b.work(p[1]))
		}
		_ = os.MkdirAll(b.work(p[1]), 0o755)
		n := &counted{r: r.Body}
		var err error
		if p[2] == "pieces" && b.trees && r.URL.Query().Get("store") != "" {
			pr, pw := io.Pipe()
			read := make(chan struct{})
			go func() {
				defer close(read)
				bw := bufio.NewWriterSize(pw, 64<<10)
				ferr := tree.Fill(bw, n, cacheOf())
				if ferr == nil {
					ferr = bw.Flush()
				}
				pw.CloseWithError(ferr)
			}()
			err = tree.Unpack(pr, b.work(p[1]), tree.UnpackOptions{Symlinks: true})
			pr.Close()
			<-read // it counts
		} else if p[2] == "pieces" {
			if b.before != nil {
				b.before("box-lay")
			}
			err = tree.Lay(n, b.work(p[1]), b.cache())
		} else {
			err = tree.Unpack(n, b.work(p[1]), tree.UnpackOptions{Symlinks: true})
		}
		b.mu.Lock()
		b.pushed = append(b.pushed, n.n) // what has failed has travelled too
		b.mu.Unlock()
		if err != nil {
			w.WriteHeader(500)
			_ = json.NewEncoder(w).Encode(api.Failf("internal", "%v", err))
			return
		}
		fmt.Fprint(w, "{}")
	case r.Method == "POST" && p[2] == "exec":
		var q api.ExecRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		if b.busy {
			w.WriteHeader(409)
			_ = json.NewEncoder(w).Encode(api.Failf("busy", "it already runs a command"))
			return
		}
		if b.before != nil {
			b.before(q.Command)
		}
		_ = os.MkdirAll(b.work(p[1]), 0o755)
		cmd := exec.Command("sh", "-c", q.Command)
		cmd.Dir = b.work(p[1])
		out, _ := cmd.CombinedOutput()
		b.mu.Lock()
		b.n++
		id := fmt.Sprintf("%s.%d", p[1], b.n)
		d, _ := json.Marshal(api.Done{ID: id, ExitCode: cmd.ProcessState.ExitCode()})
		b.logs[id] = append(frame(api.FrameStdout, out), frame(api.FrameExit, d)...)
		b.mu.Unlock()
		_ = json.NewEncoder(w).Encode(api.ExecReply{ID: id})
	}
}

// cache is what the box sees as its own: that of the project, or one that is empty.
func (b *boxes) cache() string {
	if b.alone {
		d, _ := os.MkdirTemp(b.root, "own-")
		return d
	}
	return cacheOf()
}

func cacheOf() string { return strings.TrimSuffix(storeDir, tree.StorePath) }

type counted struct {
	r io.Reader
	n int64
}

func (c *counted) Read(p []byte) (int, error) { n, err := c.r.Read(p); c.n += int64(n); return n, err }

// look describes every file of a tree: what it holds, its mode, its time, where it points.
func look(t *testing.T, dir string) map[string]string {
	t.Helper()
	m, err := lookDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func lookDir(dir string) (map[string]string, error) {
	m := map[string]string{}
	h := sha256.New()
	buf := make([]byte, 32<<10)
	var sum [sha256.Size]byte
	var hexBuf [sha256.Size * 2]byte
	hashFile := func(p string, fi fs.FileInfo) (string, error) {
		f, err := os.Open(p)
		if err != nil {
			return "", err
		}
		if fi == nil {
			fi, err = f.Stat()
			if err != nil {
				f.Close()
				return "", err
			}
		}
		h.Reset()
		_, err = io.CopyBuffer(h, f, buf)
		f.Close()
		if err != nil {
			return "", err
		}
		hex.Encode(hexBuf[:], h.Sum(sum[:0]))
		return fmt.Sprintf("%s %d %d %s", fi.Mode(), fi.ModTime().Unix(), fi.Size(), hexBuf[:]), nil
	}
	err := filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || p == dir {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		typ := e.Type()
		switch {
		case typ.IsDir():
			fi, err := e.Info()
			if err != nil {
				return err
			}
			m[rel] = "dir " + fi.Mode().String()
		case typ&fs.ModeSymlink != 0:
			l, err := os.Readlink(p)
			if err != nil {
				return err
			}
			m[rel] = "-> " + l
		case typ.IsRegular():
			v, err := hashFile(p, nil)
			if err != nil {
				return err
			}
			m[rel] = v
		default:
			fi, err := e.Info()
			if err != nil {
				return err
			}
			switch {
			case fi.IsDir():
				m[rel] = "dir " + fi.Mode().String()
			case fi.Mode()&fs.ModeSymlink != 0:
				l, err := os.Readlink(p)
				if err != nil {
					return err
				}
				m[rel] = "-> " + l
			default:
				v, err := hashFile(p, fi)
				if err != nil {
					return err
				}
				m[rel] = v
			}
		}
		return nil
	})
	return m, err
}

func hashSection(r io.ReaderAt, size int64) ([sha256.Size]byte, error) {
	h := sha256.New()
	buf := make([]byte, 32<<10)
	_, err := io.CopyBuffer(h, io.NewSectionReader(r, 0, size), buf)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum, err
}

func same(t *testing.T, got, want map[string]string) {
	t.Helper()
	for p, w := range want {
		if got[p] != w {
			t.Errorf("%s: got %.60q, want %.60q", p, got[p], w)
		}
	}
	for p := range got {
		if want[p] == "" {
			t.Errorf("%s should not be there", p)
		}
	}
}

type sendTest struct {
	t    *testing.T
	b    *boxes
	c    *Conn
	repo string
	// keeps are files from an earlier tree that a push without --clean leaves.
	keeps map[string]bool

	wantRoot  string
	wantSeq   int
	wantMu    sync.Mutex
	wantCache map[[sha256.Size]byte]map[string]string
}

func newSendTest(t *testing.T) *sendTest {
	if runtime.GOOS == "darwin" { // its touch knows no "-d @seconds"
		bin := t.TempDir()
		sh := "#!/bin/sh\n[ \"$1\" = -d ] || exec /usr/bin/touch \"$@\"\nexec /usr/bin/touch -t \"$(date -r \"${2#@}\" +%Y%m%d%H%M.%S)\" \"$3\"\n"
		if err := os.WriteFile(filepath.Join(bin, "touch"), []byte(sh), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("BERTH_SEND_ALL", "")
	old := storeDir
	storeDir = filepath.Join(t.TempDir(), tree.StorePath)
	t.Cleanup(func() { storeDir = old })
	b := &boxes{root: t.TempDir(), logs: map[string][]byte{}}
	s := &sendTest{t: t, b: b, c: fakeServer(t, b.ServeHTTP), repo: t.TempDir(), wantRoot: t.TempDir()}
	if out, err := exec.Command("git", "-C", s.repo, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	return s
}

// bothAgents runs a test against an agent of today and one from before pieces.
func bothAgents(t *testing.T, f func(t *testing.T, s *sendTest)) {
	for name, old := range map[string]bool{"now": false, "old": true} {
		t.Run(name, func(t *testing.T) {
			s := newSendTest(t)
			s.b.old = old
			f(t, s)
		})
	}
}

var bigCache struct {
	mu   sync.Mutex
	data [256]string
	last [256]uint32
}

// big is content that does not pack, so what travels can be told by its size.
func big(seed byte, n int) string {
	if n <= 0 {
		return ""
	}
	const maxCache = 8 << 20
	if n <= maxCache {
		bigCache.mu.Lock()
		s := bigCache.data[seed]
		if len(s) >= n {
			bigCache.mu.Unlock()
			return s[:n]
		}
		b := make([]byte, n)
		copy(b, s)
		x := bigCache.last[seed]
		if len(s) == 0 {
			x = uint32(seed) + 1
		}
		for i := len(s); i < n; i++ {
			x ^= x << 13
			x ^= x >> 17
			x ^= x << 5
			b[i] = byte(x) | 0x80
		}
		s = string(b)
		bigCache.data[seed] = s
		bigCache.last[seed] = x
		bigCache.mu.Unlock()
		return s
	}
	b, x := make([]byte, n), uint32(seed)+1
	for i := range b {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		b[i] = byte(x) | 0x80
	}
	return string(b)
}

func (s *sendTest) write(p, c string, mode fs.FileMode) {
	s.t.Helper()
	p = filepath.Join(s.repo, p)
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		s.t.Fatal(err)
	}
	_, err = f.WriteString(c)
	if err == nil {
		err = f.Chmod(mode)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		s.t.Fatal(err)
	}
}

// into sends the tree into a box and compares it with a tree that was sent whole. It
// returns how many bytes travelled.
func (s *sendTest) into(id string, clean bool) (sent int64) {
	s.t.Helper()
	o := &RunOptions{Cwd: s.repo, Image: "base", Quiet: true, NoCache: s.b.alone}
	if err := o.prepare(&Config{}); err != nil {
		s.t.Fatal(err)
	}
	defer o.snapshot.Close()
	fi, err := o.snapshot.Stat()
	if err != nil {
		s.t.Fatal(err)
	}
	snapSize := fi.Size()

	s.wantSeq++
	wantDir := filepath.Join(s.wantRoot, strconv.Itoa(s.wantSeq))
	type wantResult struct {
		m   map[string]string
		err error
	}
	wantCh := make(chan wantResult, 1)
	go func() {
		s.wantMu.Lock()
		hasCache := len(s.wantCache) > 0
		s.wantMu.Unlock()
		var sum [sha256.Size]byte
		if hasCache {
			var err error
			sum, err = hashSection(o.snapshot, snapSize)
			if err != nil {
				wantCh <- wantResult{err: err}
				return
			}
			s.wantMu.Lock()
			cached := s.wantCache[sum]
			s.wantMu.Unlock()
			if cached != nil {
				wantCh <- wantResult{m: cached}
				return
			}
		}
		if err := os.Mkdir(wantDir, 0o755); err != nil {
			wantCh <- wantResult{err: err}
			return
		}
		sr := io.NewSectionReader(o.snapshot, 0, snapSize)
		var r io.Reader = sr
		var h io.Writer
		var sha hash.Hash
		if !hasCache {
			sha = sha256.New()
			h = sha
			r = io.TeeReader(sr, h)
		}
		if err := tree.Unpack(r, wantDir, tree.UnpackOptions{Symlinks: true}); err != nil {
			wantCh <- wantResult{err: err}
			return
		}
		if sha != nil {
			if _, err := io.Copy(io.Discard, r); err != nil {
				wantCh <- wantResult{err: err}
				return
			}
			sha.Sum(sum[:0])
		}
		m, err := lookDir(wantDir)
		if err == nil {
			s.wantMu.Lock()
			if s.wantCache == nil {
				s.wantCache = map[[sha256.Size]byte]map[string]string{}
			}
			s.wantCache[sum] = m
			s.wantMu.Unlock()
		}
		wantCh <- wantResult{m: m, err: err}
	}()

	s.b.mu.Lock()
	s.b.pushed = nil
	s.b.mu.Unlock()
	sendErr := o.send(context.Background(), s.c, id, clean)
	var got map[string]string
	var gotErr error
	if sendErr == nil {
		s.b.mu.Lock()
		for _, n := range s.b.pushed {
			sent += n
		}
		s.b.mu.Unlock()
		got, gotErr = lookDir(s.b.work(id))
	}
	wres := <-wantCh
	if sendErr != nil {
		s.t.Fatal(sendErr)
	}
	if gotErr != nil {
		s.t.Fatal(gotErr)
	}
	if wres.err != nil {
		s.t.Fatal(wres.err)
	}
	for p := range s.keeps {
		if got[p] == "" {
			s.t.Errorf("%s is gone", p)
		}
		delete(got, p)
	}
	same(s.t, got, wres.m)
	return sent
}

func TestOnlyWhatIsMissingTravels(t *testing.T) { bothAgents(t, testOnlyWhatIsMissingTravels) }

func testOnlyWhatIsMissingTravels(t *testing.T, s *sendTest) {
	s.write("assets/a.bin", big(1, 600<<10), 0o644)
	s.write("assets/it's a \"$HOME\" file.bin", big(2, 400<<10), 0o644)
	s.write("-n/run me.sh", big(3, 400<<10), 0o755)
	s.write("twin", big(3, 400<<10), 0o644)
	s.write("src/main.go", "package main\n", 0o644)
	if err := os.Symlink("assets/a.bin", filepath.Join(s.repo, "link")); err != nil {
		t.Fatal(err)
	}
	if n := s.into("s-000001", false); n < 1400<<10 {
		t.Errorf("the first tree is %d bytes", n)
	}
	if n := s.into("s-000002", false); n > 64<<10 {
		t.Errorf("%d bytes for an unchanged tree", n)
	}
	// One file changed, one gone, one with another mode, one that is now a directory.
	s.write("assets/a.bin", big(4, 400<<10), 0o644)
	_ = os.Remove(filepath.Join(s.repo, "assets/it's a \"$HOME\" file.bin"))
	_ = os.Remove(filepath.Join(s.repo, "twin"))
	s.write("twin/inside", big(3, 400<<10), 0o755)
	s.write("src/main.go", "package other\n", 0o644)
	if n := s.into("s-000003", false); n < 350<<10 || n > 500<<10 {
		t.Errorf("%d bytes for one new file of 400 KB", n)
	}
	// The same box again, emptied first.
	if n := s.into("s-000001", true); n > 64<<10 {
		t.Errorf("%d bytes for a tree the server has", n)
	}
}

// Whatever happens to the store, the tree in the box is the right one.
func TestABadStoreCostsOnlyTime(t *testing.T) { bothAgents(t, testABadStoreCostsOnlyTime) }

func testABadStoreCostsOnlyTime(t *testing.T, s *sendTest) {
	s.write("a", big(1, 600<<10), 0o644)
	s.write("b", big(2, 600<<10), 0o644)
	s.into("s-000001", false)
	stored := func() []string {
		l, _ := filepath.Glob(filepath.Join(storeDir, "*"))
		return l
	}
	if l := stored(); len(l) != 2 {
		t.Fatalf("%q", l)
	}
	// Another task has written into a file.
	if err := os.WriteFile(stored()[0], []byte("evil"), 0o644); err != nil {
		t.Fatal(err)
	}
	if n := s.into("s-000002", false); n < 1<<20 {
		t.Errorf("%d bytes", n)
	}
	if l := stored(); len(l) != 1 {
		t.Errorf("the bad file is still there: %q", l)
	}
	s.into("s-000003", false)
	if n := s.into("s-000004", false); n > 64<<10 {
		t.Errorf("the store did not heal: %d bytes", n)
	}
	// The server drops the cache between the question and the use.
	s.b.before = func(cmd string) {
		if strings.Contains(cmd, "take()") || cmd == "box-lay" {
			os.RemoveAll(storeDir)
		}
	}
	s.into("s-000005", false)
	s.b.before = nil
	// No place for a store at all.
	os.RemoveAll(storeDir)
	if err := os.WriteFile(storeDir, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	s.into("s-000006", false)
}

func TestManyFillTheStoreAtOnce(t *testing.T) { bothAgents(t, testManyFillTheStoreAtOnce) }

func testManyFillTheStoreAtOnce(t *testing.T, s *sendTest) {
	for i := range 6 {
		s.write(fmt.Sprintf("f%d", i), big(byte(i), 256<<10), 0o644)
	}
	o := &RunOptions{Cwd: s.repo, Image: "base", Quiet: true}
	if err := o.prepare(&Config{}); err != nil {
		t.Fatal(err)
	}
	defer o.snapshot.Close()
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Go(func() {
			if err := o.send(context.Background(), s.c, fmt.Sprintf("s-10000%d", i), false); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	first := look(t, s.b.work("s-100000"))
	for i := 1; i < 6; i++ {
		same(t, look(t, s.b.work(fmt.Sprintf("s-10000%d", i))), first)
	}
	if l, _ := os.ReadDir(storeDir); len(l) != 6 {
		t.Errorf("%d files in the store", len(l))
	}
	if n := s.into("s-000009", false); n > 64<<10 {
		t.Errorf("%d bytes", n)
	}
}

// A script must fit into one argument, however many files there are.
func TestScriptsStayShort(t *testing.T) {
	o := &RunOptions{cacheKey: "k"}
	for i := range 5000 {
		o.large = append(o.large, tree.File{Path: fmt.Sprintf("some/longer/directory/name/file-%d.bin", i), Sum: strings.Repeat("a", 60) + fmt.Sprintf("%04d", i), Size: int64(40000 + i), Mode: 0o644})
	}
	l := o.storable()
	if len(l) < 100 || l[0].Size != 44999 {
		t.Fatalf("%d files, first %+v", len(l), l[0])
	}
	if n := max(len(askScript(l)), len(placeScript(l, nil))); n > 120<<10 {
		t.Errorf("a script of %d bytes", n)
	}
}

// A client that dies leaves nothing on the disk of this machine.
func TestNoTreeStaysBehind(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir, err := cacheDir()
	if err != nil {
		t.Fatal(err)
	}
	f, err := tempFile()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if l, _ := os.ReadDir(dir); len(l) != 0 {
		t.Errorf("%v while the file is in use", l)
	}
	dead := exec.Command("true")
	if err := dead.Run(); err != nil {
		t.Fatal(err)
	}
	gone, mine := fmt.Sprintf("tree-boat-%d-1", dead.Process.Pid), fmt.Sprintf("tree-boat-%d-1", os.Getpid())
	old, fresh := "tree-1.tgz", "tree-2.tgz"
	for _, n := range []string{gone, mine, old, fresh} {
		if err := os.Mkdir(filepath.Join(dir, n), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	past := time.Now().Add(-25 * time.Hour)
	_ = os.Chtimes(filepath.Join(dir, old), past, past)
	sweepSnapshots(dir)
	l, _ := os.ReadDir(dir)
	if len(l) != 2 || l[0].Name() != fresh || l[1].Name() != mine {
		t.Errorf("left: %v", l)
	}
}

func frame(kind byte, p []byte) []byte {
	var b bytes.Buffer
	_, _ = api.WriteFrame(&b, kind, p)
	return b.Bytes()
}
