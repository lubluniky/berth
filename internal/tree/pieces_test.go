package tree

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func names(t *testing.T, dir string) (l []string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		l = append(l, e.Name())
	}
	return
}

func put(t *testing.T, p, content string, age time.Duration) {
	t.Helper()
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(p, time.Now(), time.Now().Add(-age))
}

// parcel packs a small repository. thin gives what travels when the server has these pieces.
func parcel(t *testing.T) (sums []string, thin func(have ...string) *bytes.Reader) {
	t.Helper()
	dir := t.TempDir()
	if out, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	put(t, filepath.Join(dir, "README.md"), "read me", 400*time.Hour)
	put(t, filepath.Join(dir, ".gitignore"), "out\n", 400*time.Hour)
	put(t, filepath.Join(dir, "big"), strings.Repeat("0123456789", 5000), 400*time.Hour)
	var whole bytes.Buffer
	sum, err := Snapshot(&whole, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range sum.Pieces {
		sums = append(sums, p.Sum)
	}
	return sums, func(have ...string) *bytes.Reader {
		m := map[string]bool{}
		for _, h := range have {
			m[h] = true
		}
		var b bytes.Buffer
		if err := Thin(&b, bytes.NewReader(whole.Bytes()), sum.Pieces, m); err != nil {
			t.Fatal(err)
		}
		return bytes.NewReader(b.Bytes())
	}
}

var parcelNames = []string{".gitignore", "README.md", "big"}

// Another task has made the store a link to where the tree is.
func TestAStoreThatIsALink(t *testing.T) {
	sums, thin := parcel(t)
	for name, link := range map[string]func(cache, work string) error{
		"files": func(c, w string) error { return os.Symlink(w, filepath.Join(c, StorePath)) },
		"above": func(c, w string) error {
			os.Remove(filepath.Join(c, ".berth"))
			return os.Symlink(w, filepath.Join(c, ".berth"))
		},
		"inside": func(c, w string) error {
			put(t, filepath.Join(c, "npm/x"), "x", 400*time.Hour)
			return os.Symlink("../npm", filepath.Join(c, StorePath))
		},
		"not a thing": func(c, w string) error { return os.WriteFile(filepath.Join(c, StorePath), nil, 0o644) },
	} {
		t.Run(name, func(t *testing.T) {
			cache, work := t.TempDir(), t.TempDir()
			put(t, filepath.Join(work, "files/mine"), "of the task", 400*time.Hour)
			_ = os.Mkdir(filepath.Join(cache, ".berth"), 0o755)
			if err := link(cache, work); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				var have bytes.Buffer
				if err := Have(strings.NewReader(strings.Join(sums, "\n")+"\n"), &have, cache); err != nil {
					t.Fatal(err)
				}
				var got []string
				for i, c := range have.String() {
					if c == '1' {
						got = append(got, sums[i])
					}
				}
				if err := Lay(thin(got...), work, cache); err != nil {
					t.Fatal(err)
				}
				if l := names(t, work); !slices.Equal(l, []string{".gitignore", "README.md", "big", "files"}) {
					t.Fatalf("the tree has %q", l)
				}
				if l := names(t, filepath.Join(work, "files")); !slices.Equal(l, []string{"mine"}) {
					t.Fatalf("the store works in the tree: %q", l)
				}
			}
			if l := names(t, filepath.Join(cache, StorePath)); len(l) != len(sums) {
				t.Errorf("the store did not heal: %q", l)
			}
			if _, err := os.Stat(filepath.Join(cache, "npm/x")); name == "inside" && err != nil {
				t.Error(err)
			}
		})
	}
}

// The name of the store changes hands while a task works with it.
func TestAStoreIsReplacedMeanwhile(t *testing.T) {
	cache, work := t.TempDir(), t.TempDir()
	store, err := openStore(cache)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	at := filepath.Join(cache, StorePath)
	old := strings.Repeat("a", 64)
	put(t, filepath.Join(at, old), "x", 400*time.Hour)
	put(t, filepath.Join(work, old), "x", 400*time.Hour)
	if err := os.Rename(at, at+"-away"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(work, at); err != nil {
		t.Fatal(err)
	}
	tidy(store, time.Now())
	if l := names(t, work); len(l) != 1 {
		t.Errorf("cleaned up in the tree, left %q", l)
	}
	if l := names(t, at+"-away"); len(l) != 0 {
		t.Errorf("did not clean up in the store: %q", l)
	}
}

func TestStoreStaysSmall(t *testing.T) {
	cache, now := t.TempDir(), time.Now()
	store, err := openStore(cache)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	dir := filepath.Join(cache, StorePath)
	sum := func(c string) string { return strings.Repeat(c, 64) }
	for name, f := range map[string]struct {
		size int64
		age  time.Duration
	}{
		sum("a"): {10, time.Minute}, sum("b"): {10, 73 * time.Hour}, ".new-old": {10, 2 * time.Hour}, ".new-now": {10, time.Minute},
		sum("c"): {600 << 20, time.Hour}, sum("d"): {600 << 20, 2 * time.Hour}, sum("e"): {10, 3 * time.Hour},
		// Not of the store, however it came there.
		"README.md": {10, 400 * time.Hour}, ".gitignore": {10, 400 * time.Hour}, sum("a") + "-d": {10, 400 * time.Hour},
	} {
		p := filepath.Join(dir, name)
		put(t, p, "", 0)
		if err := os.Truncate(p, f.size); err != nil { // takes no room
			t.Fatal(err)
		}
		_ = os.Chtimes(p, now, now.Add(-f.age))
	}
	tidy(store, now)
	if left, want := names(t, dir), []string{".gitignore", ".new-now", "README.md", sum("a"), sum("a") + "-d", sum("c")}; !slices.Equal(left, want) {
		t.Errorf("%q, want %q", left, want)
	}
}

// A task has changed the rights of the store or of a piece. That costs one sending.
func TestAStoreWithoutRights(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may do everything")
	}
	sums, thin := parcel(t)
	ask := strings.Join(sums, "\n") + "\n"
	for name, spoil := range map[string]func(dir string) error{
		"directory": func(d string) error { return os.Chmod(d, 0o555) },
		"closed":    func(d string) error { return os.Chmod(d, 0) },
		"piece":     func(d string) error { return os.Chmod(filepath.Join(d, sums[0]), 0) },
	} {
		for _, mend := range []bool{false, true} { // in the same box, and at the start of the next
			cache, work := t.TempDir(), t.TempDir()
			dir := filepath.Join(cache, StorePath)
			if err := Lay(thin(), work, cache); err != nil {
				t.Fatal(err)
			}
			if err := spoil(dir); err != nil {
				t.Fatal(err)
			}
			if mend && name == "directory" {
				_ = os.Chmod(dir, 0o755) // only root could empty it
				_ = os.Chmod(filepath.Join(cache, ".berth"), 0o755)
			}
			if mend {
				if err := MendStore(cache, os.Getuid()); err != nil && name != "closed" {
					t.Errorf("%s: %v", name, err)
				}
			}
			var first, then bytes.Buffer
			if err := Have(strings.NewReader(ask), &first, cache); err != nil {
				t.Errorf("%s: %v", name, err)
				continue
			}
			var got []string
			for i, c := range first.String() {
				if c == '1' {
					got = append(got, sums[i])
				}
			}
			if err := Lay(thin(got...), work, cache); err != nil {
				t.Errorf("%s: %v", name, err)
			}
			if err := Have(strings.NewReader(ask), &then, cache); err != nil || strings.Contains(then.String(), "0") {
				t.Errorf("%s: still missing after a sending: %s, %v", name, then.String(), err)
			}
		}
	}
	// What setup throws away: a store of somebody else.
	cache := t.TempDir()
	put(t, filepath.Join(cache, StorePath, sums[0]), "x", 0)
	if err := MendStore(cache, os.Getuid()+1); err != nil {
		t.Fatal(err)
	}
	if l := names(t, cache); len(l) != 0 {
		t.Errorf("%q is left", l)
	}
}

// atEnd does something when everything has been read.
type atEnd struct {
	io.Reader
	do func()
}

func (a *atEnd) Read(p []byte) (int, error) {
	n, err := a.Reader.Read(p)
	if err == io.EOF && a.do != nil {
		a.do()
		a.do = nil
	}
	return n, err
}

// A command beside the push writes into a file as soon as it is there.
func TestACommandChangesAFreshFile(t *testing.T) {
	sums, thin := parcel(t)
	cache, work := t.TempDir(), t.TempDir()
	if err := Lay(thin(), work, cache); err != nil {
		t.Fatal(err)
	}
	r := &atEnd{thin(sums...), func() { put(t, filepath.Join(work, "big"), "changed", 0) }}
	if err := Lay(r, work, cache); err != nil {
		t.Errorf("a good piece was taken for a bad one: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(work, "big")); string(b) != "changed" {
		t.Error("the test did not change the file in time")
	}
	if l := names(t, filepath.Join(cache, StorePath)); len(l) != len(sums) {
		t.Errorf("%d of %d pieces are left", len(l), len(sums))
	}
	// A piece that is really bad is noticed all the same.
	put(t, filepath.Join(cache, StorePath, sums[0]), "evil", 0)
	if err := Lay(thin(sums...), work, cache); err == nil {
		t.Error("a bad piece went into the tree")
	}
}

// What Fill makes is the whole archive. When a piece is bad it ends in the middle, and
// whoever unpacks it must notice.
func TestFill(t *testing.T) {
	sums, thin := parcel(t)
	cache := t.TempDir()
	if err := Lay(thin(), t.TempDir(), cache); err != nil {
		t.Fatal(err)
	}
	fill := func(dir string) (error, error) {
		var out bytes.Buffer
		err := Fill(&out, thin(sums...), cache)
		return err, Unpack(&out, dir, UnpackOptions{Symlinks: true})
	}
	dir := t.TempDir()
	if err, err2 := fill(dir); err != nil || err2 != nil || !slices.Equal(names(t, dir), parcelNames) {
		t.Fatal(err, err2, names(t, dir))
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "big")); string(b) != strings.Repeat("0123456789", 5000) {
		t.Errorf("%d bytes", len(b))
	}
	for _, sum := range sums {
		p := filepath.Join(cache, StorePath, sum)
		good, _ := os.ReadFile(p)
		bad := bytes.Clone(good)
		bad[len(bad)-1] ^= 1
		for _, b := range [][]byte{bad, good[1:], nil} {
			_ = os.WriteFile(p, b, 0o644)
			if err, err2 := fill(t.TempDir()); err == nil || err2 == nil {
				t.Errorf("a bad piece of %d bytes: %v, %v", len(b), err, err2)
			}
		}
		_ = os.WriteFile(p, good, 0o644)
	}
	// A byte that has changed on the way: in the content, and in the sum at the end.
	whole, _ := io.ReadAll(thin())
	for _, at := range []int{len(whole) / 2, len(whole) - 6} {
		b := bytes.Clone(whole)
		b[at] ^= 1
		var out bytes.Buffer
		err := Fill(&out, bytes.NewReader(b), cache)
		if err2 := Unpack(&out, t.TempDir(), UnpackOptions{Symlinks: true}); err == nil || err2 == nil {
			t.Errorf("byte %d of %d has changed: %v, %v", at, len(whole), err, err2)
		}
	}
	// A link leads to what is no store, also inside the cache.
	_ = os.Rename(filepath.Join(cache, StorePath), filepath.Join(cache, "npm"))
	_ = os.Symlink("../npm", filepath.Join(cache, StorePath))
	var out bytes.Buffer
	if err := Held(strings.NewReader(sums[0]+"\n"), &out, cache); err != nil || out.String() != "0" {
		t.Errorf("through a link: %v %s", err, out.String())
	}
	if err, _ := fill(t.TempDir()); err == nil {
		t.Error("filled through a link")
	}
}
