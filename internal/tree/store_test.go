package tree

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// onStore gives a store on a disk with so much room, and a way to change that.
func onStore(t *testing.T, limit int64) (s *Store, dir string, free *int64) {
	t.Helper()
	dir, free = filepath.Join(t.TempDir(), "trees"), new(int64)
	*free = 1 << 40
	s, err := OpenStore(dir, limit)
	if err != nil {
		t.Fatal(err)
	}
	<-s.counted
	s.space = func() (int64, int64) { return *free, 1 << 20 }
	return
}

func sumOf(c string) string { h := sha256.Sum256([]byte(c)); return hex.EncodeToString(h[:]) }

// pieces writes contents the way Pour does.
func pieces(l ...string) *bytes.Buffer {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	for _, c := range l {
		fmt.Fprintf(z, "%s %d\n%s", sumOf(c), len(c), c)
	}
	z.Close()
	return &b
}

func has(t *testing.T, h *Shelf, l ...string) string {
	t.Helper()
	var ask strings.Builder
	for _, c := range l {
		fmt.Fprintf(&ask, "%s %d\n", sumOf(c), len(c))
	}
	a, err := h.Ask(t.Context(), strings.NewReader(ask.String()), Question{})
	if err != nil {
		t.Fatal(err)
	}
	return string(a.Have)
}

func age(t *testing.T, h *Shelf, c string, d time.Duration) {
	t.Helper()
	at := time.Now().Add(-d)
	if err := os.Chtimes(h.path(sumOf(c)), at, at); err != nil {
		t.Fatal(err)
	}
}

// whole reads the store anew: what it counts must be what is there, and nothing else.
func whole(t *testing.T, s *Store) {
	t.Helper()
	n, err := OpenStore(s.dir, s.limit)
	if err != nil {
		t.Fatal(err)
	}
	<-n.counted
	used, l := s.Used()
	if u, m := n.Used(); u != used || m != l {
		t.Errorf("%d bytes in %d pieces are counted, %d in %d are there", used, l, u, m)
	}
}

func TestShelvesAreApart(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	shared, a, b := s.Shared(), s.Shelf(strings.Repeat("a", 32)), s.Shelf(strings.Repeat("b", 32))
	if err := errors.Join(shared.Take(pieces("ours")), a.Take(pieces("of a")), b.Take(pieces("of b"))); err != nil {
		t.Fatal(err)
	}
	for h, want := range map[*Shelf]string{shared: "100", a: "010", b: "001"} {
		if got := has(t, h, "ours", "of a", "of b"); got != want {
			t.Errorf("%s has %s instead of %s", h.dir, got, want)
		}
	}
	// Naming a piece of another shelf in the archive does not bring it either.
	sums, thin := parcel(t)
	if err := a.Take(pieces("x")); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := a.Fill(&out, thin(sums...)); err == nil {
		t.Error("a tree out of pieces that are not on the shelf")
	}
	whole(t, s)
}

func TestOnlyWhatIsRightGetsAName(t *testing.T) {
	s, dir, _ := onStore(t, 1<<30)
	h := s.Shared()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	fmt.Fprintf(z, "%s 5\nwrong%s 4\ngood%s 100\nhalf", sumOf("right"), sumOf("good"), sumOf("half of it"))
	z.Close()
	if err := h.Take(&b); err == nil {
		t.Error("the end in the middle of a piece was not noticed")
	}
	if got := has(t, h, "right", "good"); got != "01" {
		t.Error(got)
	}
	if l := names(t, dir); len(l) != 1 {
		t.Errorf("more than one piece is there: %q", l)
	}
	for _, l := range []string{"../../etc/passwd 3\nabc", sumOf("a") + " -1\n", sumOf("a") + "\n", sumOf("a") + " 99999999999999999\n", strings.Repeat("x", 9000)} {
		b.Reset()
		z.Reset(&b)
		_, _ = io.WriteString(z, l)
		z.Close()
		if err := h.Take(&b); err == nil {
			t.Errorf("%.40q was taken", l)
		}
	}
	if fi, _ := os.Stat(dir); fi.Mode().Perm() != 0o700 {
		t.Error("others can look into the store:", fi.Mode())
	}
	whole(t, s)
}

// What came before a break stays, and nothing of the rest.
func TestTakeIsCutOff(t *testing.T) {
	s, dir, _ := onStore(t, 1<<30)
	one, two := strings.Repeat("1", 300<<10), string(bytes.Repeat([]byte("2"), 300<<10))
	b := pieces(one, two)
	if err := s.Shared().Take(io.LimitReader(b, int64(b.Len())*3/4)); err == nil {
		t.Error("no error")
	}
	if got := has(t, s.Shared(), one, two); got != "10" {
		t.Error(got)
	}
	// The agent was killed in the middle.
	put(t, filepath.Join(dir, newPrefix+"X"), "half", 0)
	whole(t, s)
	if _, err := os.Lstat(filepath.Join(dir, newPrefix+"X")); err == nil {
		t.Error("a half stays for ever")
	}
}

func TestTheStoreHasALimit(t *testing.T) {
	const each = 100 << 10
	c := func(i int) string { return strings.Repeat(string(rune('a'+i)), each) }
	s, _, _ := onStore(t, 10*onDisk(each))
	s.most = 1000
	h, other := s.Shared(), s.Shelf(strings.Repeat("c", 32))
	for i := range 10 {
		to := h
		if i == 1 {
			to = other // it goes in its turn, wherever it lies
		}
		if err := to.Take(pieces(c(i))); err != nil {
			t.Fatal(i, err)
		}
		age(t, to, c(i), time.Duration(20-i)*time.Hour)
	}
	if got := has(t, h, c(0)); got != "1" { // in use again
		t.Fatal(got)
	}
	if err := h.Take(pieces(c(10))); err != nil {
		t.Fatal(err)
	}
	if got := has(t, h, c(0), c(2), c(9), c(10)); got != "1011" || has(t, other, c(1)) != "0" {
		t.Errorf("%s: the oldest did not go, or another one did", got)
	}
	if _, err := os.Lstat(other.dir); err == nil {
		t.Error("an empty shelf stays")
	}
	if used, _ := s.Used(); used > s.limit {
		t.Errorf("%d bytes of %d", used, s.limit)
	}
	whole(t, s)
}

// Somebody may have been told a moment ago that a piece is there.
func TestWhatIsInUseStays(t *testing.T) {
	const each = 100 << 10
	s, _, _ := onStore(t, 4*onDisk(each))
	s.most = 1000
	var l []string
	for i := range 6 {
		l = append(l, strings.Repeat(string(rune('a'+i)), each))
	}
	err := s.Shared().Take(pieces(l...))
	if !errors.Is(err, ErrNoRoom) {
		t.Error(err)
	}
	if got := has(t, s.Shared(), l...); got != "111100" {
		t.Error(got)
	}
	whole(t, s)
	s, _, _ = onStore(t, 1<<30)
	s.most = 3
	if err := s.Shared().Take(pieces(l...)); !errors.Is(err, ErrNoRoom) || has(t, s.Shared(), l...) != "111000" {
		t.Error("more pieces than three:", err)
	}
}

func TestTheStoreHasALimitOfPieces(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	s.most = 20
	for i := range 40 {
		c := fmt.Sprint("piece ", i)
		if err := s.Shared().Take(pieces(c)); err != nil {
			t.Fatal(i, err)
		}
		age(t, s.Shared(), c, 2*time.Hour)
		if _, n := s.Used(); n > s.most {
			t.Fatal(n, "pieces")
		}
	}
	whole(t, s)
}

// The store is the first to give way when the disk gets short, with what is in use too.
func TestTheStoreGivesWay(t *testing.T) {
	const each = 100 << 10
	s, _, free := onStore(t, 1<<30)
	h := s.Shared()
	var l []string
	for i := range 8 {
		l = append(l, strings.Repeat(string(rune('a'+i)), each))
	}
	if err := h.Take(pieces(l...)); err != nil {
		t.Fatal(err)
	}
	*free = 0 // the reserve of a twentieth is 51 KB here
	s.Yield()
	if used, n := s.Used(); n != 7 {
		t.Errorf("%d pieces, %d bytes after one had to go", n, used)
	}
	a, err := h.Ask(t.Context(), strings.NewReader(sumOf("new")+" 102400\n"), Question{})
	if err != nil || a.Room != 0 && a.Room < 1<<10 {
		t.Error(a.Room, err)
	}
	*free = -100 << 20 // others are far over
	// What is asked for after it was looked at goes last, but it goes.
	var left []string
	for i, is := range has(t, h, l...) {
		if is == '1' {
			left = append(left, l[i])
			age(t, h, l[i], 20*time.Minute)
		}
	}
	buckets, turns := 0, 0
	for _, n := range names(t, h.dir) {
		if bucketRe.MatchString(n) {
			buckets++
		}
	}
	s.turn = func() {
		if turns++; turns == buckets {
			has(t, h, left...)
		}
	}
	if s.Yield(); turns < buckets {
		t.Error("nobody asked")
	}
	if used, n := s.Used(); used != 0 || n != 0 {
		t.Errorf("%d pieces, %d bytes", n, used)
	}
	if err := h.Take(pieces("more")); !errors.Is(err, ErrNoRoom) {
		t.Error(err)
	}
	whole(t, s)
}

func TestADiskThatFails(t *testing.T) {
	s, dir, _ := onStore(t, 1<<30)
	h := s.Shared()
	real := s.create
	s.create = func(name string) (*os.File, error) {
		f, err := real(name)
		if err == nil { // reading only: every write fails
			f.Close()
			f, err = os.Open(name)
		}
		return f, err
	}
	if err := h.Take(pieces("one", "two")); err == nil {
		t.Error("nothing was said about it")
	}
	s.create = func(string) (*os.File, error) { return nil, errors.New("no space left on device") }
	if err := h.Take(pieces("one")); err == nil {
		t.Error("nothing was said about it")
	}
	if used, n := s.Used(); used != 0 || n != 0 || len(names(t, dir)) != 0 {
		t.Errorf("%d bytes, %d pieces, %q", used, n, names(t, dir))
	}
	s.create = real
	if err := h.Take(pieces("one")); err != nil || has(t, h, "one") != "1" {
		t.Error("it did not recover:", err)
	}
	if _, err := OpenStore(filepath.Join(dir, sumOf("one")[:2], sumOf("one")), 1); err == nil {
		t.Error("a store where there is a file")
	}
}

// A piece is summed up on its way out, and one that is bad goes.
func TestFillLooksAtEveryPiece(t *testing.T) {
	sums, thin := parcel(t)
	for name, spoil := range map[string]func(p string) error{
		"changed": func(p string) error {
			b, _ := os.ReadFile(p)
			b[len(b)-1]++
			return os.WriteFile(p, b, 0o600)
		},
		"short": func(p string) error { return os.Truncate(p, 3) },
		"changed and longer": func(p string) error {
			b, _ := os.ReadFile(p)
			b[0]++
			return os.WriteFile(p, append(b, "more"...), 0o600)
		},
		"not to be read": func(p string) error { return errors.Join(os.Remove(p), os.Mkdir(p, 0o700)) },
		"gone":           os.Remove,
		"a link": func(p string) error {
			_ = os.Rename(p, p+"x")
			return os.Symlink(p+"x", p)
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, _, _ := onStore(t, 1<<30)
			h := s.Shared()
			if err := h.Take(pieces("out\nread me", strings.Repeat("0123456789", 5000))); err != nil {
				t.Fatal(err)
			}
			fill := func() error {
				var out bytes.Buffer
				err := h.Fill(&out, thin(sums...))
				if un := Unpack(&out, t.TempDir(), UnpackOptions{}); err != nil && un == nil {
					t.Error("the box takes what is left of it for a whole tree")
				} else if err == nil {
					err = un
				}
				return err
			}
			if err := fill(); err != nil {
				t.Fatal("a good store:", err)
			}
			if err := spoil(h.path(sums[len(sums)-1])); err != nil {
				t.Fatal(err)
			}
			if err := fill(); err == nil {
				t.Fatal("a tree out of a bad piece")
			}
			if fi, err := os.Stat(h.path(sums[len(sums)-1])); err == nil && name != "a link" {
				t.Error("it is still there:", fi.Size())
			}
		})
	}
}

// Beside the services of others the store writes no faster than tasks may, and what it has
// written and read is right all the same.
func TestAModestStore(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	s.Modest = true
	h, l := s.Shared(), []string{strings.Repeat("x", 40<<20)}
	for i := range 600 { // more than may be open at a time
		l = append(l, fmt.Sprint("small ", i))
	}
	at := time.Now()
	if err := h.Take(pieces(l...)); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(at); took < 700*time.Millisecond || took > time.Minute {
		t.Errorf("40 MB in %s", took)
	}
	// So slow that no disk can be taken for it.
	defer func(d time.Duration) { modestTime = d }(modestTime)
	modestTime = 12 * time.Second
	at = time.Now()
	if err := h.Take(pieces(strings.Repeat("y", modestStep/4))); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(at); took < 2900*time.Millisecond {
		t.Errorf("a quarter of a step in %s", took)
	}
	modestTime = 0
	if got := has(t, h, l...); strings.Contains(got, "0") {
		t.Error(got)
	}
	if err := h.Take(pieces("out\nread me", strings.Repeat("0123456789", 5000))); err != nil {
		t.Fatal(err)
	}
	sums, thin := parcel(t)
	var out bytes.Buffer
	if err := h.Fill(&out, thin(sums...)); err != nil {
		t.Fatal(err)
	}
	if err := Unpack(&out, t.TempDir(), UnpackOptions{}); err != nil {
		t.Error(err)
	}
	whole(t, s)
}

// Many at once bring the same, while old pieces go.
func TestManyAtOnce(t *testing.T) {
	s, dir, _ := onStore(t, 40*onDisk(1000))
	s.most = 1000
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 30 {
				c := strings.Repeat(string(rune('A'+(i+w/2)%50)), 1000)
				_ = s.Shared().Take(pieces(c))
				at := time.Now().Add(-2 * time.Hour)
				_ = os.Chtimes(s.Shared().path(sumOf(c)), at, at)
				if used, _ := s.Used(); used > s.limit {
					t.Errorf("%d bytes of %d", used, s.limit)
				}
			}
		})
	}
	wg.Wait()
	whole(t, s)
	for _, n := range names(t, dir) {
		if strings.HasPrefix(n, newPrefix) {
			t.Error("a half stays:", n)
		}
	}
}

// Whatever somebody does to the files, the count comes back to what is there, and does not
// stay on the wrong side for ever.
func TestTheCountFollowsTheDisk(t *testing.T) {
	s, dir, _ := onStore(t, 1<<30)
	h, l := s.Shared(), []string{strings.Repeat("a", 100<<10), strings.Repeat("b", 100<<10), strings.Repeat("c", 100<<10)}
	take := func() {
		t.Helper()
		if err := h.Take(pieces(l...)); err != nil {
			t.Fatal(err)
		}
	}
	take()
	spoil := []func(p string) error{
		func(p string) error { return os.Truncate(p, 1) },
		func(p string) error { return os.Truncate(p, 5<<20) },
		os.Remove,
	}
	for i, f := range spoil {
		if err := f(h.path(sumOf(l[i]))); err != nil {
			t.Fatal(err)
		}
	}
	take() // each is brought again
	whole(t, s)
	for i, f := range spoil {
		_ = f(h.path(sumOf(l[i])))
	}
	put(t, h.path(sumOf("from elsewhere")), "from elsewhere", 0)
	s.age(time.Now()) // nobody brings them, but it is looked through now and then
	whole(t, s)
	// All of it is gone. The next one begins anew.
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	take()
	if got := has(t, h, l...); got != "111" {
		t.Error(got)
	}
	whole(t, s)
}

// The same without a restart when only a question comes first: the disk below tells nothing of a
// directory that is not there.
func TestAStoreThatWasRemoved(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trees")
	s, err := OpenStore(dir, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	<-s.counted
	h := s.Shared()
	if err := h.Take(pieces("x")); err != nil {
		t.Fatal(err)
	}
	_ = os.RemoveAll(dir)
	if room, err := h.Have(strings.NewReader(sumOf("x")+" 1\n"), io.Discard); err != nil || room == 0 {
		t.Error(room, err)
	}
	if err := h.Take(pieces("x")); err != nil {
		t.Error(err)
	}
	whole(t, s)
}

// Room is made for what fits then, out of what was not in use for an hour.
func TestNothingGoesForNothing(t *testing.T) {
	const each = 100 << 10
	s, _, free := onStore(t, 5*onDisk(each))
	s.most = 100
	h, l := s.Shared(), []string{}
	for i := range 5 {
		l = append(l, strings.Repeat(string(rune('a'+i)), each))
	}
	if err := h.Take(pieces(l...)); err != nil {
		t.Fatal(err)
	}
	past := func() {
		age(t, h, l[0], 3*time.Hour)
		for i, c := range l[1:] {
			age(t, h, c, time.Duration(5+i)*time.Minute)
		}
	}
	past()
	there := func(want int, why string) {
		t.Helper()
		if _, n := s.Used(); n != want {
			t.Errorf("%s: %d pieces are left instead of %d", why, n, want)
		}
	}
	huge := fmt.Sprintf("%s %d\n%s %d\n", sumOf("huge"), 6*each, sumOf("giant"), 7*each)
	if room, err := h.Have(strings.NewReader(huge), io.Discard); err != nil || room > onDisk(each) {
		t.Error(room, err)
	}
	there(5, "two that never fit")
	if err := h.Take(pieces(strings.Repeat("h", 6*each))); !errors.Is(err, ErrNoRoom) {
		t.Error(err)
	}
	there(5, "the same, when it comes")
	// The disk is a little short, but the store may have what it has.
	*free = s.used + 1<<10 // of 1 MB, see onStore
	s.again = time.Time{}
	if err := h.Take(pieces(strings.Repeat("n", each))); err != nil && !errors.Is(err, ErrNoRoom) {
		t.Error(err)
	}
	if got := has(t, h, l[1:]...); got != "1111" {
		t.Error("in use minutes ago, and gone:", got)
	}
	if got := has(t, h, l[0]); got != "0" {
		t.Error("the only old one stays")
	}
	whole(t, s)
}

// While room is made, and while what is old goes, others go on. What they hear is there stays.
func TestMakingRoomHoldsUpNobody(t *testing.T) {
	for name, clean := range map[string]func(s *Store){
		"room": func(s *Store) { s.mu.Lock(); defer s.mu.Unlock(); s.sweepLocked(0, 0, false) },
		"age":  func(s *Store) { s.age(time.Now()) },
	} {
		t.Run(name, func(t *testing.T) {
			s, _, _ := onStore(t, 1<<30)
			h, l := s.Shared(), []string{}
			for i := range 1000 {
				l = append(l, fmt.Sprint("piece ", i))
			}
			if err := h.Take(pieces(l...)); err != nil {
				t.Fatal(err)
			}
			// They go in this order: the oldest first, or as they lie there.
			slices.SortFunc(l, func(a, b string) int { return strings.Compare(sumOf(a), sumOf(b)) })
			for i, c := range l {
				age(t, h, c, 100*time.Hour-time.Duration(i)*time.Second)
			}
			// Whenever others get their turn, one of them asks for the last piece that nobody has
			// asked for yet.
			var kept []string
			next, before, stages, late := len(l), len(l), 0, 0
			s.turn = func() {
				if !s.mu.TryLock() {
					t.Fatal("it is the turn of others, and they still have to wait")
				}
				s.mu.Unlock()
				_, n := s.Used()
				if before-n > sweepStep {
					t.Errorf("%d pieces went at once", before-n)
				}
				if n < before {
					stages++
				}
				before = n
				if next--; has(t, h, l[next]) == "1" {
					kept = append(kept, l[next])
				} else {
					late++
				}
			}
			clean(s)
			s.turn = func() {}
			if stages < 10 || len(kept) < 200 || late == 0 {
				t.Errorf("%d stages, %d were asked for in time and %d too late", stages, len(kept), late)
			}
			if got := has(t, h, kept...); strings.Contains(got, "0") {
				t.Errorf("%d of %d are gone after somebody heard that they are there", strings.Count(got, "0"), len(kept))
			}
			if _, n := s.Used(); n != len(kept) {
				t.Errorf("%d are left, %d were asked for", n, len(kept))
			}
			whole(t, s)
		})
	}
}

// The clock of the server was ahead for a while. What came or was asked for then has a mark that
// is still to come: it gives room when others need it, and goes in the end.
func TestAClockThatWasAhead(t *testing.T) {
	for _, by := range []time.Duration{30 * time.Minute, 2 * time.Hour, 24 * time.Hour, 365 * 24 * time.Hour} {
		t.Run(by.String(), func(t *testing.T) {
			s, _, _ := onStore(t, 40*onDisk(1000))
			s.most = 1000
			h, l := s.Shared(), []string{}
			for i := range 60 {
				l = append(l, fmt.Sprintf("%01000d", i))
			}
			fill := func() {
				t.Helper()
				if err := h.Take(pieces(l[:40]...)); err != nil {
					t.Fatal(err)
				}
				for _, c := range l[:40] {
					age(t, h, c, -by)
				}
			}
			fill()
			age(t, h, l[0], 2*time.Hour)
			if got := has(t, h, l[1]); got != "1" { // it has a right mark now
				t.Fatal(got)
			}
			age(t, h, l[2], -touchAfter/2) // so has this one: a question leaves it alone
			for i, c := range l[40:50] {
				if err := h.Take(pieces(c)); err != nil {
					t.Fatalf("piece %d: %v", i, err)
				}
			}
			if got := has(t, h, l[0], l[1]); got != "01" {
				t.Errorf("%s: the oldest did not go first, or what was asked for went", got)
			}
			s.mu.Lock()
			s.sweepLocked(0, 0, false)
			s.mu.Unlock()
			if got := has(t, h, l[:50]...); got != "011"+strings.Repeat("0", 37)+strings.Repeat("1", 10) {
				t.Errorf("not what is in use is left: %s", got)
			}
			whole(t, s)

			// How old they are nobody knows, so their three days begin when it is noticed.
			s.sweepAll(t)
			s.again = time.Time{} // more was asked for just now than there can be
			fill()
			now := time.Now()
			s.age(now)
			if err := h.Take(pieces(l[50:]...)); err != nil {
				t.Errorf("they do not give room after that: %v", err)
			}
			_, n := s.Used()
			if s.age(now.Add(70 * time.Hour)); n < 20 {
				t.Errorf("only %d are left", n)
			}
			if _, m := s.Used(); m != n {
				t.Errorf("%d of %d are left before their time", m, n)
			}
			s.age(now.Add(73 * time.Hour))
			if _, m := s.Used(); m != 0 {
				t.Errorf("%d stay for longer than three days", m)
			}
			whole(t, s)
		})
	}
}

func (s *Store) sweepAll(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	s.sweepLocked(0, 0, true)
	s.mu.Unlock()
	if _, n := s.Used(); n != 0 {
		t.Fatalf("%d are left", n)
	}
}

// A full store makes room for who asks: else he would hear for ever that nothing can be kept.
func TestRoomForWhoAsks(t *testing.T) {
	s, _, _ := onStore(t, 40*onDisk(1000))
	s.most = 1000
	h := s.Shared()
	for i := range 40 {
		c := fmt.Sprintf("%01000d", i)
		if err := h.Take(pieces(c)); err != nil {
			t.Fatal(err)
		}
		age(t, h, c, 2*time.Hour)
	}
	room, err := h.Have(strings.NewReader(sumOf("new")+" 5000\n"), io.Discard)
	if err != nil || room < onDisk(5000) {
		t.Error(room, err)
	}
}

// Who needs room while somebody else makes some waits for it, and is not sent away.
func TestTwoNeedRoom(t *testing.T) {
	s, _, _ := onStore(t, 40*onDisk(1000))
	s.most = 1000
	h := s.Shared()
	for i := range 40 {
		c := fmt.Sprintf("%01000d", i)
		if err := h.Take(pieces(c)); err != nil {
			t.Fatal(err)
		}
		age(t, h, c, 2*time.Hour)
	}
	var begun atomic.Bool
	second := make(chan error, 1)
	s.turn = func() {
		if begun.Swap(true) {
			return
		}
		go func() { second <- h.Take(pieces("second")) }()
		select { // so that it comes while room is made; if it is late it finds some
		case err := <-second:
			second <- err
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := h.Take(pieces("first")); err != nil {
		t.Error(err)
	}
	if err := <-second; err != nil || !begun.Load() {
		t.Error("the second one:", err)
	}
	if got := has(t, h, "first", "second"); got != "11" {
		t.Error(got)
	}
	whole(t, s)
}

// What is there already takes neither the disk nor room.
func TestNothingIsWrittenTwice(t *testing.T) {
	s, _, _ := onStore(t, 4*onDisk(1000))
	s.most = 1000
	h, l := s.Shared(), []string{}
	for i := range 4 {
		l = append(l, fmt.Sprintf("%01000d", i))
	}
	if err := h.Take(pieces(l...)); err != nil {
		t.Fatal(err)
	}
	s.create = func(string) (*os.File, error) { return nil, errors.New("it is written again") }
	if err := h.Take(pieces(l...)); err != nil {
		t.Error(err)
	}
}

// What could not be looked at is not gone: else the store would take more than it may.
func TestALookThatFails(t *testing.T) {
	s, dir, _ := onStore(t, 1<<30)
	h := s.Shared()
	if err := h.Take(pieces("one", "two", "three")); err != nil {
		t.Fatal(err)
	}
	used, n := s.Used()
	bucket := filepath.Dir(h.path(sumOf("one")))
	if err := errors.Join(os.Rename(bucket, dir+"-aside"), os.WriteFile(bucket, nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	s.age(time.Now())
	if u, m := s.Used(); u != used || m != n {
		t.Errorf("%d bytes in %d pieces are counted, not %d in %d", u, m, used, n)
	}
	if err := errors.Join(os.Remove(bucket), os.Rename(dir+"-aside", bucket)); err != nil {
		t.Fatal(err)
	}
	s.age(time.Now())
	whole(t, s)
}

// What disappears between the look and the answer is not there.
func TestTheAnswerIsTheLastWord(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h := s.Shared()
	if err := h.Take(pieces("x", "y")); err != nil {
		t.Fatal(err)
	}
	space := s.space
	s.space = func() (int64, int64) { _ = os.Remove(h.path(sumOf("x"))); return space() }
	if got := has(t, h, "x", "y"); got != "01" {
		t.Error(got)
	}
}

// What nobody has asked for in three days goes from every shelf, though there is room enough.
func TestWhatIsOldGoes(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h, other := s.Shared(), s.Shelf(strings.Repeat("c", 32))
	for _, x := range []*Shelf{h, other} {
		if err := x.Take(pieces("old", "young", "asked")); err != nil {
			t.Fatal(err)
		}
		age(t, x, "old", 73*time.Hour)
		age(t, x, "young", 71*time.Hour)
		age(t, x, "asked", 73*time.Hour)
		has(t, x, "asked")
	}
	s.Yield()
	for _, x := range []*Shelf{h, other} {
		if got := has(t, x, "old", "young", "asked"); got != "011" {
			t.Error(got)
		}
		age(t, x, "asked", 73*time.Hour)
	}
	s.Yield() // it is not looked through every time
	if _, n := s.Used(); n != 4 {
		t.Errorf("%d pieces", n)
	}
	s.aged = time.Now().Add(-61 * time.Minute)
	s.Yield()
	if _, n := s.Used(); n != 2 {
		t.Errorf("%d pieces an hour later", n)
	}
	whole(t, s)
}

// Have is Ask without anybody else.
func (h *Shelf) Have(r io.Reader, w io.Writer) (int64, error) {
	a, err := h.Ask(context.Background(), r, Question{})
	if err == nil {
		_, err = w.Write(a.Have)
	}
	return a.Room, err
}
