package tree

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func quick(t *testing.T, d time.Duration) {
	old := carrySilence
	carrySilence = d
	t.Cleanup(func() { carrySilence = old })
}

// lots is content of 100 KB each: one alone is worth a sending.
func lots(from, n int) (l []string) {
	for i := range n {
		l = append(l, strings.Repeat(fmt.Sprintf("%07d\n", from+i), 100<<10/8))
	}
	return l
}

func asks(t *testing.T, h *Shelf, who string, wait time.Duration, l ...string) (string, Answer) {
	t.Helper()
	var ask strings.Builder
	for _, c := range l {
		fmt.Fprintf(&ask, "%s %d\n", sumOf(c), len(c))
	}
	a, err := h.Ask(t.Context(), strings.NewReader(ask.String()), Question{Wait: wait, Who: who, Box: "box-" + who, From: "mac"})
	if err != nil {
		return err.Error(), a
	}
	return string(a.Have), a
}

// later asks beside the test.
func later(t *testing.T, h *Shelf, who string, l ...string) chan string {
	c, over := make(chan string, 1), make(chan struct{})
	t.Cleanup(func() { <-over }) // the context of the test has ended by then
	go func() {
		defer close(over)
		have, _ := asks(t, h, who, 20*time.Second, l...)
		c <- have
	}()
	return c
}

func soon(t *testing.T, c chan string, within time.Duration, want string) {
	t.Helper()
	select {
	case got := <-c:
		if got != want {
			t.Errorf("%s instead of %s", got, want)
		}
	case <-time.After(within + 50*time.Millisecond):
		t.Errorf("still waits after %s", within)
	}
}

func still(t *testing.T, c chan string) {
	t.Helper()
	select {
	case got := <-c:
		t.Errorf("did not wait: %s", got)
	case <-time.After(3 * carryLook):
	}
}

// sends pours into the shelf as who, and says how to go on and how it ended.
func sends(h *Shelf, who string, l ...string) (w *io.PipeWriter, b []byte, end chan error) {
	pr, pw := io.Pipe()
	end = make(chan error, 1)
	y := h.Carry(who, pr)
	go func() {
		err := y.Take(y)
		y.Done()
		pr.CloseWithError(err)
		end <- err
	}()
	return pw, pieces(l...).Bytes(), end
}

// plain is pieces that takes as much as it holds, so half of it is half of them.
func plain(l ...string) []byte {
	var b bytes.Buffer
	z, _ := gzip.NewWriterLevel(&b, gzip.NoCompression)
	for _, c := range l {
		fmt.Fprintf(z, "%s %d\n%s", sumOf(c), len(c), c)
	}
	z.Close()
	return b.Bytes()
}

func TestOneCarriesForAll(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 4)
	if got, _ := asks(t, h, "a", time.Minute, l...); got != "0000" {
		t.Fatal(got)
	}
	got, a := asks(t, h, "b", 200*time.Millisecond, l...)
	if got != "2222" || a.By != "box-a" {
		t.Error(got, a.By)
	}
	if got, _ := asks(t, h, "", 0, l...); got != "0000" {
		t.Error("a client that knows nothing of it hears", got)
	}
	if got, _ := asks(t, s.Shelf(strings.Repeat("c", 32)), "c", time.Minute, l...); got != "0000" {
		t.Error("another shelf waits for this one:", got)
	}
	// Different pieces do not wait for each other, and one of both kinds gets on with his own.
	if got, _ := asks(t, h, "d", time.Minute, append(lots(10, 2), l[1])...); got != "002" {
		t.Error(got)
	}
	b, both := later(t, h, "b", l...), later(t, h, "", append(lots(10, 1), l[0])...)
	still(t, b)
	w, p, end := sends(h, "a", l...)
	_, _ = w.Write(p)
	w.Close()
	if err := <-end; err != nil {
		t.Error(err)
	}
	soon(t, b, 2*time.Second, "1111")
	still(t, both) // d has not come yet
	w, p, end = sends(h, "d", lots(10, 2)...)
	_, _ = w.Write(p)
	soon(t, both, 2*time.Second, "11") // though d is not at his end
	w.Close()
	if err := <-end; err != nil {
		t.Error(err)
	}
	if n, m := carried(s); n != 4 || m != 1 { // what c was told to bring
		t.Errorf("%d pieces are carried by %d", n, m)
	}
}

func carried(s *Store) (pieces, senders int) {
	s.carry.mu.Lock()
	defer s.carry.mu.Unlock()
	return len(s.carry.claims), len(s.carry.by)
}

// Whatever becomes of who carries, the next one goes on where he was.
func TestTheNextGoesOn(t *testing.T) {
	l := lots(0, 4)
	for name, c := range map[string]struct {
		within time.Duration
		stop   func(w *io.PipeWriter)
		begins bool
		want   string
	}{
		"cut off":         {time.Second, func(w *io.PipeWriter) { w.CloseWithError(io.ErrUnexpectedEOF) }, true, "1100"},
		"silent":          {4 * time.Second, func(*io.PipeWriter) {}, true, "1100"},
		"never began":     {4 * time.Second, nil, false, "0000"},
		"brought nothing": {time.Second, func(w *io.PipeWriter) { w.Close() }, true, "1100"},
	} {
		t.Run(name, func(t *testing.T) {
			quick(t, 2*time.Second)
			s, _, _ := onStore(t, 1<<30)
			h := s.Shared()
			asks(t, h, "a", time.Minute, l...)
			b, d := later(t, h, "b", l...), later(t, h, "d", l...)
			if c.begins {
				w, _, _ := sends(h, "a")
				defer w.Close()
				p := plain(l...)
				_, _ = w.Write(p[:len(p)/2+70<<10])
				still(t, b)
				still(t, d)
				c.stop(w)
			}
			// One goes on, not both.
			select {
			case got := <-b:
				b <- got
				soon(t, b, 0, c.want)
				still(t, d)
			case got := <-d:
				d <- got
				soon(t, d, 0, c.want)
				still(t, b)
			case <-time.After(c.within):
				t.Error("nobody goes on after", c.within)
			}
		})
	}
}

// A sender comes back after a silence in which another one went on. He is told, and waits.
func TestWhoWasSilentIsTold(t *testing.T) {
	quick(t, 600*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 4)
	asks(t, h, "a", time.Minute, l...)
	w, _, end := sends(h, "a")
	p := plain(l...)
	_, _ = w.Write(p[:len(p)/2+70<<10])
	time.Sleep(2 * carrySilence)
	select {
	case err := <-end:
		t.Fatal("nobody waits for him, and still he is ended:", err)
	default:
	}
	soon(t, later(t, h, "b", l...), time.Second, "1100")
	b, _, _ := sends(h, "b")
	defer b.Close()
	_, _ = b.Write(p[:10])
	_, _ = w.Write(p[len(p)/2+70<<10:])
	if err := <-end; !errors.Is(err, ErrTakenOver) {
		t.Error(err)
	}
	// He has finished the piece that he was at, and no more.
	_, _ = b.Write(p[10 : 80<<10]) // and the other one is not silent
	if got, a := asks(t, h, "a", 200*time.Millisecond, l...); got != "1112" || a.By != "box-b" {
		t.Error(got, a.By)
	}
	// So is one whose name is not known, which is a client from before: he may go on.
	w, p, end = sends(h, "z", l[3])
	_, _ = w.Write(p)
	w.Close()
	if err := <-end; err != nil {
		t.Error(err)
	}
}

// What the store itself takes its time for is not the silence of the sender.
func TestASlowDiskIsNoSilence(t *testing.T) {
	quick(t, 200*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 2)
	asks(t, h, "a", time.Minute, l...)
	y := h.Carry("a", strings.NewReader("0123456789"))
	b := later(t, h, "b", l...)
	buf := make([]byte, 5)
	for range 2 {
		if _, err := y.Read(buf); err != nil {
			t.Error(err)
		}
		time.Sleep(2 * carrySilence)
	}
	still(t, b)
	y.Done()
	soon(t, b, time.Second, "00")
}

// Nobody waits for what comes along with a tree, or for what the store cannot take.
func TestNotWorthWaitingFor(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h := s.Shared()
	asks(t, h, "a", time.Minute, "small")
	if got, _ := asks(t, h, "b", time.Minute, "small"); got != "0" {
		t.Error(got)
	}
	big := lots(0, 1)[0]
	asks(t, h, "a", time.Minute, big, "small", big)
	if n, _ := carried(s); n != 2 {
		t.Errorf("%d are carried", n)
	}
	at := time.Now()
	if got, _ := asks(t, h, "b", time.Minute, "small", "other"); got != "00" || time.Since(at) > time.Second {
		t.Error(got, time.Since(at))
	}
	// Asking anew is beginning anew.
	if got, _ := asks(t, h, "a", time.Minute, big); got != "0" {
		t.Error(got)
	}
	if n, m := carried(s); n != 1 || m != 1 {
		t.Error(n, m)
	}
	tight, _, _ := onStore(t, 150<<10)
	tight.most = 100
	l := lots(0, 3)
	asks(t, tight.Shared(), "a", time.Minute, l...)
	if got, _ := asks(t, tight.Shared(), "b", 200*time.Millisecond, l...); got != "200" {
		t.Error("who has room for one carries", got)
	}
}

func TestTheWaitingEnds(t *testing.T) {
	quick(t, 200*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 2)
	asks(t, h, "a", time.Minute, l...)
	y := h.Carry("a", strings.NewReader(""))
	defer y.Done()
	ask := strings.NewReader(fmt.Sprintf("%s %d\n", sumOf(l[0]), len(l[0])))
	at, goes := time.Now(), atomic.Bool{}
	goes.Store(true)
	time.AfterFunc(300*time.Millisecond, func() { goes.Store(false) })
	if a, err := h.Ask(t.Context(), ask, Question{Wait: time.Minute, Who: "b", From: "mac", Go: goes.Load}); err != nil || string(a.Have) != "2" {
		t.Error(string(a.Have), err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_, _ = ask.Seek(0, io.SeekStart)
	if _, err := h.Ask(ctx, ask, Question{Wait: time.Minute, Who: "b", From: "mac"}); err == nil {
		t.Error("a client that is gone waits on")
	}
	if took := time.Since(at); took > 5*time.Second {
		t.Error(took)
	}
	// Those who asked and never came are forgotten, and those who send are not.
	asks(t, h, "c", time.Minute, lots(5, 1)...)
	s.carry.forget(time.Now().Add(2 * time.Minute))
	if n, m := carried(s); n != 2 || m != 1 {
		t.Error(n, m)
	}
}

// Eight bring the same, all the time somebody is cut off, and still it comes about once.
func TestOnceForMany(t *testing.T) {
	quick(t, 5*time.Second) // nobody is silent here, only slow where the machine is
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 60)
	var came atomic.Int64
	var cuts atomic.Int32
	var all sync.WaitGroup
	for i := range 8 {
		all.Go(func() {
			who := fmt.Sprint("w", i)
			for range 200 {
				have, _ := asks(t, h, who, 10*time.Second, l...)
				var mine []string
				for i, c := range have {
					if c == '0' {
						mine = append(mine, l[i])
					}
				}
				if mine == nil && !strings.Contains(have, "2") {
					return
				}
				if mine == nil {
					continue
				}
				in := io.Reader(bytes.NewReader(plain(mine...)))
				if cuts.Add(1) <= 6 {
					in = io.LimitReader(in, int64(rand.IntN(1<<20)+200<<10))
				}
				y := h.Carry(who, in)
				_ = y.Take(y)
				if y.by != nil {
					came.Add(y.by.came)
				}
				y.Done()
			}
			t.Error("no end")
		})
	}
	all.Wait()
	if n := came.Load(); n < 60*100<<10 || n > 75*100<<10 {
		t.Errorf("%d KB for a tree of 6000 KB", n>>10)
	}
	if n, m := carried(s); n+m+len(s.carry.open) > 0 {
		t.Error("something is left:", n, m, len(s.carry.open))
	}
	whole(t, s)
}

// Who asked and never came back is forgotten in time, also if nobody else ever asks.
func TestWhoNeverCameIsForgotten(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	asks(t, s.Shared(), "a", time.Minute, lots(0, 3)...)
	s.Yield()
	if n, m := carried(s); n != 3 || m != 1 {
		t.Error("at once:", n, m)
	}
	s.carry.mu.Lock()
	s.carry.by["a"].at = time.Now().Add(-2 * time.Minute)
	s.carry.mu.Unlock()
	s.Yield()
	if n, m := carried(s); n != 0 || m != 0 {
		t.Error("after two minutes:", n, m)
	}
}

// asksFrom is asks for another machine.
func asksFrom(t *testing.T, h *Shelf, from, who string, l ...string) string {
	t.Helper()
	var ask strings.Builder
	for _, c := range l {
		fmt.Fprintf(&ask, "%s %d\n", sumOf(c), len(c))
	}
	a, err := h.Ask(t.Context(), strings.NewReader(ask.String()), Question{Wait: 200 * time.Millisecond, Who: who, Box: "box-" + who, From: from})
	if err != nil || strings.Contains(string(a.Have), "2") != (a.By != "") {
		t.Error(a, err)
	}
	return string(a.Have)
}

// Another machine may have a faster link, so nobody waits for it. One that does not say its name
// is like no other.
func TestMachinesDoNotWaitForEachOther(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 40)
	for _, from := range []string{"mac", "laptop", ""} {
		if got := asksFrom(t, h, from, from+"1", l...); strings.Contains(got, "2") {
			t.Errorf("%q waits: %s", from, got)
		}
		if got := asksFrom(t, h, from, from+"2", l...); strings.Contains(got, "2") != (from != "") {
			t.Errorf("the second one of %q hears %s", from, got)
		}
	}
	// The slow one hears that all is there as soon as he would send much for nothing.
	w, _, end := sends(h, "mac1")
	p := plain(l...)
	_, _ = w.Write(p[:len(p)/8])
	y := h.Carry("laptop1", bytes.NewReader(plain(l[6:]...))) // the slow one is at the sixth
	if err := y.Take(y); err != nil {
		t.Error(err)
	}
	y.Done()
	at := len(p) / 8
	for ; at < len(p); at += 16 << 10 {
		if _, err := w.Write(p[at:min(at+16<<10, len(p))]); err != nil {
			break
		}
	}
	if err := <-end; !errors.Is(err, ErrTakenOver) || at > len(p)/8+cutLeast+300<<10 {
		t.Error("goes on for nothing:", err, at)
	}
	if got := asksFrom(t, h, "mac", "mac1", l...); strings.Trim(got, "1") != "" {
		t.Error(got)
	}
	if n, _ := carried(s); n != 0 {
		t.Error(n, "are left")
	}
	whole(t, s)
}

// large is one piece of so many MB.
func large(mb int) string { return strings.Repeat("0123456789abcdef", mb<<16) }

// The link stops in the middle of a large file. Another one begins with it, and still what has
// come is not lost: whoever is first has done it for both.
func TestAStallThrowsNothingAway(t *testing.T) {
	quick(t, 300*time.Millisecond)
	for _, back := range []bool{true, false} {
		s, _, _ := onStore(t, 1<<30)
		h, l := s.Shared(), large(4)
		p := plain(l)
		asks(t, h, "a", time.Minute, l)
		a, _, endA := sends(h, "a")
		_, _ = a.Write(p[:3<<20])
		soon(t, later(t, h, "b", l), time.Second, "0")
		b, _, endB := sends(h, "b")
		_, _ = b.Write(p[:1<<20])
		if used, _ := s.Used(); used < 8<<20 {
			t.Errorf("two are on their way and %d KB are counted", used>>10)
		}
		first, end, late, endLate := a, endA, b, endB
		from, rest := 3<<20, 1<<20
		if !back { // he never comes back: his connection is closed
			first, end, late, endLate = b, endB, a, endA
			from, rest = 1<<20, 3<<20
			_ = late.CloseWithError(io.ErrUnexpectedEOF)
			<-endLate
		}
		if _, err := first.Write(p[from:]); err != nil {
			t.Error("back:", back, err)
		}
		first.Close()
		if err := <-end; err != nil {
			t.Error("back:", back, err)
		}
		if back {
			sent := 0
			for ; rest+sent < len(p); sent += 64 << 10 {
				if _, err := late.Write(p[rest+sent : min(rest+sent+64<<10, len(p))]); err != nil {
					break
				}
			}
			if err := <-endLate; !errors.Is(err, ErrTakenOver) || sent > 256<<10 {
				t.Errorf("the other one: %v after %d KB more", err, sent>>10)
			}
		}
		if got, _ := asks(t, h, "b", time.Minute, l); got != "1" {
			t.Error("back:", back, got)
		}
		if used, n := s.Used(); used > 5<<20 || n != 1 {
			t.Errorf("back %v: one is there and %d KB in %d are counted", back, used>>10, n)
		}
		whole(t, s)
	}
}

// Who comes back before anybody has gone on has his pieces again.
func TestWhoComesBackIsWaitedFor(t *testing.T) {
	quick(t, 300*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 6)
	p := plain(l...)
	asks(t, h, "a", time.Minute, l...)
	w, _, _ := sends(h, "a")
	defer w.Close()
	_, _ = w.Write(p[:150<<10])
	time.Sleep(2 * carrySilence)
	if got, _ := asks(t, h, "", 100*time.Millisecond, l...); got != "100000" { // only looks
		t.Error("he is silent:", got)
	}
	_, _ = w.Write(p[150<<10 : 350<<10])
	if got, _ := asks(t, h, "b", 100*time.Millisecond, l...); got != "111222" {
		t.Error("he is back:", got)
	}
}

// The link stops for both again and again. Each round brings them further.
func TestStallsAreNoCircle(t *testing.T) {
	quick(t, 100*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), large(6)
	p := plain(l)
	var all sync.WaitGroup
	var goes atomic.Int32
	for _, who := range []string{"a", "b"} {
		all.Go(func() {
			for goes.Add(1) < 20 {
				if have, _ := asks(t, h, who, 5*time.Second, l); have == "1" {
					return
				} else if have == "2" {
					continue
				}
				y := h.Carry(who, &stops{r: bytes.NewReader(p)})
				_ = y.Take(y)
				y.Done()
			}
			t.Error("no end")
		})
	}
	all.Wait()
	if n := goes.Load(); n > 8 {
		t.Error(n, "goes")
	}
}

// stops is a link that stops after each 2 MB.
type stops struct {
	r io.Reader
	n int
}

func (s *stops) Read(p []byte) (int, error) {
	if s.n >= 2<<20 {
		s.n = 0
		time.Sleep(3 * carrySilence)
	}
	n, err := s.r.Read(p)
	s.n += n
	return n, err
}

// A byte now and then is silence too.
func TestATrickleIsSilence(t *testing.T) {
	quick(t, 500*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 2)
	asks(t, h, "a", time.Minute, l...)
	w, _, _ := sends(h, "a")
	defer w.Close()
	b := later(t, h, "b", l...)
	at := time.Now()
	for _, c := range plain(l...) {
		if len(b) > 0 || time.Since(at) > 3*time.Second {
			break
		}
		_, _ = w.Write([]byte{c})
		time.Sleep(20 * time.Millisecond)
	}
	soon(t, b, 0, "00")
}

// Who gets no turn says so for all who wait for him. Nobody of them tries it in his place.
func TestTheStoreIsFullForAll(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 4)
	asks(t, h, "a", time.Minute, l...)
	var wait []chan Answer
	for i := range 5 {
		c := make(chan Answer, 1)
		wait = append(wait, c)
		go func() { _, a := asks(t, h, fmt.Sprint("w", i), 20*time.Second, l...); c <- a }()
	}
	time.Sleep(3 * carryLook)
	y := h.Carry("a", nil)
	y.Refuse()
	y.Done()
	for i, c := range wait {
		select {
		case a := <-c:
			if string(a.Have) != "0000" || a.Room != 0 || a.By != "" {
				t.Errorf("%d: %s, room for %d", i, a.Have, a.Room)
			}
		case <-time.After(time.Second):
			t.Fatal(i, "waits")
		}
	}
	if got, a := asks(t, h, "late", time.Minute, l...); got != "0000" || a.Room != 0 {
		t.Error("at the same moment:", got, a.Room)
	}
	time.Sleep(fullFor + 100*time.Millisecond)
	if got, a := asks(t, h, "later", time.Minute, l...); got != "0000" || a.Room == 0 {
		t.Error("afterwards:", got, a.Room)
	}
	if got, _ := asks(t, h, "last", 100*time.Millisecond, l...); got != "2222" {
		t.Error("afterwards nobody carries:", got)
	}
}

// Who begins late gives way to one that sends, and not to one that has not begun either.
func TestWhoIsHereGoesOn(t *testing.T) {
	quick(t, 300*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 4)
	asks(t, h, "a", time.Minute, l...)
	time.Sleep(carrySilence + 50*time.Millisecond)
	if got, _ := asks(t, h, "b", time.Minute, l...); got != "0000" {
		t.Fatal(got)
	}
	c := later(t, h, "c", l...)
	w, _, end := sends(h, "a")
	p := plain(l...)
	_, _ = w.Write(p[:len(p)/2+70<<10])
	h.Carry("b", nil).Done() // he gives back what is his, and not what a has taken
	soon(t, c, time.Second, "1120")
	_, _ = w.Write(p[len(p)/2+70<<10:])
	w.Close()
	if err := <-end; err != nil { // the last one is c's, who has not begun
		t.Error(err)
	}
	if got, _ := asks(t, h, "c", time.Minute, l...); got != "1111" {
		t.Error(got)
	}
	if n, _ := carried(s); n != 0 {
		t.Error(n, "are left")
	}
}

// Who goes on with what another one was told to bring, and then breaks off, leaves nothing behind
// that somebody would wait for.
func TestWhatHeTookIsFreeAgain(t *testing.T) {
	quick(t, 300*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 4)
	asks(t, h, "a", time.Minute, l...)
	time.Sleep(carrySilence + 50*time.Millisecond)
	if got, _ := asks(t, h, "b", time.Minute, l...); got != "0000" {
		t.Fatal(got)
	}
	w, _, end := sends(h, "a")
	p := plain(l...)
	_, _ = w.Write(p[:len(p)/2+20<<10])
	w.CloseWithError(io.ErrUnexpectedEOF)
	<-end
	h.Carry("b", nil).Done()
	if n, _ := carried(s); n != 0 {
		t.Error(n, "are carried by nobody")
	}
	if got, _ := asks(t, h, "c", time.Minute, l...); got != "1100" {
		t.Error(got)
	}
}

// The list of a gigantic tree does not stay in the memory of the agent, so who has one goes alone.
func TestAGiganticTreeDoesNotWait(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 1)
	asks(t, h, "a", time.Minute, l...)
	for i := range carryMost {
		l = append(l, fmt.Sprint(i))
	}
	got, _ := asks(t, h, "b", 4*time.Second, l...)
	if n, _ := carried(s); got[0] != '0' || n != 1 {
		t.Error(n, "are carried, and the first is", got[:1])
	}
}

// What one sender leaves behind is no trouble for the next, and he takes nothing of others.
func TestEachHasHisOwn(t *testing.T) {
	quick(t, 300*time.Millisecond)
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 4)
	// He begins anew with less. The rest is free, and his old connection takes nothing away.
	asks(t, h, "a", time.Minute, l...)
	old := h.Carry("a", nil)
	asks(t, h, "a", time.Minute, l[0])
	if got, _ := asks(t, h, "b", time.Minute, l...); got != "2000" {
		t.Error("what he has left:", got)
	}
	old.Done()
	y := h.Carry("a", nil)
	if y.by == nil || y.by.gone {
		t.Error("his new sending is forgotten")
	}
	y.Done()
	// Another one has gone on. The end of the first one changes nothing.
	s, _, _ = onStore(t, 1<<30)
	h = s.Shared()
	asks(t, h, "a", time.Minute, l...)
	first := h.Carry("a", nil)
	first.mark(time.Now(), 0)
	time.Sleep(carrySilence + 50*time.Millisecond)
	asks(t, h, "b", time.Minute, l...)
	next := h.Carry("b", nil)
	defer next.Done()
	first.Done()
	if got, _ := asks(t, h, "c", 100*time.Millisecond, l...); got != "2222" {
		t.Error("the first one has ended:", got)
	}
}

// A piece lands between two looks: it is there, and is not asked for again.
func TestWhatLandsInBetween(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), lots(0, 1)
	asks(t, h, "a", time.Minute, l...)
	keys, err := readKeys(strings.NewReader(fmt.Sprintf("%s %d\n", sumOf(l[0]), len(l[0]))))
	if err != nil {
		t.Fatal(err)
	}
	q := Question{Wait: time.Minute, Who: "b", From: "mac"}
	before, there := s.carry.look(h, keys, q), h.there(keys)
	w, p, end := sends(h, "a", l...)
	_, _ = w.Write(p)
	w.Close()
	if err := <-end; err != nil {
		t.Fatal(err)
	}
	var a Answer
	if s.carry.share(h, keys, there, before, q, &a); string(a.Have) != "1" {
		t.Errorf("%s", a.Have)
	}
}

// Who waits hears how much has come meanwhile, also of a file that is not whole.
func TestWhatHasComeIsTold(t *testing.T) {
	s, _, _ := onStore(t, 1<<30)
	h, l := s.Shared(), large(2)
	asks(t, h, "a", time.Minute, l)
	w, _, _ := sends(h, "a")
	defer w.Close()
	go func() {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write(plain(l)[:1<<20])
	}()
	if got, a := asks(t, h, "b", time.Second, l); got != "2" || a.Came < 1<<20 {
		t.Error(got, a.Came)
	}
}

// A sender that looks for his next piece for long lets go of the one before.
func TestPourKeepsNothingBack(t *testing.T) {
	var snap bytes.Buffer
	z, _ := gzip.NewWriterLevel(&snap, gzip.NoCompression)
	tw := tar.NewWriter(z)
	first := strings.Repeat("first", 1000)
	for i := range 40 {
		c := first
		if i > 0 {
			c = strings.Repeat(string(rune('a'+i%20)), 64<<10)
		}
		_ = tw.WriteHeader(&tar.Header{Name: fmt.Sprint(i), Typeflag: tar.TypeReg, Size: int64(len(c)), Mode: 0o644})
		_, _ = io.WriteString(tw, c)
	}
	tw.Close()
	z.Close()
	var out bytes.Buffer
	reads, seen := 0, 0
	r := readFunc(func(p []byte) (int, error) {
		if reads++; reads > 3 && reads < 33 {
			time.Sleep(50 * time.Millisecond)
		}
		if snap.Len() < 100<<10 && seen == 0 { // near the end
			if z, err := gzip.NewReader(bytes.NewReader(out.Bytes())); err == nil {
				b, _ := io.ReadAll(z)
				seen = len(b)
			}
		}
		return snap.Read(p[:min(len(p), 64<<10)])
	})
	list := []Piece{{Sum: sumOf(first), Size: int64(len(first)), Paths: []string{"0"}}, {Sum: sumOf("no"), Size: 2, Paths: []string{"39"}}}
	_ = Pour(&out, r, list, map[string]bool{list[0].Sum: true, list[1].Sum: true})
	if seen < len(first) {
		t.Errorf("%d of %d bytes went off while it looked for the next one", seen, len(first))
	}
}

type readFunc func(p []byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }
