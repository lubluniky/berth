package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// together sends the tree into n boxes at the same time and compares each that has got one. It
// returns what travelled and how each ended.
func (s *sendTest) together(n int, ctx func(i int) context.Context) (travelled int64, ends []error) {
	s.t.Helper()
	ends = make([]error, n)
	var all sync.WaitGroup
	for i := range n {
		o := &RunOptions{Cwd: s.repo, Image: "base", Quiet: true, NoCache: s.b.alone}
		if err := o.prepare(&Config{}); err != nil {
			s.t.Fatal(err)
		}
		all.Go(func() {
			defer o.snapshot.Close()
			ends[i] = o.send(ctx(i), s.c, fmt.Sprintf("s-00010%d", i), true)
		})
	}
	all.Wait()
	want := look(s.t, s.repo)
	for p := range want {
		if p == ".git" || strings.HasPrefix(p, ".git/") {
			delete(want, p)
		}
	}
	for i, err := range ends {
		if err == nil {
			same(s.t, look(s.t, s.b.work(fmt.Sprintf("s-00010%d", i))), want)
		}
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	for _, l := range [][]int64{s.b.store.took, s.b.pushed} {
		for _, m := range l {
			travelled += m
		}
	}
	return travelled, ends
}

func always(int) context.Context { return context.Background() }

func (s *sendTest) twelve() {
	s.t.Helper()
	for i := range 12 {
		s.write(fmt.Sprintf("a/%02d.bin", i), big(byte(i), 1<<20), 0o644)
	}
}

// However many bring a tree at the same time, it travels once.
func TestManyBringOneTree(t *testing.T) {
	for _, n := range []int{2, 8} {
		s := newSendTest(t)
		s.keepsTrees(1 << 30).slow = 2 * time.Millisecond
		s.twelve()
		travelled, ends := s.together(n, always)
		if err := errors.Join(ends...); err != nil {
			t.Error(err)
		}
		if travelled > 14<<20 {
			t.Errorf("%d bring 12 MB: %d KB travelled", n, travelled>>10)
		}
	}
	// To a server that knows nothing of waiting each sends his own.
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	k.slow, k.old = 10*time.Millisecond, true // the second one begins before the first is done, on a busy machine too
	s.twelve()
	if travelled, ends := s.together(2, always); errors.Join(ends...) != nil || travelled < 15<<20 {
		t.Error(travelled, ends)
	}
}

// The first one is called off or loses his link. Another goes on at once, with the rest only.
func TestTheFirstIsCalledOff(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	k.slow = 5 * time.Millisecond
	s.twelve()
	stop := make([]context.CancelFunc, 3)
	ctx := make([]context.Context, 3)
	for i := range ctx {
		ctx[i], stop[i] = context.WithCancel(context.Background())
		defer stop[i]()
	}
	boxes := make(chan string, 1)
	k.half = func(box string) { boxes <- box }
	go func() { stop[(<-boxes)[len("s-00010")]-'0']() }()
	at := time.Now()
	travelled, ends := s.together(3, func(i int) context.Context { return ctx[i] })
	off := 0
	for _, err := range ends {
		if errors.Is(err, context.Canceled) {
			off++
		} else if err != nil {
			t.Error(err)
		}
	}
	if off != 1 || travelled > 15<<20 || time.Since(at) > 20*time.Second {
		t.Errorf("%d were called off, %d KB travelled in %s", off, travelled>>10, time.Since(at))
	}
}

// The agent is replaced again and again while all wait: they ask again, and nothing is lost.
func TestWaitingOverManyReplacements(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	k.slow = 5 * time.Millisecond
	s.twelve()
	n, asked := 0, map[string]int{} // by each: five in a row are the end of a link
	refuse := func(what string) *api.Fail {
		if what == "ask" {
			n++
			if asked[k.asker]++; asked[k.asker]%4 != 1 && asked[k.asker] < 20 {
				panic(http.ErrAbortHandler)
			}
		}
		return nil
	}
	k.refuse = refuse
	if travelled, ends := s.together(3, always); errors.Join(ends...) != nil || travelled > 14<<20 {
		t.Errorf("%d KB, %v", travelled>>10, ends)
	}
	// With one large file nothing new is there all the time.
	s = newSendTest(t)
	k = s.keepsTrees(1 << 30)
	k.slow = 25 * time.Millisecond
	defer func(d time.Duration) { treesWait = d }(treesWait)
	treesWait = time.Second
	s.write("large.bin", big(1, 12<<20), 0o644)
	n, k.refuse = 0, refuse
	if travelled, ends := s.together(2, always); errors.Join(ends...) != nil || travelled > 14<<20 || n < 9 {
		t.Errorf("a large file: %d KB, %v, %d questions", travelled>>10, ends, n)
	}
}

// What the store does not keep although it took it comes with the tree, and is not sent to it
// again and again.
func TestWhatIsNotKeptGoesOnce(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.twelve()
	k.change = func(p *api.Pieces) { p.Have = "0" + p.Have[1:] }
	if n := s.travels("s-000001", false); n < 25<<19 || n > 14<<20 || s.goes() != 1 {
		t.Errorf("%d KB in %d goes", n>>10, s.goes())
	}
}

// Somebody else is there and is heard, but does not get on. After a while we send the rest.
func TestWaitingHasALimit(t *testing.T) {
	if otherMost > 2*time.Minute || otherLook > time.Minute {
		t.Error("somebody waits for", otherMost, otherLook)
	}
	defer func(a, b, c time.Duration) { treesWait, otherLook, otherMost = a, b, c }(treesWait, otherLook, otherMost)
	for name, set := range map[string]func(){
		"too little comes": func() { treesWait, otherLook, otherMost = time.Second, 1500*time.Millisecond, time.Hour },
		"too long":         func() { treesWait, otherLook, otherMost = 20*time.Second, time.Hour, 1500*time.Millisecond },
	} {
		t.Run(name, func(t *testing.T) {
			set()
			s := newSendTest(t)
			k := s.keepsTrees(1 << 30)
			s.twelve()
			o := &RunOptions{Cwd: s.repo, Image: "base", Quiet: true}
			if err := o.prepare(&Config{}); err != nil {
				t.Fatal(err)
			}
			defer o.snapshot.Close()
			if got, err := o.askTrees(t.Context(), s.c, "box=s-000001", "other", time.Second); err != nil || strings.Contains(got.Have, "2") {
				t.Fatal(got, err)
			}
			// He sends a byte now and then.
			end := make(chan struct{})
			defer close(end)
			go func() {
				y := k.s.Shared().Carry("other", drip{end})
				defer y.Done()
				for b := make([]byte, 1); ; {
					if _, err := y.Read(b); err != nil {
						return
					}
				}
			}()
			at := time.Now()
			if n := s.travels("s-000002", false); n < 12<<20 || n > 13<<20 {
				t.Errorf("%d KB", n>>10)
			}
			if k.who != "" { // or he is told that another one brings it, and waits again
				t.Error("goes beside the other one as", k.who)
			}
			if took := time.Since(at); took < 1500*time.Millisecond || took > 10*time.Second {
				t.Error("waited", took)
			}
		})
	}
}

type drip struct{ end chan struct{} }

func (d drip) Read(p []byte) (int, error) {
	select {
	case <-d.end:
		return 0, io.EOF
	case <-time.After(100 * time.Millisecond):
		return 1, nil
	}
}

// Those who wait say what for, and how long it was.
func TestWaitingIsSaid(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.twelve()
	o := &RunOptions{Cwd: s.repo, Image: "base"}
	if err := o.prepare(&Config{}); err != nil {
		t.Fatal(err)
	}
	defer o.snapshot.Close()
	if _, err := o.askTrees(t.Context(), s.c, "box=s-000001", "other", time.Second); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(2*time.Second, func() { k.s.Shared().Carry("other", nil).Done() })
	said := filepath.Join(t.TempDir(), "said")
	f, err := os.Create(said)
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = f
	err = o.send(t.Context(), s.c, "s-000002", false)
	os.Stderr = old
	f.Close()
	b, _ := os.ReadFile(said)
	if err != nil || !strings.Contains(string(b), "waiting for 12.0 MB of this tree that s-000001 is sending already") || !strings.Contains(string(b), "waited ") {
		t.Errorf("%v: %s", err, b)
	}
}

// Who hears that another one goes on asks again, and still goes by way of the store.
func TestWhoWasTakenOverAsksAgain(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.twelve()
	told := false
	k.refuse = func(what string) *api.Fail {
		if what == "take" && !told {
			told = true
			return api.Failf("taken-over", "another task goes on with this sending")
		}
		return nil
	}
	if n := s.travels("s-000001", false); n > 14<<20 || s.goes() != 1 {
		t.Errorf("%d KB, %d times to the store", n>>10, s.goes())
	}
	// That may not go on for ever. After a few times it sends beside the other one.
	s = newSendTest(t)
	k = s.keepsTrees(1 << 30)
	s.twelve()
	n := 0
	k.refuse = func(what string) *api.Fail {
		if what == "take" {
			if n++; n < 100 && k.named {
				return api.Failf("taken-over", "another task goes on with this sending")
			}
		}
		return nil
	}
	if s.travels("s-000001", false); n != mostTaken+1 || k.who != "" {
		t.Errorf("%d goes, the last one as %q", n, k.who)
	}
}

// The answer to a question breaks off. That is the link, and it asks again.
func TestAnAnswerThatBreaksOff(t *testing.T) {
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	s.twelve()
	k.cutAnswers = 2
	if n := s.travels("s-000001", false); n < 12<<20 || n > 14<<20 || k.cutAnswers != 0 || s.goes() != 1 {
		t.Errorf("%d KB, %d answers, %d goes to the store", n>>10, k.cutAnswers, s.goes())
	}
}

// A server that has a reason not to wait is not asked without a pause. And one large file that
// gets on is not sent twice, though nothing of it is there before its end.
func TestWaitingInPeace(t *testing.T) {
	defer func(a, b, c time.Duration) { treesWait, otherLook, pourPause = a, b, c }(treesWait, otherLook, pourPause)
	s := newSendTest(t)
	k := s.keepsTrees(1 << 30)
	pourPause = 200 * time.Millisecond
	s.twelve()
	n, at := 0, time.Time{}
	k.change = func(p *api.Pieces) {
		if n++; n == 1 {
			at = time.Now() // and not before: on a busy machine the snapshot takes longer than that
		}
		if time.Since(at) < 2*time.Second {
			p.Have, p.By = strings.Repeat("2", len(p.Have)), "s-000009"
		}
	}
	k.old = true // it answers at once
	if s.travels("s-000001", false); n < 3 || n > 20 {
		t.Error(n, "questions in two seconds")
	}
	treesWait = time.Second
	for i := range 3 { // on a busy machine less than half of it may be there at the look: then both take twice as long
		s = newSendTest(t)
		k = s.keepsTrees(1 << 30)
		k.slow, otherLook = 20*time.Millisecond<<i, 3*time.Second<<i // 4 s for all of it, 8 and 16
		s.write("large.bin", big(1, 12<<20), 0o644)
		travelled, ends := s.together(2, always)
		if errors.Join(ends...) == nil && travelled <= 14<<20 {
			return
		}
		t.Logf("%d: %d KB, %v", i, travelled>>10, ends)
	}
	t.Error("sends again what another one is bringing")
}

// The last answer can tip the balance. A single file is still missing
// until it is complete, even when more than half of it has arrived.
func TestCountsTheLastAnswer(t *testing.T) {
	const size = 12 << 20
	for _, tc := range []struct {
		age              time.Duration
		previous, latest int64
		again            bool
	}{
		{otherLook - treesWait, 2 << 20, 1 << 20, false},
		{otherLook + time.Second, 2 << 20, 1 << 20, true},
		{otherLook + time.Second, 5 << 20, 3 << 20, false},
	} {
		now := time.Now()
		start := now.Add(-tc.age)
		w := others{
			o: &RunOptions{Quiet: true}, asked: now.Add(-treesWait),
			since: start, look: start, told: start,
			all: size, left: size, came: tc.previous,
		}
		w.wait(t.Context(), api.Pieces{Came: tc.latest}, size)
		if w.over != tc.again {
			t.Errorf("after %v with %d + %d MiB of 12, sends again = %v, want %v", tc.age, tc.previous>>20, tc.latest>>20, w.over, tc.again)
		}
	}
}
