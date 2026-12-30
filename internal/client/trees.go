package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// How often a sending goes on after the link broke with nothing new on the server.
const pourTries = 4

// mostAgain is how often a server may say that others of this machine send first, before the box
// comes first. Each time takes ten seconds.
const mostAgain = 3

// mostTaken is how often another one may go on with what we send. Then we go on beside him.
const mostTaken = 4

// Tests have times of their own.
var (
	// pourPause is the wait before the first of these, then it gets longer. The replacement of
	// an agent takes less than a second.
	pourPause = 500 * time.Millisecond
	// Somebody else may send the same pieces. One question about it takes so long at most, and
	// the first one less: until its answer nobody knows that there is something to wait for.
	treesWait  = 20 * time.Second
	treesFirst = time.Second
	// That goes on for as long as they arrive. Who sees after otherLook that it would take as
	// long again, or has waited for otherMost, sends them too.
	otherLook = time.Minute
	otherMost = 2 * time.Minute
)

// sendTrees brings a tree by way of the store that all trees on a server share: first the
// pieces that nobody has sent there, each of which stays, then the tree without them. What the
// store does not take comes with the tree. It returns how many bytes travelled. An older
// agent, and one that keeps no trees now, answers "unsupported".
func (o *RunOptions) sendTrees(ctx context.Context, c *Conn, id string, clean bool) (int64, error) {
	if o.pieceBytes() < minLarge || len(o.pieces) > maxPieces {
		return 0, errNotWorth
	}
	have, _, sent, err := o.bring(ctx, c, "box="+id, nil)
	if err != nil {
		return sent, err
	}
	n, err := o.sendRest(ctx, c, id, clean, have)
	return sent + n, err
}

func (o *RunOptions) pieceBytes() (n int64) {
	for _, p := range o.pieces {
		n += p.Size
	}
	return
}

// bring sends the pieces that the store of a server does not have and takes, for a box or for a
// request that waits for one. What another task is sending at this moment is waited for, and
// taken over if that one stops. It says what is there in the end, and how much is not. moves is
// for a request: it hears when something begins to travel, and when we stand in line for that.
func (o *RunOptions) bring(ctx context.Context, c *Conn, to string, moves func(bool)) (have map[string]bool, missing, sent int64, err error) {
	early, again := moves != nil, 0
	have = map[string]bool{}
	brought := map[string]bool{} // once is enough, whatever became of it
	other := others{o: o}
	who, least, still, taken := randID(), int64(math.MaxInt64), 0, 0
	for {
		got, err := o.askTrees(ctx, c, to, who, other.patient())
		if err != nil && !errors.Is(err, ErrLink) {
			return have, missing, sent, err
		}
		if err == nil {
			var there, mine, theirs int64
			missing = 0
			want, seen := map[string]bool{}, map[string]bool{}
			for i, p := range o.pieces {
				have[p.Sum] = got.Have[i] == '1'
				if have[p.Sum] && !seen[p.Sum] {
					there += p.Size
				} else if !seen[p.Sum] {
					missing += p.Size
				}
				switch n := p.Size + 5<<10; { // a block of the disk and a name for each, as the server counts
				case have[p.Sum] || seen[p.Sum]:
				case got.Have[i] == '2':
					theirs += p.Size
				case brought[p.Sum] || who == "":
				default:
					if mine += p.Size; n <= got.Room {
						want[p.Sum] = true
						got.Room -= n
					}
				}
				seen[p.Sum] = true
			}
			if mine+theirs < least {
				// To be cut off by who is quicker is no circle, as long as less is missing each time.
				least, still, taken = mine+theirs, 0, 0
			}
			switch {
			case len(want) > 0 && mine >= tree.MinPour:
				var n int64
				as := who
				if other.over {
					as = "" // beside the one who does not get on
				}
				n, err = o.pour(ctx, c, to, as, want, moves)
				sent += n
				switch {
				case err == nil:
					for sum := range want {
						brought[sum] = true
					}
				case api.CodeOf(err) == "taken-over": // another one has brought it, or goes on after a silence: now we wait
					if taken++; taken >= mostTaken {
						other.over = true
					}
				case api.CodeOf(err) == "again": // it was not our turn yet
					if again++; early && again >= mostAgain {
						return have, missing, sent, api.Failf("unsupported", "others have sent to %s all the time", c.Server.Name)
					}
					sleep(ctx, pourPause)
				case !errors.Is(err, ErrLink):
					who = "" // the server cannot keep them
				}
			case theirs > 0:
				still = 0
				other.wait(ctx, got, theirs)
			case early && got.Rest != "" && missing >= minFirst: // that passes, and no box waits for it
				return have, missing, sent, api.Failf("pressured", "%s takes no files now: %s", c.Server.Name, got.Rest)
			case got.Rest != "" && there < missing && (there == 0 || sent == 0 && other.since.IsZero()):
				// It takes nothing now and has little. The cache of the project may have more.
				return have, missing, sent, api.Failf("unsupported", "%s keeps no trees now: %s", c.Server.Name, got.Rest)
			default:
				other.end()
				return have, missing, sent, nil
			}
		}
		if ctx.Err() != nil {
			return have, missing, sent, ctx.Err()
		}
		if errors.Is(err, ErrLink) {
			if still++; still > pourTries {
				return have, missing, sent, err
			}
			sleep(ctx, pourPause<<(still-1))
		}
	}
}

// sendRest sends the tree without what the store has.
func (o *RunOptions) sendRest(ctx context.Context, c *Conn, id string, clean bool, have map[string]bool) (sent int64, err error) {
	for {
		n, err := o.sendPart(ctx, c, id, "pieces", "&trees="+o.treesKey, clean, func(w io.Writer, r io.Reader) error { return tree.Thin(w, r, o.pieces, have) })
		if sent += n; api.CodeOf(err) != "again" { // it had not begun
			return sent, err
		}
		if sleep(ctx, pourPause); ctx.Err() != nil {
			return sent, ctx.Err()
		}
	}
}

// stillAfter is when somebody who looks on hears that the server has a tree and takes its time.
var stillAfter = 10 * time.Second

// busy tells once if nothing moves for a while. Stop it at the end.
type busy struct {
	r    io.Reader
	at   atomic.Int64
	stop func() bool
}

func newBusy(r io.Reader, say func()) *busy {
	b := &busy{r: r}
	b.at.Store(time.Now().UnixNano())
	var t *time.Timer
	set := make(chan struct{})
	t = time.AfterFunc(stillAfter, func() {
		<-set
		if left := stillAfter - time.Since(time.Unix(0, b.at.Load())); left > 0 {
			t.Reset(left)
			return
		}
		say()
	})
	close(set)
	b.stop = t.Stop
	return b
}

func (b *busy) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.at.Store(time.Now().UnixNano())
	return n, err
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// others is how long somebody else has been sending what we need.
type others struct {
	o          *RunOptions
	since      time.Time // zero: we have not waited
	look, told time.Time
	asked      time.Time
	all, sum   int64 // what was missing at first, and what has come of it
	came, left int64 // since look, and what was missing then
	over       bool
}

// patient is how long the next question may take. 0 is for who does not wait any more.
func (w *others) patient() time.Duration {
	w.asked = time.Now()
	switch {
	case w.over:
		return 0
	case w.since.IsZero():
		return min(treesFirst, treesWait)
	}
	return min(treesWait, max(time.Second, otherMost-time.Since(w.since)))
}

// wait is called with an answer after which there is nothing to do but to ask again.
func (w *others) wait(ctx context.Context, got api.Pieces, left int64) {
	now := time.Now()
	if w.since.IsZero() {
		w.since, w.look, w.told, w.all, w.left = w.asked, w.asked, now, left, left
		if !w.o.Quiet {
			note("waiting for %s of this tree that %s is sending already", human(left), got.By)
		}
	} else if now.Sub(w.told) >= time.Minute {
		if w.told = now; !w.o.Quiet {
			note("still waiting for %s that %s is sending", human(left), got.By)
		}
	}
	w.came += got.Came
	if now.Sub(w.look) >= otherLook {
		// What comes is packed, and what is there of a file does not count before its end.
		w.sum += w.came
		w.over = min(left, max(0, w.all-w.sum)) > max(w.came, w.left-left)
		w.look, w.came, w.left = now, 0, left
	}
	if w.over = w.over || now.Sub(w.since) >= otherMost; w.over && !w.o.Quiet {
		note("%s takes long with it, so this one sends the rest too", got.By)
	}
	if now.Sub(w.asked) < pourPause { // the server had a reason not to wait
		sleep(ctx, pourPause)
	}
}

func (w *others) end() {
	if !w.since.IsZero() && !w.o.Quiet {
		note("waited %s for what others were sending", time.Since(w.since).Round(100*time.Millisecond))
	}
}

// askTrees asks which pieces the server has, and how much of the others it can keep. Then we
// are to bring those that nobody else is bringing, if we said who we are.
func (o *RunOptions) askTrees(ctx context.Context, c *Conn, to, who string, wait time.Duration) (got api.Pieces, err error) {
	var ask strings.Builder
	for _, p := range o.pieces {
		fmt.Fprintf(&ask, "%s %d\n", p.Sum, p.Size)
	}
	q := o.storeOf(to) + "&rest=1" // a store that takes nothing may still have something
	if wait > 0 {
		q += fmt.Sprintf("&wait=%d&who=%s", int(math.Ceil(wait.Seconds())), who)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	res, err := c.do(ctx, "POST", "/v1/trees/ask"+q, strings.NewReader(ask.String()))
	if err != nil {
		return got, err
	}
	defer res.Body.Close()
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&got); err != nil {
		return got, fmt.Errorf("%w to %s: %v", ErrLink, c.Server.Name, err)
	}
	if len(got.Have) != len(o.pieces) {
		return got, fmt.Errorf("%s answered for %d of %d pieces", c.Server.Name, len(got.Have), len(o.pieces))
	}
	return got, nil
}

// pour sends pieces out of the snapshot and returns how many bytes went off. With moves it sends
// nothing before the server reads: only then it is our turn, and until then no byte is in vain.
func (o *RunOptions) pour(ctx context.Context, c *Conn, to, who string, want map[string]bool, moves func(bool)) (int64, error) {
	if moves != nil {
		moves(false)
		ctx = context.WithValue(ctx, whenAsked{}, func() { moves(true) })
	}
	pr, pw := io.Pipe()
	out := &sentBytes{w: pw}
	done := make(chan struct{})
	go func() {
		defer close(done)
		pw.CloseWithError(tree.Pour(out, io.NewSectionReader(o.snapshot, 0, 1<<62), o.pieces, want))
	}()
	res, err := c.do(ctx, "PUT", "/v1/trees"+o.storeOf(to)+"&who="+who, pr)
	pr.Close()
	<-done // it reads the snapshot
	if err == nil {
		err = res.Body.Close()
	}
	return out.n.Load(), err
}

func (o *RunOptions) storeOf(to string) string { return "?" + to + "&key=" + o.treesKey }

type sentBytes struct {
	w io.Writer
	n atomic.Int64
}

func (s *sentBytes) Write(p []byte) (int, error) {
	n, err := s.w.Write(p)
	s.n.Add(int64(n))
	return n, err
}
