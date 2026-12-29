package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path"
	"syscall"
	"time"
	"unsafe"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// The input of a command travels as one file of the tree. The command opens it and removes
// the name before anything else runs, so nobody finds it in the tree. That works with every
// agent there is; one that queues commands also removes the input of those that never start.

// MaxStdin is the most that --stdin takes; larger input belongs into a file of the tree.
const MaxStdin = 64 << 20

var (
	boxWork    = "/work"
	stdinGrace = 100 * time.Millisecond // for the other end of a pipe to write its first bytes
	stdinHint  = 5 * time.Second
)

// Stdin is the whole input of a command, read once, so that a repeated start gets it again.
type Stdin struct {
	data []byte
	name string
}

// TakeStdin reads f to its end when the caller asked for that. Otherwise the command gets no
// input, and it refuses if there is some: it would be lost without a word.
func TakeStdin(ctx context.Context, f *os.File, want bool) (*Stdin, error) {
	if !want {
		if stdinWaits(f) {
			return nil, exitf(ExitUsage, "there is data on stdin, and the command would not get it: add --stdin to pass it on, or </dev/null if it is not for the command")
		}
		return nil, nil
	}
	type result struct {
		b   []byte
		err error
	}
	got := make(chan result, 1)
	go func() {
		b, err := io.ReadAll(io.LimitReader(f, MaxStdin+1))
		got <- result{b, err}
	}()
	hint := time.After(stdinHint)
	for {
		select {
		case r := <-got:
			if r.err != nil {
				return nil, exitf(ExitBerth, "reading stdin: %v", r.err)
			}
			return newStdin(r.b)
		case <-hint:
			note("--stdin: waiting for the end of the input")
		case <-ctx.Done():
			return nil, exitf(130, "interrupted")
		}
	}
}

func newStdin(b []byte) (*Stdin, error) {
	if len(b) > MaxStdin {
		return nil, exitf(ExitUsage, "--stdin takes %d MB at most: put larger input into a file of the tree", MaxStdin>>20)
	}
	what, bad, err := tree.ScanAll(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	if bad {
		return nil, exitf(ExitSecrets, "refusing to send stdin: it contains a %s", what)
	}
	// A name of its own: commands that wait in one box may have the same input, and the
	// first of them removes its file.
	return &Stdin{b, ".berth-stdin-" + randID()}, nil
}

// put brings the input into the box; without input it does nothing.
func (s *Stdin) put(ctx context.Context, c *Conn, id string) error {
	if s == nil {
		return nil
	}
	b, err := tree.Single(s.name, s.data)
	if err != nil {
		return err
	}
	return resend(ctx, c, id, func(bool) error { return pushFile(ctx, c, id, "tree", "", bytes.NewReader(b), false) })
}

// drop takes the input away again when its command did not start.
func (s *Stdin) drop(ctx context.Context, c *Conn, id string) {
	if s == nil {
		return
	}
	if err := helperExec(ctx, c, id, "rm -f "+quote(path.Join(boxWork, s.name))); err != nil && api.CodeOf(err) != "not-found" {
		note("the input is left in the box as %s: %v", s.name, err)
	}
}

// wrap makes the command read the input. api.ShownCommand knows this line.
func (s *Stdin) wrap(q api.ExecRequest) api.ExecRequest {
	if s != nil {
		p := quote(path.Join(boxWork, s.name))
		q.Command = "exec <" + p + " && rm -f " + p + " || exit 125\n" + q.Command
	}
	return q
}

// stdinWaits says whether somebody has put data into f. An open pipe with nothing in it is
// what many agents start their commands with: that is no input, and nobody waits for it.
// Neither is the rest of a file that somebody has begun to read: a loop over its lines, or a
// shell whose script it is.
func stdinWaits(f *os.File) bool {
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	switch m := fi.Mode(); {
	case m.IsRegular():
		at, err := f.Seek(0, io.SeekCurrent)
		return err == nil && at == 0 && fi.Size() > 0
	case m&(os.ModeNamedPipe|os.ModeSocket) == 0:
		return false // a terminal, /dev/null
	}
	for end := time.Now().Add(stdinGrace); ; time.Sleep(10 * time.Millisecond) {
		if n, err := unread(f); err != nil || n > 0 {
			return n > 0
		}
		if time.Now().After(end) {
			return false
		}
	}
}

// WarnUnread speaks up when input came only after the command was on its way, and passes on
// how the command ended.
func WarnUnread(f *os.File, taken *Stdin, err error) error {
	if fi, e := f.Stat(); taken == nil && e == nil && fi.Mode()&(os.ModeNamedPipe|os.ModeSocket) != 0 {
		if n, e := unread(f); e == nil && n > 0 {
			note("WARNING: data came on stdin while the command ran, and it did not get it: --stdin passes it on")
		}
	}
	return err
}

// unread counts the bytes that lie ready in a pipe or socket and takes none of them.
func unread(f *os.File) (int, error) {
	var n int32
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), fionread, uintptr(unsafe.Pointer(&n))); e != 0 {
		return 0, errors.New(e.Error())
	}
	return int(n), nil
}
