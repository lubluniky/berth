package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// execLog keeps the output of one command on disk as frames, so that a client that lost
// its connection can continue from the byte where it stopped.
type execLog struct {
	mu     sync.Mutex
	path   string
	f      *os.File
	size   int64
	limit  int64
	full   bool
	done   bool
	exit   []byte // the last frame, if the disk had no room for it
	reads  int    // how many read it now
	gone   bool   // removed: whoever reads it may finish, and the last one closes it
	change chan struct{}
}

func newExecLog(path string, limit int64) (*execLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return &execLog{path: path, f: f, limit: limit, change: make(chan struct{})}, nil
}

type frameWriter struct {
	l    *execLog
	kind byte
}

func (l *execLog) writer(kind byte) io.Writer { return frameWriter{l, kind} }

func (w frameWriter) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		c := p[:min(len(p), 64<<10)]
		w.l.add(w.kind, c)
		p = p[len(c):]
	}
	return n, nil // a full log never blocks or fails the command
}

func (l *execLog) add(kind byte, p []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done || (l.full && kind != api.FrameExit) {
		return
	}
	if kind != api.FrameExit && l.size+int64(len(p)) > l.limit {
		l.full = true
		kind, p = api.FrameNote, fmt.Appendf(nil, "output is over %d MB, the rest is dropped (the command goes on)\n", l.limit>>20)
	}
	n, err := api.WriteFrame(l.f, kind, p)
	if err != nil {
		// Half a frame would confuse every reader: cut it off.
		_ = l.f.Truncate(l.size)
		_, _ = l.f.Seek(l.size, io.SeekStart)
		if kind == api.FrameExit {
			l.exit = p
		}
		return
	}
	l.size += int64(n)
	l.wake()
}

func (l *execLog) wake() {
	close(l.change)
	l.change = make(chan struct{})
}

func (l *execLog) finish(exit []byte) {
	l.add(api.FrameExit, exit)
	l.mu.Lock()
	l.done = true
	l.wake()
	l.mu.Unlock()
}

func (l *execLog) bytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

func (l *execLog) remove() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.done, l.gone = true, true
	if l.reads == 0 {
		l.f.Close()
	}
	os.Remove(l.path)
	l.wake()
}

// open gives the file to read from. While the agent has the output open, that is this very file:
// its name may be gone by now, or belong to another.
func (l *execLog) open() (*os.File, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.gone {
		return nil, os.ErrNotExist
	}
	if l.f == nil {
		return os.Open(l.path)
	}
	l.reads++
	return l.f, nil
}

func (l *execLog) close(f *os.File) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f == l.f {
		if l.reads--; l.reads > 0 || !l.gone {
			return
		}
	}
	f.Close()
}

// stream copies frames from offset to w. With follow it stays until the command ends.
func (l *execLog) stream(ctx context.Context, w io.Writer, flush func() error, offset int64, follow bool) error {
	from, err := l.open()
	if err != nil {
		return err
	}
	defer l.close(from)
	ping := time.NewTicker(5 * time.Second)
	defer ping.Stop()
	for {
		l.mu.Lock()
		size, done, exit, change := l.size, l.done, l.exit, l.change
		l.mu.Unlock()
		if offset < size {
			n, err := io.Copy(w, io.NewSectionReader(from, offset, size-offset))
			offset += n
			if err != nil {
				return err
			}
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if done && exit != nil {
			_, err := api.WriteFrame(w, api.FrameExit, exit)
			return errors.Join(err, flush())
		}
		if done || !follow {
			return nil
		}
		select {
		case <-change:
		case <-ping.C:
			if _, err := api.WriteFrame(w, api.FramePing, nil); err != nil {
				return err
			}
			if err := flush(); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
