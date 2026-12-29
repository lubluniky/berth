package agent

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Child is the podman that runs a command in a box. It outlives the agent that has started it
// when another takes its place in the same process: that is still its parent, and has the same
// ends of its pipes. What it has written meanwhile waits in them, and so does its exit code.
type Child struct {
	PID      int
	Out, Err *os.File // our ends of its pipes
	copying  sync.WaitGroup
	to       [2]io.Writer
	copied   atomic.Int64 // bytes read from Out+Err
	capAt    atomic.Int64 // if > 0, stop copying once copied reaches capAt
}

// follow copies what the child writes, until its end or a deadline.
func (c *Child) follow() {
	for i, f := range []*os.File{c.Out, c.Err} {
		_ = f.SetReadDeadline(time.Time{})
		c.copying.Go(func() {
			b := make([]byte, 64<<10)
			for {
				n, err := f.Read(b)
				if n > 0 {
					total := c.copied.Add(int64(n))
					_, _ = c.to[i].Write(b[:n])
					if capAt := c.capAt.Load(); capAt > 0 && total >= capAt {
						at := time.Now()
						_, _ = c.Out.SetReadDeadline(at), c.Err.SetReadDeadline(at)
						return
					}
				}
				if err != nil {
					return
				}
			}
		})
	}
}

// halt stops the copying. All that has left the pipes is in the log by then.
func (c *Child) halt(in time.Duration) {
	at := time.Now().Add(in)
	_, _ = c.Out.SetReadDeadline(at), c.Err.SetReadDeadline(at)
	c.copying.Wait()
}

func (c *Child) close() { _ = errors.Join(c.Out.Close(), c.Err.Close()) }

// carrier is a runtime whose commands outlive the agent.
type carrier interface {
	Runtime
	// Resume is the rest of an Exec that another agent has begun.
	Resume(ctx context.Context, c *Child, e ExecSpec) (int, error)
	// Carry is what the next one has to know of the boxes, and Adopt takes it up.
	Carry() ([]byte, error)
	Adopt([]byte) error
	// Under makes the runtime say what it has under way when nobody waits for it.
	Under(*gate)
}
