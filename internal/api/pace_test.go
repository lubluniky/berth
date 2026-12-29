package api

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestPace(t *testing.T) {
	const ms = time.Millisecond
	for name, c := range map[string]struct {
		every time.Duration
		bytes int
		want  string // "" means that it must be let through
	}{
		"steady":  {20 * ms, 10000, ""},
		"crawl":   {20 * ms, 1, "only"},
		"stopped": {time.Hour, 1, "no data"},
	} {
		// The clock of a bubble: a machine that is busy is not a transfer that has stopped.
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				end := make(chan error, 2)
				p := NewPace(200*ms, 400*ms, 100_000, func(err error) { end <- err })
				defer p.Stop()
				tick := time.NewTicker(c.every)
				defer tick.Stop()
				over := time.After(1500 * ms)
				for {
					select {
					case <-tick.C:
						p.Moved(c.bytes)
					case err := <-end:
						if c.want == "" || !strings.Contains(err.Error(), c.want) {
							t.Fatal(err)
						}
						return
					case <-over:
						if c.want != "" {
							t.Fatal("never ended")
						}
						return
					}
				}
			})
		})
	}
}
