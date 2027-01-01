package client

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Seen with a login that took seven seconds: the first picture said "unreachable" about a server
// that was about to answer, and its question was thrown away. The interval is an hour, so the
// second picture is there only because the question has ended.
func TestTheFirstPictureDoesNotGiveUpOnAServer(t *testing.T) {
	for name, c := range map[string]struct {
		takes       time.Duration
		state, code string
	}{
		"slow": {1500 * time.Millisecond, "online", ""},
		"dead": {time.Hour, "offline", "unreachable"},
	} {
		t.Run(name, func(t *testing.T) {
			emptyHome(t)
			var answers atomic.Int32
			cfg, _ := fleetWith(t, map[string]*atomic.Int64{"bear": ns(c.takes)}, nil,
				fleetHook{statusOnly: true, onStatus: func(string) { answers.Add(1) }})
			cfg.firstLimit, cfg.answerLimit = 300*time.Millisecond, 4*time.Second
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			lines := make(writes, 10)
			go func() { _ = Watch(ctx, cfg, lines, time.Hour) }()
			next := func() api.Machine {
				select {
				case l := <-lines:
					var s api.Snapshot
					if err := json.Unmarshal([]byte(l), &s); err != nil {
						t.Fatal(err)
					}
					return s.Machines[0]
				case <-time.After(20 * time.Second):
					t.Fatal("no picture")
				}
				return api.Machine{}
			}
			if m := next(); m.State != "offline" || m.ErrorCode != "connecting" {
				t.Errorf("first picture: %s, %q", m.State, m.ErrorCode)
			}
			if m := next(); m.State != c.state || m.ErrorCode != c.code {
				t.Errorf("second picture: %s, %q (%s)", m.State, m.ErrorCode, m.Error)
			}
			if n := answers.Load(); c.state == "online" && n != 1 {
				t.Errorf("asked %d times", n)
			}
		})
	}
}
