//go:build !darwin

package client

import (
	"context"
	"os/exec"
	"runtime"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

func tailscaleCLI(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "tailscale", args...)
	cmd.WaitDelay = 200 * time.Millisecond // the command may be a script, whose child holds the pipe
	return cmd.Output()
}

func selfMachine(name string) api.Machine {
	return api.Machine{Name: name, Kind: "launcher", State: "online", Self: true, LastSeenMS: time.Now().UnixMilli(), AgentVersion: api.Version, CPUTotal: runtime.NumCPU()}
}
