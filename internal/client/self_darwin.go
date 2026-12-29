package client

import (
	"context"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

const tailscaleApp = "/Applications/Tailscale.app/Contents/MacOS/Tailscale"

func tailscaleCLI(ctx context.Context, args ...string) ([]byte, error) {
	bin, err := exec.LookPath("tailscale")
	if err != nil {
		bin = tailscaleApp
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.WaitDelay = 200 * time.Millisecond // the command may be a script, whose child holds the pipe
	return cmd.Output()
}

var pageRe = regexp.MustCompile(`page size of (\d+)`)

// selfMachine describes the Mac that berth runs on. It only starts tasks.
func selfMachine(name string) api.Machine {
	m := api.Machine{Name: name, Kind: "launcher", State: "online", Self: true, LastSeenMS: time.Now().UnixMilli(), AgentVersion: api.Version, CPUTotal: runtime.NumCPU()}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "/usr/sbin/sysctl", "-n", "hw.memsize").Output(); err == nil {
		n, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
		m.MemTotalMB = int(n >> 20)
	}
	if out, err := exec.CommandContext(ctx, "/usr/bin/vm_stat").Output(); err == nil {
		page := 16384
		if g := pageRe.FindSubmatch(out); g != nil {
			page, _ = strconv.Atoi(string(g[1]))
		}
		pages := 0
		for l := range strings.Lines(string(out)) {
			k, v, _ := strings.Cut(l, ":")
			switch k {
			case "Pages active", "Pages wired down", "Pages occupied by compressor":
				n, _ := strconv.Atoi(strings.Trim(v, " .\n"))
				pages += n
			}
		}
		m.MemUsedMB = pages * page >> 20
	}
	// Two samples a second apart; the first one is an average since boot.
	if out, err := exec.CommandContext(ctx, "/usr/sbin/iostat", "-n", "0", "-c", "2", "-w", "1").Output(); err == nil {
		lines := strings.Split(strings.TrimSpace(string(out)), "\n")
		if f := strings.Fields(lines[len(lines)-1]); len(f) >= 3 {
			idle, _ := strconv.ParseFloat(f[2], 64)
			m.CPUUsed = float64(int((100-idle)*float64(m.CPUTotal))) / 100
		}
	}
	var st syscall.Statfs_t
	if syscall.Statfs("/System/Volumes/Data", &st) == nil {
		bs := uint64(st.Bsize)
		m.DiskTotalGB = int(st.Blocks * bs >> 30)
		m.DiskUsedGB = int((st.Blocks - st.Bavail) * bs >> 30)
	}
	return m
}
