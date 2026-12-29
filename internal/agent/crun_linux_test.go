package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/box"
)

const (
	testCID1 = "bb763ec940b4d7276096b139eb17c89408f84a43b9989f80a32766093f57fd53"
	testCID2 = "d9056fe945e31473862d9a65e03cd64ab654c3e675a0c67d6b4d4e2ede5917a4"
)

var testValidConfigJSON = `{
	"ociVersion": "1.0.2",
	"process": {
		"user": {"uid": 0, "gid": 0},
		"env": [
			"PATH=/usr/local/go/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"HOSTNAME=berth",
			"HOME=/root",
			"container=podman",
			"GOTOOLCHAIN=auto"
		],
		"rlimits": [
			{"type": "RLIMIT_NOFILE", "hard": 65536, "soft": 65536},
			{"type": "RLIMIT_CORE", "hard": 1, "soft": 1},
			{"type": "RLIMIT_NPROC", "hard": 4194304, "soft": 4194304}
		],
		"apparmorProfile": "containers-default-0.57.4-apparmor1",
		"selinuxLabel": "system_u:system_r:container_t:s0:c1,c2"
	},
	"linux": {
		"seccomp": {
			"defaultAction": "SCMP_ACT_ERRNO",
			"syscalls": [{"names": ["read", "write"], "action": "SCMP_ACT_ALLOW"}]
		}
	}
}`

type crunHarness struct {
	dir       string
	binDir    string
	storeDir  string
	crunRoot1 string
	crunRoot2 string
	offPath   string
	podmanLog string
}

func newCrunHarness(t *testing.T, crunScript, podmanScript string) *crunHarness {
	t.Helper()
	dir := t.TempDir()
	h := &crunHarness{
		dir:       dir,
		binDir:    filepath.Join(dir, "bin"),
		storeDir:  filepath.Join(dir, "store"),
		crunRoot1: filepath.Join(dir, "crun1"),
		crunRoot2: filepath.Join(dir, "crun2"),
		offPath:   filepath.Join(dir, "crun-exec-off"),
		podmanLog: filepath.Join(dir, "podman.log"),
	}
	for _, d := range []string{h.binDir, filepath.Join(h.storeDir, "overlay-containers"), h.crunRoot1, h.crunRoot2} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Fake choom validates "-n 1000 --" and execs the wrapped binary (restoring h.binDir on PATH
	// because podmanEnv() resets PATH to system directories).
	choomScript := `#!/bin/sh
export PATH="` + h.binDir + `:$PATH"
if [ "$1" != "-n" ] || [ "$2" != "1000" ] || [ "$3" != "--" ]; then
	echo "bad choom args: $*" >&2
	exit 99
fi
shift 3
exec "$@"
`
	if err := os.WriteFile(filepath.Join(h.binDir, "choom"), []byte(choomScript), 0o755); err != nil {
		t.Fatal(err)
	}
	if crunScript != "" {
		if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(crunScript), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if podmanScript == "" {
		podmanScript = `#!/bin/sh
printf '%s\n' "$*" > "` + h.podmanLog + `"
case "$*" in
	*--preserve-fds*)
		printf x >&3
		exec 3>&-
		;;
esac
echo "via-podman"
`
	}
	if err := os.WriteFile(filepath.Join(h.binDir, "podman"), []byte(podmanScript), 0o755); err != nil {
		t.Fatal(err)
	}

	origOff, origStore, origRoots, origBin, origLook, origDir := crunExecOffPath, crunStoreDir, crunRoots, crunBin, crunLookPath, podmanDir
	crunExecOffPath = h.offPath
	crunStoreDir = h.storeDir
	crunRoots = []string{h.crunRoot1, h.crunRoot2}
	crunBin = filepath.Join(h.binDir, "crun")
	crunLookPath = func(file string) (string, error) {
		if _, err := os.Stat(file); err != nil {
			return "", err
		}
		return file, nil
	}
	podmanDir = dir
	t.Setenv("PATH", h.binDir+":"+os.Getenv("PATH"))
	t.Cleanup(func() {
		crunExecOffPath, crunStoreDir, crunRoots, crunBin, crunLookPath, podmanDir = origOff, origStore, origRoots, origBin, origLook, origDir
	})
	return h
}

func (h *crunHarness) writeContainers(t *testing.T, filename, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(h.storeDir, "overlay-containers", filename), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (h *crunHarness) writeCrunState(t *testing.T, root, cid, status, config string) {
	t.Helper()
	dir := filepath.Join(root, cid)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if status != "" {
		if err := os.WriteFile(filepath.Join(dir, "status"), []byte(status), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if config != "" {
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(config), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBuildCrunProcessInvariants(t *testing.T) {
	base := &ociProcess{
		Env: []string{
			"PATH=/usr/local/go/bin:/usr/bin:/bin",
			"HOSTNAME=berth",
			"HOME=/root",
			"GOTOOLCHAIN=auto",
		},
		Rlimits: []ociRlimit{
			{Type: "RLIMIT_NPROC", Hard: 4194304, Soft: 4194304},
			{Type: "RLIMIT_CORE", Hard: 999, Soft: 999}, // must be overridden back to 1:1
		},
		ApparmorProfile: "containers-default-0.57.4-apparmor1",
		SelinuxLabel:    "system_u:system_r:container_t:s0",
	}

	wantCaps := []string{
		"CAP_CHOWN",
		"CAP_DAC_OVERRIDE",
		"CAP_FOWNER",
		"CAP_FSETID",
		"CAP_KILL",
		"CAP_SETGID",
		"CAP_SETUID",
		"CAP_NET_BIND_SERVICE",
	}
	forbiddenCaps := []string{"CAP_SYS_ADMIN", "CAP_NET_RAW", "CAP_SYS_PTRACE", "CAP_NET_ADMIN", "CAP_DAC_READ_SEARCH"}

	t.Run("non-root box-exec", func(t *testing.T) {
		p := buildCrunProcess("bear-abc123", ExecSpec{
			Args: []string{"box-exec", "go test ./..."},
			Cwd:  "sub/pkg",
			Env:  map[string]string{"FOO": "bar", "CI": "custom"},
		}, base)

		if p.Terminal {
			t.Fatal("terminal must be false")
		}
		if p.User.UID != box.UID || p.User.GID != box.UID {
			t.Fatalf("user = %+v, want %d:%d", p.User, box.UID, box.UID)
		}
		if p.Cwd != "/work/sub/pkg" {
			t.Fatalf("cwd = %q, want /work/sub/pkg", p.Cwd)
		}
		if !slices.Equal(p.Args, []string{helper, "box-exec", "go test ./..."}) {
			t.Fatalf("args = %v", p.Args)
		}
		if p.OOMScoreAdj == nil || *p.OOMScoreAdj != taskOOMScore {
			t.Fatalf("oomScoreAdj = %v, want %d", p.OOMScoreAdj, taskOOMScore)
		}
		if p.NoNewPrivileges {
			t.Fatal("noNewPrivileges must stay false in process.json so AppArmor transition succeeds before box-exec sets PR_SET_NO_NEW_PRIVS")
		}
		if p.ApparmorProfile != base.ApparmorProfile || p.SelinuxLabel != base.SelinuxLabel {
			t.Fatalf("MAC labels lost: %q / %q", p.ApparmorProfile, p.SelinuxLabel)
		}

		// Rlimits: exact RLIMIT_CORE=1:1 and RLIMIT_NOFILE=65536:65536.
		rlims := map[string]ociRlimit{}
		for _, r := range p.Rlimits {
			rlims[r.Type] = r
		}
		if c, ok := rlims["RLIMIT_CORE"]; !ok || c.Soft != 1 || c.Hard != 1 {
			t.Fatalf("RLIMIT_CORE = %+v, want 1:1", c)
		}
		if n, ok := rlims["RLIMIT_NOFILE"]; !ok || n.Soft != 65536 || n.Hard != 65536 {
			t.Fatalf("RLIMIT_NOFILE = %+v, want 65536:65536", n)
		}
		if p, ok := rlims["RLIMIT_NPROC"]; !ok || p.Soft != 4194304 || p.Hard != 4194304 {
			t.Fatalf("RLIMIT_NPROC = %+v, want 4194304:4194304", p)
		}

		// Capabilities: exact whitelist in Bounding, empty in Effective/Permitted/Inheritable/Ambient.
		if p.Capabilities == nil {
			t.Fatal("capabilities missing")
		}
		if !slices.Equal(p.Capabilities.Bounding, wantCaps) {
			t.Fatalf("bounding = %v, want %v", p.Capabilities.Bounding, wantCaps)
		}
		for _, bad := range forbiddenCaps {
			if slices.Contains(p.Capabilities.Bounding, bad) || slices.Contains(p.Capabilities.Effective, bad) || slices.Contains(p.Capabilities.Permitted, bad) {
				t.Fatalf("forbidden capability %s present", bad)
			}
		}
		if len(p.Capabilities.Effective) != 0 || len(p.Capabilities.Permitted) != 0 || len(p.Capabilities.Inheritable) != 0 || len(p.Capabilities.Ambient) != 0 {
			t.Fatalf("non-root must have empty effective/permitted/inheritable/ambient, got %+v", p.Capabilities)
		}

		// Env: preserves base image vars, sets HOME/BERTH/cacheEnv, overrides CI with e.Env, no duplicate keys.
		envMap := map[string]string{}
		for _, kv := range p.Env {
			k, v, ok := strings.Cut(kv, "=")
			if !ok {
				t.Fatalf("malformed env %q", kv)
			}
			if _, dup := envMap[k]; dup {
				t.Fatalf("duplicate env key %q", k)
			}
			envMap[k] = v
		}
		wantEnv := map[string]string{
			"PATH":        "/usr/local/go/bin:/usr/bin:/bin",
			"HOSTNAME":    "berth",
			"GOTOOLCHAIN": "auto",
			"HOME":        box.Home,
			"BERTH":       "bear-abc123",
			"CI":          "custom",
			"FOO":         "bar",
			"GOCACHE":     "/cache/go-build",
			"GOMODCACHE":  "/cache/go-mod",
		}
		for k, want := range wantEnv {
			if got := envMap[k]; got != want {
				t.Errorf("env[%s] = %q, want %q", k, got, want)
			}
		}

		// Verify wire JSON contains explicit OCI fields.
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		s := string(raw)
		for _, needle := range []string{`"oomScoreAdj":1000`, `"noNewPrivileges":false`, `"RLIMIT_CORE"`, `"RLIMIT_NOFILE"`, `"effective":[]`} {
			if !strings.Contains(s, needle) {
				t.Errorf("marshaled process.json missing %s: %s", needle, s)
			}
		}
	})

	t.Run("root box-setup", func(t *testing.T) {
		p := buildCrunProcess("bear-abc123", ExecSpec{
			Args: []string{"box-setup"},
			Root: true,
		}, base)

		if p.User.UID != 0 || p.User.GID != 0 {
			t.Fatalf("root user = %+v, want 0:0", p.User)
		}
		if p.Cwd != "/" {
			t.Fatalf("cwd = %q, want /", p.Cwd)
		}
		if !slices.Equal(p.Capabilities.Bounding, wantCaps) || !slices.Equal(p.Capabilities.Effective, wantCaps) || !slices.Equal(p.Capabilities.Permitted, wantCaps) {
			t.Fatalf("root caps = %+v, want whitelist in bounding/effective/permitted", p.Capabilities)
		}
		if len(p.Capabilities.Inheritable) != 0 || len(p.Capabilities.Ambient) != 0 {
			t.Fatalf("root inheritable/ambient must be empty, got %+v", p.Capabilities)
		}
		for _, bad := range forbiddenCaps {
			if slices.Contains(p.Capabilities.Bounding, bad) || slices.Contains(p.Capabilities.Effective, bad) || slices.Contains(p.Capabilities.Permitted, bad) {
				t.Fatalf("forbidden capability %s present for root", bad)
			}
		}
		if !slices.Contains(p.Env, "HOME=/root") {
			t.Fatalf("root env missing HOME=/root: %v", p.Env)
		}
		for _, kv := range p.Env {
			if strings.HasPrefix(kv, "BERTH=") || strings.HasPrefix(kv, "CI=") {
				t.Fatalf("non-box-exec must not set %q", kv)
			}
		}
	})
}

func TestCrunCmdFlags(t *testing.T) {
	c1 := crunCmd(context.Background(), "/usr/bin/crun", "/run/crun", testCID1, "/proc/self/fd/3", 0)
	want1 := []string{"choom", "-n", "1000", "--", "/usr/bin/crun", "--root", "/run/crun", "exec", "--process", "/proc/self/fd/3", testCID1}
	if !slices.Equal(c1.Args, want1) {
		t.Fatalf("args without Begun = %v, want %v", c1.Args, want1)
	}

	c2 := crunCmd(context.Background(), "/usr/bin/crun", "/run/crun", testCID1, "/proc/self/fd/4", 1)
	want2 := []string{"choom", "-n", "1000", "--", "/usr/bin/crun", "--root", "/run/crun", "exec", "--preserve-fds", "1", "--process", "/proc/self/fd/4", testCID1}
	if !slices.Equal(c2.Args, want2) {
		t.Fatalf("args with Begun = %v, want %v", c2.Args, want2)
	}
}

func TestLocateCrunContainerAndFallbacks(t *testing.T) {
	h := newCrunHarness(t, "#!/bin/sh\nexit 0\n", "")
	h.writeContainers(t, "containers.json", `[
		{"id":"not-a-hex-id","names":["berth-badid"]},
		{"id":"`+testCID1+`","names":["berth-box1"]},
		{"id":"`+testCID2+`","names":["berth-box2"]}
	]`)
	h.writeContainers(t, "volatile-containers.json", `[{"id":"`+testCID2+`","names":["berth-vol"]}]`)

	// Missing status -> not found.
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1"); ok {
		t.Fatal("must not match without status and config.json")
	}
	// Valid config.json WITHOUT status -> must not match (fallback to podman).
	h.writeCrunState(t, h.crunRoot1, testCID1, "", testValidConfigJSON)
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1"); ok {
		t.Fatal("must reject container when status file is missing even if config.json is valid")
	}
	// Valid config.json with empty status file -> must not match.
	if err := os.WriteFile(filepath.Join(h.crunRoot1, testCID1, "status"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1"); ok {
		t.Fatal("must reject container when status file is empty")
	}
	// Clean up status and config before testing status-only and bad-seccomp cases.
	_ = os.Remove(filepath.Join(h.crunRoot1, testCID1, "status"))
	_ = os.Remove(filepath.Join(h.crunRoot1, testCID1, "config.json"))
	// Status present, config missing -> not found.
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":42}`, "")
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1"); ok {
		t.Fatal("must not match without config.json")
	}
	// Config without seccomp -> rejected (fail closed to podman).
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":42}`, `{"process":{"env":[]},"linux":{}}`)
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1"); ok {
		t.Fatal("must reject config.json without seccomp")
	}
	// Config with SCMP_ACT_ALLOW -> rejected.
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":42}`, `{"process":{"env":[]},"linux":{"seccomp":{"defaultAction":"SCMP_ACT_ALLOW","syscalls":[{"names":["read"],"action":"SCMP_ACT_ALLOW"}]}}}`)
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1"); ok {
		t.Fatal("must reject config.json with permissive seccomp defaultAction")
	}
	// Valid status + config in primary root.
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":42}`, testValidConfigJSON)
	root, cid, cfg, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1")
	if !ok || root != h.crunRoot1 || cid != testCID1 || cfg == nil || cfg.Process == nil {
		t.Fatalf("locate box1 = %q %q %v %v", root, cid, cfg, ok)
	}
	// Secondary root + volatile-containers.json.
	h.writeCrunState(t, h.crunRoot2, testCID2, `{"pid":99}`, testValidConfigJSON)
	root, cid, _, ok = locateCrunContainer(h.storeDir, crunRoots, "berth-vol")
	if !ok || root != h.crunRoot2 || cid != testCID2 {
		t.Fatalf("locate volatile box2 = %q %q %v", root, cid, ok)
	}
	// Invalid container ID never matches.
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-badid"); ok {
		t.Fatal("invalid container id matched")
	}
	// Corrupted containers.json falls back cleanly without panic.
	h.writeContainers(t, "containers.json", `[{"id":`)
	if _, _, _, ok := locateCrunContainer(h.storeDir, crunRoots, "berth-box1"); ok {
		t.Fatal("corrupted containers.json must not match")
	}
}

func TestPodmanExecFallbackGuards(t *testing.T) {
	crunScript := `#!/bin/sh
case "$*" in
	*--preserve-fds*)
		printf x >&3
		exec 3>&-
		;;
esac
echo "via-crun"
`
	h := newCrunHarness(t, crunScript, "")
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-b1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":123}`, testValidConfigJSON)

	runOnce := func(p *Podman, id string, carried bool) string {
		t.Helper()
		var out, errs bytes.Buffer
		var begun atomic.Int32
		spec := ExecSpec{Args: []string{"box-setup"}, Root: true, Stdout: &out, Stderr: &errs}
		if carried {
			spec = ExecSpec{Args: []string{"box-exec", "true"}, Stdout: &out, Stderr: &errs, Begun: func() { begun.Add(1) }}
		}
		code, err := p.Exec(context.Background(), id, spec)
		if err != nil || code != 0 {
			t.Fatalf("Exec(%s, carried=%v): code=%d err=%v stderr=%q", id, carried, code, err, errs.String())
		}
		if carried && begun.Load() != 1 {
			t.Fatalf("Exec(%s, carried=true): Begun count = %d, want 1", id, begun.Load())
		}
		return strings.TrimSpace(out.String())
	}

	primary := NewPodman(&Config{Name: "bear", Class: "primary"})
	guest := NewPodman(&Config{Name: "barn", Class: "guest"})
	nilCfg := NewPodman(nil)

	// 1. Primary uses crun exec (both direct and carried).
	if got := runOnce(primary, "b1", false); got != "via-crun" {
		t.Fatalf("primary direct got %q, want via-crun", got)
	}
	if got := runOnce(primary, "b1", true); got != "via-crun" {
		t.Fatalf("primary carried got %q, want via-crun", got)
	}
	// 2. Guest and nil Config ALWAYS fall back to podman exec.
	if got := runOnce(guest, "b1", false); got != "via-podman" {
		t.Fatalf("guest direct got %q, want via-podman", got)
	}
	if got := runOnce(guest, "b1", true); got != "via-podman" {
		t.Fatalf("guest carried got %q, want via-podman", got)
	}
	if got := runOnce(nilCfg, "b1", false); got != "via-podman" {
		t.Fatalf("nil cfg got %q, want via-podman", got)
	}
	// 3. Unknown container (no cid/state) falls back to podman exec.
	if got := runOnce(primary, "missing", false); got != "via-podman" {
		t.Fatalf("missing state got %q, want via-podman", got)
	}
	// 4. Kill-switch /var/lib/berth/crun-exec-off immediately switches live Podman back to podman exec without restart.
	if err := os.WriteFile(h.offPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := runOnce(primary, "b1", false); got != "via-podman" {
		t.Fatalf("with crun-exec-off direct got %q, want via-podman", got)
	}
	if got := runOnce(primary, "b1", true); got != "via-podman" {
		t.Fatalf("with crun-exec-off carried got %q, want via-podman", got)
	}
	// Removing kill-switch re-enables crun exec without restart.
	if err := os.Remove(h.offPath); err != nil {
		t.Fatal(err)
	}
	if got := runOnce(primary, "b1", false); got != "via-crun" {
		t.Fatalf("after removing crun-exec-off got %q, want via-crun", got)
	}
	// 5. Missing crun binary falls back cleanly to podman exec.
	if err := os.Remove(filepath.Join(h.binDir, "crun")); err != nil {
		t.Fatal(err)
	}
	if got := runOnce(primary, "b1", false); got != "via-podman" {
		t.Fatalf("without crun binary got %q, want via-podman", got)
	}
}

func TestCrunExecDirectIOExitAndCancel(t *testing.T) {
	h := newCrunHarness(t, "", "")
	capProc := filepath.Join(h.dir, "proc.json")
	capArgs := filepath.Join(h.dir, "args.txt")
	script := `#!/bin/sh
root=""
proc=""
pfds=""
cid=""
while [ $# -gt 0 ]; do
	case "$1" in
		--root) root="$2"; shift 2 ;;
		--process) proc="$2"; shift 2 ;;
		--preserve-fds) pfds="$2"; shift 2 ;;
		exec) shift ;;
		*) cid="$1"; shift ;;
	esac
done
cat "$proc" > "` + capProc + `"
printf 'root=%s\nproc=%s\npfds=%s\ncid=%s\n' "$root" "$proc" "$pfds" "$cid" > "` + capArgs + `"
mode=$(grep -o '"mode=[^"]*"' "` + capProc + `" | head -n1 | tr -d '"' | cut -d= -f2)
case "$mode" in
	echo-io)
		in=$(cat)
		printf 'in:%s\n' "$in"
		printf 'err:%s\n' "$in" >&2
		exit 7
		;;
	hang)
		exec sleep 30
		;;
esac
exit 0
`
	if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-io1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":77}`, testValidConfigJSON)

	p := NewPodman(&Config{Name: "bear", Class: "primary"})

	// 1. Stdin/Stdout/Stderr + non-zero exit code + process.json via /proc/self/fd/3.
	var stdout, stderr bytes.Buffer
	code, err := p.Exec(context.Background(), "io1", ExecSpec{
		Args:   []string{"box-untar", "/work"},
		Env:    map[string]string{"mode": "echo-io"},
		Stdin:  strings.NewReader("payload-12345"),
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil || code != 7 {
		t.Fatalf("Exec io: code=%d err=%v stderr=%q", code, err, stderr.String())
	}
	if stdout.String() != "in:payload-12345\n" || stderr.String() != "err:payload-12345\n" {
		t.Fatalf("stdio mismatch: out=%q err=%q", stdout.String(), stderr.String())
	}
	argsRaw, err := os.ReadFile(capArgs)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(argsRaw), "proc=/proc/self/fd/3\n") || !strings.Contains(string(argsRaw), "pfds=\n") || !strings.Contains(string(argsRaw), "cid="+testCID1+"\n") {
		t.Fatalf("unexpected crun args:\n%s", argsRaw)
	}
	var gotProc ociProcess
	procBytes, err := os.ReadFile(capProc)
	if err != nil || json.Unmarshal(procBytes, &gotProc) != nil {
		t.Fatalf("invalid process.json (%v): %s", err, procBytes)
	}
	if gotProc.User.UID != box.UID || !slices.Equal(gotProc.Args, []string{helper, "box-untar", "/work"}) {
		t.Fatalf("unexpected process.json: %+v", gotProc)
	}

	// 2. Context cancellation kills crun and returns context error.
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	code, err = p.Exec(ctx, "io1", ExecSpec{
		Args: []string{"box-untar", "/work"},
		Env:  map[string]string{"mode": "hang"},
	})
	if !errors.Is(err, context.DeadlineExceeded) || code != -1 {
		t.Fatalf("cancel direct: code=%d err=%v, want -1 / DeadlineExceeded", code, err)
	}
}

func TestCrunExecCarriedBegunExitAndCancel(t *testing.T) {
	h := newCrunHarness(t, "", "")
	capProc := filepath.Join(h.dir, "proc-carried.json")
	capArgs := filepath.Join(h.dir, "args-carried.txt")
	script := `#!/bin/sh
root=""
proc=""
pfds=""
cid=""
while [ $# -gt 0 ]; do
	case "$1" in
		--root) root="$2"; shift 2 ;;
		--process) proc="$2"; shift 2 ;;
		--preserve-fds) pfds="$2"; shift 2 ;;
		exec) shift ;;
		*) cid="$1"; shift ;;
	esac
done
cat "$proc" > "` + capProc + `"
printf 'root=%s\nproc=%s\npfds=%s\ncid=%s\n' "$root" "$proc" "$pfds" "$cid" > "` + capArgs + `"
mode=$(grep -o '"mode=[^"]*"' "` + capProc + `" | head -n1 | tr -d '"' | cut -d= -f2)
case "$mode" in
	ok)
		printf x >&3
		exec 3>&-
		echo "out-carried"
		echo "err-carried" >&2
		exit 42
		;;
	crun-fail-before-begun)
		echo "container not running" >&2
		exit 1
		;;
	hang)
		printf x >&3
		exec 3>&-
		echo "started"
		exec sleep 30
		;;
esac
`
	if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-c1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":88}`, testValidConfigJSON)

	p := NewPodman(&Config{Name: "bear", Class: "primary"})

	// 1. Begun fires via fd 3, process.json read via fd 4, stdout/stderr/exit code propagated.
	var out, errs bytes.Buffer
	var begun, ended atomic.Int32
	var child *Child
	code, err := p.Exec(context.Background(), "c1", ExecSpec{
		Args:   []string{"box-exec", "exit 42"},
		Env:    map[string]string{"mode": "ok"},
		Stdout: &out,
		Stderr: &errs,
		Begun:  func() { begun.Add(1) },
		Child:  func(c *Child) { child = c },
		Ended:  func() { ended.Add(1) },
	})
	if err != nil || code != 42 {
		t.Fatalf("carried ok: code=%d err=%v stderr=%q", code, err, errs.String())
	}
	if begun.Load() != 1 || ended.Load() != 1 || child == nil || child.PID <= 0 {
		t.Fatalf("callbacks: begun=%d ended=%d child=%+v", begun.Load(), ended.Load(), child)
	}
	if out.String() != "out-carried\n" || errs.String() != "err-carried\n" {
		t.Fatalf("stdio: out=%q err=%q", out.String(), errs.String())
	}
	argsRaw, err := os.ReadFile(capArgs)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(argsRaw), "proc=/proc/self/fd/4\n") || !strings.Contains(string(argsRaw), "pfds=1\n") {
		t.Fatalf("carried crun args:\n%s", argsRaw)
	}

	// 2. crun runtime failure before Begun translates exit code 1 -> 125 (matches podman contract).
	begun.Store(0)
	out.Reset()
	errs.Reset()
	code, err = p.Exec(context.Background(), "c1", ExecSpec{
		Args:   []string{"box-exec", "true"},
		Env:    map[string]string{"mode": "crun-fail-before-begun"},
		Stdout: &out,
		Stderr: &errs,
		Begun:  func() { begun.Add(1) },
	})
	if err != nil || code != 125 || begun.Load() != 0 {
		t.Fatalf("crun fail before begun: code=%d err=%v begun=%d, want 125 / nil / 0", code, err, begun.Load())
	}

	// 3. Pre-canceled context returns immediately without starting crun.
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	code, err = p.Exec(preCtx, "c1", ExecSpec{
		Args:   []string{"box-exec", "true"},
		Stdout: &out,
		Stderr: &errs,
		Begun:  func() { t.Error("Begun must not fire on pre-canceled ctx") },
	})
	if !errors.Is(err, context.Canceled) || code != -1 {
		t.Fatalf("pre-canceled carried: code=%d err=%v, want -1 / Canceled", code, err)
	}

	// 4. Cancellation after Begun kills child and returns context error.
	ctx, cancel := context.WithCancel(context.Background())
	out.Reset()
	errs.Reset()
	begunCh := make(chan struct{})
	codeCh := make(chan struct {
		code int
		err  error
	}, 1)
	go func() {
		c, e := p.Exec(ctx, "c1", ExecSpec{
			Args:   []string{"box-exec", "sleep 30"},
			Env:    map[string]string{"mode": "hang"},
			Stdout: &out,
			Stderr: &errs,
			Begun:  func() { close(begunCh) },
		})
		codeCh <- struct {
			code int
			err  error
		}{c, e}
	}()
	select {
	case <-begunCh:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("Begun did not fire")
	}
	cancel()
	res := <-codeCh
	if !errors.Is(res.err, context.Canceled) || res.code != -1 {
		t.Fatalf("cancel carried: code=%d err=%v, want -1 / Canceled", res.code, res.err)
	}

	// 5. Repeated direct and carried execs must not leak file descriptors (memfd / Begun pipe).
	openFDs := func() int {
		ents, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		return len(ents)
	}
	// Warm up once, then compare before/after 15 direct + 15 carried invocations.
	_, _ = p.Exec(context.Background(), "c1", ExecSpec{Args: []string{"box-setup"}, Root: true})
	before := openFDs()
	for range 15 {
		if c, e := p.Exec(context.Background(), "c1", ExecSpec{Args: []string{"box-setup"}, Root: true}); e != nil || c != 0 {
			t.Fatalf("fd-check direct: %d %v", c, e)
		}
		var bo, be bytes.Buffer
		if c, e := p.Exec(context.Background(), "c1", ExecSpec{
			Args:   []string{"box-exec", "true"},
			Env:    map[string]string{"mode": "ok"},
			Stdout: &bo,
			Stderr: &be,
			Begun:  func() {},
		}); e != nil || c != 42 {
			t.Fatalf("fd-check carried: %d %v", c, e)
		}
	}
	if after := openFDs(); after > before+2 {
		t.Fatalf("fd leak detected: before=%d after=%d", before, after)
	}
}

func TestCrunNeverPassesHostDevNull(t *testing.T) {
	h := newCrunHarness(t, "", "")
	report := filepath.Join(h.dir, "fds.txt")
	script := `#!/bin/sh
case "$*" in
	*--preserve-fds*)
		printf x >&3
		exec 3>&-
		;;
esac
# Save original fd 1 and fd 2 before command substitutions and 2>/dev/null replace them.
exec 5>&1 6>&2
f0=$(readlink /proc/self/fd/0 2>/dev/null || echo unknown)
t0=$(stat -L -c '%F' /proc/self/fd/0 2>/dev/null || echo unknown)
f1=$(readlink /proc/self/fd/5 2>/dev/null || echo unknown)
t1=$(stat -L -c '%F' /proc/self/fd/5 2>/dev/null || echo unknown)
f2=$(readlink /proc/self/fd/6 2>/dev/null || echo unknown)
t2=$(stat -L -c '%F' /proc/self/fd/6 2>/dev/null || echo unknown)
in_bytes=$(wc -c < /proc/self/fd/0 | tr -d ' ')
printf 'fd0=%s|%s\nfd1=%s|%s\nfd2=%s|%s\nstdin_bytes=%s\n' "$f0" "$t0" "$f1" "$t1" "$f2" "$t2" "$in_bytes" > "` + report + `"
`
	if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-null1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":77}`, testValidConfigJSON)
	p := NewPodman(&Config{Name: "bear", Class: "primary"})

	check := func(name string, spec ExecSpec) {
		t.Helper()
		_ = os.Remove(report)
		code, err := p.Exec(context.Background(), "null1", spec)
		if err != nil || code != 0 {
			t.Fatalf("%s: code=%d err=%v", name, code, err)
		}
		b, err := os.ReadFile(report)
		if err != nil {
			t.Fatalf("%s: read report: %v", name, err)
		}
		s := string(b)
		if strings.Contains(s, "/dev/null") || strings.Contains(s, "character special file") {
			t.Fatalf("%s: crun received host /dev/null on stdio:\n%s", name, s)
		}
		if !strings.Contains(s, "stdin_bytes=0\n") {
			t.Fatalf("%s: expected clean EOF on stdin:\n%s", name, s)
		}
	}

	check("direct-nil-stdio", ExecSpec{Args: []string{"box-setup"}, Root: true})
	var out, errs bytes.Buffer
	check("carried-nil-stdin", ExecSpec{Args: []string{"box-exec", "true"}, Stdout: &out, Stderr: &errs, Begun: func() {}})
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer devNull.Close()
	check("direct-explicit-devnull", ExecSpec{Args: []string{"box-setup"}, Root: true, Stdin: devNull, Stdout: devNull, Stderr: devNull})
}

func TestCrunPipePermissions0777(t *testing.T) {
	h := newCrunHarness(t, "", "")
	report := filepath.Join(h.dir, "modes.txt")
	script := `#!/bin/sh
case "$*" in
	*--preserve-fds*)
		printf x >&3
		exec 3>&-
		;;
esac
# Save original fd 1 before $(...) replaces fd 1 with a subshell capture pipe.
exec 5>&1
m1=$(stat -L -c '%a' /proc/self/fd/5)
m2=$(stat -L -c '%a' /proc/self/fd/2)
printf 'fd1=%s\nfd2=%s\n' "$m1" "$m2" > "` + report + `"
echo ok-out
echo ok-err >&2
`
	if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-perm1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":77}`, testValidConfigJSON)
	p := NewPodman(&Config{Name: "bear", Class: "primary"})

	for _, tc := range []struct {
		name    string
		carried bool
	}{
		{"carried", true},
		{"direct", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(report)
			var out, errs bytes.Buffer
			spec := ExecSpec{Args: []string{"box-setup"}, Root: true, Stdout: &out, Stderr: &errs}
			if tc.carried {
				spec = ExecSpec{Args: []string{"box-exec", "echo ok"}, Stdout: &out, Stderr: &errs, Begun: func() {}}
			}
			code, err := p.Exec(context.Background(), "perm1", spec)
			if err != nil || code != 0 {
				t.Fatalf("code=%d err=%v stderr=%q", code, err, errs.String())
			}
			b, err := os.ReadFile(report)
			if err != nil {
				t.Fatal(err)
			}
			want := "fd1=777\nfd2=777\n"
			if string(b) != want {
				t.Fatalf("pipe modes =\n%s, want:\n%s", string(b), want)
			}
		})
	}
}

func killPIDFile(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		return
	}
	for f := range strings.FieldsSeq(string(b)) {
		if pid, err := strconv.Atoi(f); err == nil && pid > 1 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
}

func TestCrunDrainFastWithBackgroundDescendantAndCancel(t *testing.T) {
	h := newCrunHarness(t, "", "")
	pidFile := filepath.Join(h.dir, "bg.pid")
	script := `#!/bin/sh
proc=""
while [ $# -gt 0 ]; do
	case "$1" in
		--root|--preserve-fds) shift 2 ;;
		--process) proc="$2"; shift 2 ;;
		exec) shift ;;
		*) shift ;;
	esac
done
mode=$(grep -o '"mode=[^"]*"' "$proc" | head -n1 | tr -d '"' | cut -d= -f2)
case "$mode" in
	bg-exit)
		case "$proc" in */4) printf x >&3; exec 3>&- ;; esac
		sleep 30 &
		echo $! >> "` + pidFile + `"
		echo "hi"
		exit 0
		;;
	bg-spam-cancel)
		case "$proc" in */4) printf x >&3; exec 3>&- ;; esac
		(while true; do echo tick; sleep 0.05; done) &
		echo $! >> "` + pidFile + `"
		exec sleep 30
		;;
esac
exit 0
`
	if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-drain1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":77}`, testValidConfigJSON)
	p := NewPodman(&Config{Name: "bear", Class: "primary"})
	t.Cleanup(func() { killPIDFile(t, pidFile) })

	const cancelLimit = 500 * time.Millisecond
	const idleMin = 900 * time.Millisecond
	const idleMax = 1600 * time.Millisecond

	t.Run("carried background descendant exits fast and keeps output", func(t *testing.T) {
		var out, errs bytes.Buffer
		start := time.Now()
		code, err := p.Exec(context.Background(), "drain1", ExecSpec{
			Args:   []string{"box-exec", "sleep 30 & echo hi"},
			Env:    map[string]string{"mode": "bg-exit"},
			Stdout: &out,
			Stderr: &errs,
			Begun:  func() {},
		})
		took := time.Since(start)
		if err != nil || code != 0 {
			t.Fatalf("code=%d err=%v stderr=%q", code, err, errs.String())
		}
		if out.String() != "hi\n" {
			t.Fatalf("stdout = %q, want \"hi\\n\"", out.String())
		}
		if took < idleMin || took >= idleMax {
			t.Fatalf("carried bg descendant took %s, want [%s, %s)", took, idleMin, idleMax)
		}
	})

	t.Run("direct background descendant exits fast and keeps output", func(t *testing.T) {
		var out, errs bytes.Buffer
		start := time.Now()
		code, err := p.Exec(context.Background(), "drain1", ExecSpec{
			Args:   []string{"box-setup"},
			Root:   true,
			Env:    map[string]string{"mode": "bg-exit"},
			Stdout: &out,
			Stderr: &errs,
		})
		took := time.Since(start)
		if err != nil || code != 0 {
			t.Fatalf("code=%d err=%v stderr=%q", code, err, errs.String())
		}
		if out.String() != "hi\n" {
			t.Fatalf("stdout = %q, want \"hi\\n\"", out.String())
		}
		if took < idleMin || took >= idleMax {
			t.Fatalf("direct bg descendant took %s, want [%s, %s)", took, idleMin, idleMax)
		}
	})

	t.Run("carried cancel with spamming descendant returns fast", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var out, errs bytes.Buffer
		begunCh := make(chan struct{})
		resCh := make(chan struct {
			code int
			err  error
		}, 1)
		go func() {
			c, e := p.Exec(ctx, "drain1", ExecSpec{
				Args:   []string{"box-exec", "spam"},
				Env:    map[string]string{"mode": "bg-spam-cancel"},
				Stdout: &out,
				Stderr: &errs,
				Begun:  func() { close(begunCh) },
			})
			resCh <- struct {
				code int
				err  error
			}{c, e}
		}()
		select {
		case <-begunCh:
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("Begun did not fire")
		}
		time.Sleep(100 * time.Millisecond)
		cancelAt := time.Now()
		cancel()
		res := <-resCh
		took := time.Since(cancelAt)
		if !errors.Is(res.err, context.Canceled) || res.code != -1 {
			t.Fatalf("code=%d err=%v, want -1 / Canceled", res.code, res.err)
		}
		if took >= cancelLimit {
			t.Fatalf("carried cancel took %s, want < %s", took, cancelLimit)
		}
	})

	t.Run("direct cancel with spamming descendant returns fast", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()
		var out, errs bytes.Buffer
		start := time.Now()
		code, err := p.Exec(ctx, "drain1", ExecSpec{
			Args:   []string{"box-setup"},
			Root:   true,
			Env:    map[string]string{"mode": "bg-spam-cancel"},
			Stdout: &out,
			Stderr: &errs,
		})
		took := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) || code != -1 {
			t.Fatalf("code=%d err=%v, want -1 / DeadlineExceeded", code, err)
		}
		if took >= 120*time.Millisecond+cancelLimit {
			t.Fatalf("direct cancel took %s, want < %s", took, 120*time.Millisecond+cancelLimit)
		}
	})

	t.Run("Resume after Swap drains fast on bg descendant", func(t *testing.T) {
		var out, errs bytes.Buffer
		cmd := execCommandShell(t, `sleep 30 & echo $! >> "`+pidFile+`"; echo resumed-hi; exit 0`)
		c, err := begin(cmd, ExecSpec{Stdout: &out, Stderr: &errs})
		if err != nil {
			t.Fatal(err)
		}
		// Simulate handover: a fresh Child with only PID, Out, Err enters Resume.
		resumed := &Child{PID: c.PID, Out: c.Out, Err: c.Err}
		start := time.Now()
		code, err := p.Resume(context.Background(), resumed, ExecSpec{Stdout: &out, Stderr: &errs})
		took := time.Since(start)
		if err != nil || code != 0 {
			t.Fatalf("Resume bg-exit: code=%d err=%v", code, err)
		}
		if out.String() != "resumed-hi\n" {
			t.Fatalf("Resume stdout = %q, want \"resumed-hi\\n\"", out.String())
		}
		if took < idleMin || took >= idleMax {
			t.Fatalf("Resume bg descendant took %s, want [%s, %s)", took, idleMin, idleMax)
		}
	})

	t.Run("Resume after Swap drains fast on cancel with spamming descendant", func(t *testing.T) {
		var out2, errs2 bytes.Buffer
		cmd2 := execCommandShell(t, `(while true; do echo tick; sleep 0.05; done) & echo $! >> "`+pidFile+`"; exec sleep 30`)
		c2, err := begin(cmd2, ExecSpec{Stdout: &out2, Stderr: &errs2})
		if err != nil {
			t.Fatal(err)
		}
		resumed2 := &Child{PID: c2.PID, Out: c2.Out, Err: c2.Err}
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()
		start2 := time.Now()
		code2, err2 := p.Resume(ctx, resumed2, ExecSpec{Stdout: &out2, Stderr: &errs2})
		took2 := time.Since(start2)
		if !errors.Is(err2, context.DeadlineExceeded) || code2 != -1 {
			t.Fatalf("Resume cancel: code=%d err=%v, want -1 / DeadlineExceeded", code2, err2)
		}
		if took2 >= 120*time.Millisecond+cancelLimit {
			t.Fatalf("Resume cancel took %s, want < %s", took2, 120*time.Millisecond+cancelLimit)
		}
	})

	t.Run("slow disk writer keeps every byte before drain stops", func(t *testing.T) {
		var buf bytes.Buffer
		// 256 KiB = 4+ reads of up to 64 KiB; first Write stalls 1.25s (> drainIdle 1s)
		// while remaining chunks stay buffered in the kernel pipe. Deleting pipeQueued
		// cuts off draining at ~1.0s and drops all remaining chunks (> 192 KiB).
		const totalBytes = 256 << 10
		slow := &slowWriter{w: &buf, firstDelay: 1250 * time.Millisecond, delay: 50 * time.Millisecond}
		var errs bytes.Buffer
		cmd := execCommandShell(t, `sleep 30 & echo $! >> "`+pidFile+`"; head -c 262144 /dev/zero | tr '\0' A; exit 0`)
		c, err := begin(cmd, ExecSpec{Stdout: slow, Stderr: &errs})
		if err != nil {
			t.Fatal(err)
		}
		// Raise pipe capacity to 256 KiB so the exited child leaves multiple 64 KiB chunks
		// queued in the pipe when drain() begins.
		const fSetPipeSz = 1031
		rc, err := c.Out.SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		var pipeSz uintptr
		if err := rc.Control(func(fd uintptr) {
			r, _, _ := syscall.Syscall(syscall.SYS_FCNTL, fd, fSetPipeSz, totalBytes)
			pipeSz = r
		}); err != nil {
			t.Fatal(err)
		}
		if pipeSz < totalBytes {
			t.Fatalf("F_SETPIPE_SZ returned %d, want >= %d", pipeSz, totalBytes)
		}
		c.follow()
		start := time.Now()
		code, err := c.wait(context.Background(), ExecSpec{Stdout: slow, Stderr: &errs}, true)
		took := time.Since(start)
		if err != nil || code != 0 {
			t.Fatalf("slow writer: code=%d err=%v", code, err)
		}
		if buf.Len() != totalBytes {
			t.Fatalf("slow writer lost output: got %d bytes, want %d", buf.Len(), totalBytes)
		}
		if took >= 4800*time.Millisecond {
			t.Fatalf("slow writer stalled too long: %s", took)
		}
	})

	t.Run("noisy background descendant (yes &) stops under post-exit byte cap", func(t *testing.T) {
		var out, errs bytes.Buffer
		cmd := execCommandShell(t, `echo hi; yes & echo $! >> "`+pidFile+`"; exit 0`)
		c, err := begin(cmd, ExecSpec{Stdout: &out, Stderr: &errs})
		if err != nil {
			t.Fatal(err)
		}
		c.follow()
		start := time.Now()
		code, err := c.wait(context.Background(), ExecSpec{Stdout: &out, Stderr: &errs}, true)
		took := time.Since(start)
		if err != nil || code != 0 {
			t.Fatalf("yes &: code=%d err=%v", code, err)
		}
		if !strings.HasPrefix(out.String(), "hi\n") {
			t.Fatalf("missing initial output before yes &: got %q", out.String()[:min(32, out.Len())])
		}
		if took >= 1*time.Second {
			t.Fatalf("yes & stalled drain for %s, want < 1s", took)
		}
		if out.Len() >= 8<<20 {
			t.Fatalf("yes & poured %d bytes into log, want < 8 MiB", out.Len())
		}
	})

	t.Run("ctx cancellation arriving during drain cuts off promptly", func(t *testing.T) {
		var buf bytes.Buffer
		// Throttle writes to ~2 MiB/s (64 KiB every 30ms) while a background "yes &" keeps
		// the pipe full (pipeQueued > 0, so drainIdle never fires) and drainMaxBytes (4 MiB)
		// would otherwise take ~2s. Canceling ctx mid-drain must cut it off within ~150ms.
		slow := &slowWriter{w: &buf, delay: 30 * time.Millisecond}
		var errs bytes.Buffer
		cmd := execCommandShell(t, `yes & echo $! >> "`+pidFile+`"; exit 0`)
		c, err := begin(cmd, ExecSpec{Stdout: slow, Stderr: &errs})
		if err != nil {
			t.Fatal(err)
		}
		c.follow()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		resCh := make(chan struct {
			code int
			err  error
		}, 1)
		go func() {
			code, err := c.wait(ctx, ExecSpec{Stdout: slow, Stderr: &errs}, true)
			resCh <- struct {
				code int
				err  error
			}{code, err}
		}()
		// Let main process exit and enter drain while pipe stays full, then cancel mid-drain.
		time.Sleep(200 * time.Millisecond)
		select {
		case res := <-resCh:
			t.Fatalf("drain already exited before cancel arrived: %+v", res)
		default:
		}
		cancelAt := time.Now()
		cancel()
		res := <-resCh
		took := time.Since(cancelAt)
		if res.err != nil || res.code != 0 {
			t.Fatalf("cancel mid-drain: code=%d err=%v, want 0 / nil (main process already exited)", res.code, res.err)
		}
		if took >= 500*time.Millisecond {
			t.Fatalf("cancel mid-drain took %s, want < 500ms", took)
		}
	})
}

type failAfterWriter struct {
	limit   int
	written int
	err     error
}

func (w *failAfterWriter) Write(p []byte) (int, error) {
	if w.written >= w.limit {
		return 0, w.err
	}
	rem := w.limit - w.written
	if len(p) <= rem {
		w.written += len(p)
		return len(p), nil
	}
	w.written += rem
	return rem, w.err
}

func TestCrunDirectWriteErrorPropagated(t *testing.T) {
	h := newCrunHarness(t, "", "")
	crunScript := `#!/bin/sh
proc=""
while [ $# -gt 0 ]; do
	case "$1" in
		--root|--preserve-fds) shift 2 ;;
		--process) proc="$2"; shift 2 ;;
		exec) shift ;;
		*) shift ;;
	esac
done
mode=$(grep -o '"mode=[^"]*"' "$proc" | head -n1 | tr -d '"' | cut -d= -f2)
case "$mode" in
	epipe)
		head -c 524288 /dev/zero | tr '\0' A
		;;
	ignore-sigpipe)
		trap '' PIPE
		head -c 524288 /dev/zero | tr '\0' A 2>/dev/null || true
		exit 0
		;;
	stderr-fail)
		trap '' PIPE
		head -c 524288 /dev/zero | tr '\0' B >&2 2>/dev/null || true
		exit 0
		;;
	carried-fail)
		printf x >&3
		exec 3>&-
		head -c 16384 /dev/zero | tr '\0' C
		exit 0
		;;
esac
exit 0
`
	podmanScript := `#!/bin/sh
trap '' PIPE
head -c 524288 /dev/zero | tr '\0' P 2>/dev/null || true
exit 0
`
	if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(crunScript), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.binDir, "podman"), []byte(podmanScript), 0o755); err != nil {
		t.Fatal(err)
	}
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-werr1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":77}`, testValidConfigJSON)
	p := NewPodman(&Config{Name: "bear", Class: "primary"})

	t.Run("direct stdout ENOSPC triggers EPIPE and returns error", func(t *testing.T) {
		w := &failAfterWriter{limit: 4096, err: syscall.ENOSPC}
		var errs bytes.Buffer
		_, err := p.Exec(context.Background(), "werr1", ExecSpec{
			Args:   []string{"box-tar", "k1", "/work"},
			Env:    map[string]string{"mode": "epipe"},
			Stdout: w,
			Stderr: &errs,
		})
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("direct epipe: err=%v, want ENOSPC", err)
		}
	})

	t.Run("direct stdout ENOSPC returns error even when child ignores SIGPIPE and exits 0", func(t *testing.T) {
		w := &failAfterWriter{limit: 4096, err: syscall.ENOSPC}
		var errs bytes.Buffer
		_, err := p.Exec(context.Background(), "werr1", ExecSpec{
			Args:   []string{"box-tar", "k2", "/work"},
			Env:    map[string]string{"mode": "ignore-sigpipe"},
			Stdout: w,
			Stderr: &errs,
		})
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("direct ignore-sigpipe: err=%v, want ENOSPC", err)
		}
	})

	t.Run("direct stderr EIO returns error even when child exits 0", func(t *testing.T) {
		var out bytes.Buffer
		w := &failAfterWriter{limit: 64, err: syscall.EIO}
		_, err := p.Exec(context.Background(), "werr1", ExecSpec{
			Args:   []string{"box-tar", "k3", "/work"},
			Env:    map[string]string{"mode": "stderr-fail"},
			Stdout: &out,
			Stderr: w,
		})
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("direct stderr fail: err=%v, want EIO", err)
		}
	})

	t.Run("podman fallback (crun-exec-off) also propagates stdout ENOSPC when child exits 0", func(t *testing.T) {
		if err := os.WriteFile(h.offPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(h.offPath)
		w := &failAfterWriter{limit: 4096, err: syscall.ENOSPC}
		var errs bytes.Buffer
		_, err := p.Exec(context.Background(), "werr1", ExecSpec{
			Args:   []string{"box-tar", "k4", "/work"},
			Stdout: w,
			Stderr: &errs,
		})
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("podman fallback ignore-sigpipe: err=%v, want ENOSPC", err)
		}
	})

	t.Run("carried path ignores stdout write error (frameWriter contract)", func(t *testing.T) {
		w := &failAfterWriter{limit: 64, err: syscall.ENOSPC}
		var errs bytes.Buffer
		var begun atomic.Int32
		code, err := p.Exec(context.Background(), "werr1", ExecSpec{
			Args:   []string{"box-exec", "true"},
			Env:    map[string]string{"mode": "carried-fail"},
			Stdout: w,
			Stderr: &errs,
			Begun:  func() { begun.Add(1) },
		})
		if err != nil || code != 0 || begun.Load() != 1 {
			t.Fatalf("carried write error: code=%d err=%v begun=%d, want 0 / nil / 1", code, err, begun.Load())
		}
	})
}

func TestCrunDrainOneSecondSilenceAndLegacyOffSwitch(t *testing.T) {
	h := newCrunHarness(t, "", "")
	pidFile := filepath.Join(h.dir, "silence.pid")
	t.Cleanup(func() { killPIDFile(t, pidFile) })

	crunScript := `#!/bin/sh
proc=""
while [ $# -gt 0 ]; do
	case "$1" in
		--root|--preserve-fds) shift 2 ;;
		--process) proc="$2"; shift 2 ;;
		exec) shift ;;
		*) shift ;;
	esac
done
mode=$(grep -o '"mode=[^"]*"' "$proc" | head -n1 | tr -d '"' | cut -d= -f2)
printf x >&3
exec 3>&-
case "$mode" in
	proc-subst)
		exec bash -c 'exec > >(sleep 0.5; cat); echo tail'
		;;
	bg-late-500ms)
		(sleep 0.5; echo late) &
		echo hi
		exit 0
		;;
	bg-trickle)
		(sleep 0.4; echo a; sleep 0.4; echo b; sleep 0.4; echo c) &
		echo start
		exit 0
		;;
	bg-after-1s)
		(sleep 1.4; echo after-1s) &
		echo $! >> "` + pidFile + `"
		echo hi
		exit 0
		;;
esac
exit 0
`
	podmanScript := `#!/bin/sh
printf x >&3
exec 3>&-
case "$*" in
	*mode=bg-after-1s*)
		(sleep 1.4; echo after-1s) &
		echo $! >> "` + pidFile + `"
		echo hi
		exit 0
		;;
	*mode=bg-5mib*)
		(sleep 0.05; head -c 5242880 /dev/zero | tr '\0' Z) &
		echo hi
		exit 0
		;;
esac
exit 0
`
	if err := os.WriteFile(filepath.Join(h.binDir, "crun"), []byte(crunScript), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.binDir, "podman"), []byte(podmanScript), 0o755); err != nil {
		t.Fatal(err)
	}
	h.writeContainers(t, "containers.json", `[{"id":"`+testCID1+`","names":["berth-sil1"]}]`)
	h.writeCrunState(t, h.crunRoot1, testCID1, `{"pid":77}`, testValidConfigJSON)
	p := NewPodman(&Config{Name: "bear", Class: "primary"})

	t.Run("process substitution sleep 0.5 keeps tail", func(t *testing.T) {
		var out, errs bytes.Buffer
		code, err := p.Exec(context.Background(), "sil1", ExecSpec{
			Args:   []string{"box-exec", "proc-subst"},
			Env:    map[string]string{"mode": "proc-subst"},
			Stdout: &out,
			Stderr: &errs,
			Begun:  func() {},
		})
		if err != nil || code != 0 {
			t.Fatalf("proc-subst: code=%d err=%v stderr=%q", code, err, errs.String())
		}
		if out.String() != "tail\n" {
			t.Fatalf("proc-subst stdout = %q, want \"tail\\n\"", out.String())
		}
	})

	t.Run("background subshell delayed 0.5s delivers both hi and late", func(t *testing.T) {
		var out, errs bytes.Buffer
		code, err := p.Exec(context.Background(), "sil1", ExecSpec{
			Args:   []string{"box-exec", "bg-late"},
			Env:    map[string]string{"mode": "bg-late-500ms"},
			Stdout: &out,
			Stderr: &errs,
			Begun:  func() {},
		})
		if err != nil || code != 0 {
			t.Fatalf("bg-late: code=%d err=%v stderr=%q", code, err, errs.String())
		}
		if out.String() != "hi\nlate\n" {
			t.Fatalf("bg-late stdout = %q, want \"hi\\nlate\\n\"", out.String())
		}
	})

	t.Run("continuous silence timer resets on new bytes past 1s total", func(t *testing.T) {
		var out, errs bytes.Buffer
		code, err := p.Exec(context.Background(), "sil1", ExecSpec{
			Args:   []string{"box-exec", "bg-trickle"},
			Env:    map[string]string{"mode": "bg-trickle"},
			Stdout: &out,
			Stderr: &errs,
			Begun:  func() {},
		})
		if err != nil || code != 0 {
			t.Fatalf("bg-trickle: code=%d err=%v stderr=%q", code, err, errs.String())
		}
		if out.String() != "start\na\nb\nc\n" {
			t.Fatalf("bg-trickle stdout = %q, want \"start\\na\\nb\\nc\\n\"", out.String())
		}
	})

	t.Run("without crun-exec-off cuts off after 1s silence", func(t *testing.T) {
		var out, errs bytes.Buffer
		start := time.Now()
		code, err := p.Exec(context.Background(), "sil1", ExecSpec{
			Args:   []string{"box-exec", "bg-after-1s"},
			Env:    map[string]string{"mode": "bg-after-1s"},
			Stdout: &out,
			Stderr: &errs,
			Begun:  func() {},
		})
		took := time.Since(start)
		if err != nil || code != 0 {
			t.Fatalf("crun bg-after-1s: code=%d err=%v", code, err)
		}
		if out.String() != "hi\n" {
			t.Fatalf("crun bg-after-1s stdout = %q, want \"hi\\n\" (should stop at 1s silence)", out.String())
		}
		if took < 900*time.Millisecond || took >= 1350*time.Millisecond {
			t.Fatalf("crun bg-after-1s took %s, want ~1s", took)
		}
	})

	t.Run("with crun-exec-off preserves legacy 5s drain without 1s cutoff or 4MiB cap", func(t *testing.T) {
		if err := os.WriteFile(h.offPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(h.offPath)

		// 1. Exec with crun-exec-off does NOT cut off at 1s silence; receives output at 1.4s.
		var out, errs bytes.Buffer
		code, err := p.Exec(context.Background(), "sil1", ExecSpec{
			Args:   []string{"box-exec", "bg-after-1s"},
			Env:    map[string]string{"mode": "bg-after-1s"},
			Stdout: &out,
			Stderr: &errs,
			Begun:  func() {},
		})
		if err != nil || code != 0 {
			t.Fatalf("off bg-after-1s: code=%d err=%v stderr=%q", code, err, errs.String())
		}
		if out.String() != "hi\nafter-1s\n" {
			t.Fatalf("off bg-after-1s stdout = %q, want \"hi\\nafter-1s\\n\"", out.String())
		}

		// 2. Exec with crun-exec-off has NO 4 MiB post-exit cap; 5 MiB background output arrives intact.
		var out5, errs5 bytes.Buffer
		code, err = p.Exec(context.Background(), "sil1", ExecSpec{
			Args:   []string{"box-exec", "bg-5mib"},
			Env:    map[string]string{"mode": "bg-5mib"},
			Stdout: &out5,
			Stderr: &errs5,
			Begun:  func() {},
		})
		if err != nil || code != 0 {
			t.Fatalf("off bg-5mib: code=%d err=%v", code, err)
		}
		const want5MiB = 3 + 5242880 // "hi\n" + 5 MiB
		if out5.Len() != want5MiB {
			t.Fatalf("off bg-5mib len = %d, want %d (must not apply 4 MiB cap)", out5.Len(), want5MiB)
		}

		// 3. Resume with crun-exec-off also preserves legacy 5s drain past 1s silence.
		var rout, rerrs bytes.Buffer
		cmd := execCommandShell(t, `(sleep 1.4; echo after-1s) & echo hi; exit 0`)
		c, err := begin(cmd, ExecSpec{Stdout: &rout, Stderr: &rerrs})
		if err != nil {
			t.Fatal(err)
		}
		resumed := &Child{PID: c.PID, Out: c.Out, Err: c.Err}
		code, err = p.Resume(context.Background(), resumed, ExecSpec{Stdout: &rout, Stderr: &rerrs})
		if err != nil || code != 0 {
			t.Fatalf("off Resume bg-after-1s: code=%d err=%v", code, err)
		}
		if rout.String() != "hi\nafter-1s\n" {
			t.Fatalf("off Resume stdout = %q, want \"hi\\nafter-1s\\n\"", rout.String())
		}
	})
}

type slowWriter struct {
	w          *bytes.Buffer
	firstDelay time.Duration
	delay      time.Duration
	writes     int
}

func (s *slowWriter) Write(p []byte) (int, error) {
	d := s.delay
	if s.writes == 0 && s.firstDelay > 0 {
		d = s.firstDelay
	}
	s.writes++
	time.Sleep(d)
	return s.w.Write(p)
}

func execCommandShell(t *testing.T, script string) *exec.Cmd {
	t.Helper()
	return exec.Command("sh", "-c", script)
}
