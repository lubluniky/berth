package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lubluniky/berth/internal/box"
)

const (
	crunNofileLimit = 65536
	crunCoreLimit   = 1
)

// crunTaskCaps matches the capability whitelist granted by Podman.Create (--cap-drop ALL --cap-add ...).
var crunTaskCaps = []string{
	"CAP_CHOWN",
	"CAP_DAC_OVERRIDE",
	"CAP_FOWNER",
	"CAP_FSETID",
	"CAP_KILL",
	"CAP_SETGID",
	"CAP_SETUID",
	"CAP_NET_BIND_SERVICE",
}

// Package variables overridden in tests.
var (
	crunExecOffPath = StateDir + "/crun-exec-off"
	crunStoreDir    = storeDir
	// Rootful podman 4.9.3 invokes crun without --root and with empty XDG_RUNTIME_DIR,
	// so crun stores container state under /run/crun/<cid>. Keep RunDir/storage/crun-runtime
	// as a secondary candidate in case a custom runtime root is configured.
	crunRoots    = []string{"/run/crun", RunDir + "/storage/crun-runtime"}
	crunBin      = "crun"
	crunLookPath = exec.LookPath
)

type ociConfig struct {
	Process *ociProcess `json:"process"`
	Linux   *ociLinux   `json:"linux"`
}

type ociLinux struct {
	Seccomp json.RawMessage `json:"seccomp"`
}

type ociProcess struct {
	Terminal        bool             `json:"terminal"`
	User            ociUser          `json:"user"`
	Args            []string         `json:"args"`
	Env             []string         `json:"env"`
	Cwd             string           `json:"cwd"`
	Capabilities    *ociCapabilities `json:"capabilities"`
	Rlimits         []ociRlimit      `json:"rlimits"`
	NoNewPrivileges bool             `json:"noNewPrivileges"`
	OOMScoreAdj     *int             `json:"oomScoreAdj,omitempty"`
	ApparmorProfile string           `json:"apparmorProfile,omitempty"`
	SelinuxLabel    string           `json:"selinuxLabel,omitempty"`
}

type ociUser struct {
	UID uint32 `json:"uid"`
	GID uint32 `json:"gid"`
}

type ociCapabilities struct {
	Bounding    []string `json:"bounding"`
	Effective   []string `json:"effective"`
	Inheritable []string `json:"inheritable"`
	Permitted   []string `json:"permitted"`
	Ambient     []string `json:"ambient"`
}

type ociRlimit struct {
	Type string `json:"type"`
	Hard uint64 `json:"hard"`
	Soft uint64 `json:"soft"`
}

// crunDisabled reports whether direct crun exec must fall back to podman exec.
func crunDisabled(cfg *Config) bool {
	if cfg == nil || cfg.Class != "primary" {
		return true
	}
	_, err := os.Lstat(crunExecOffPath)
	return err == nil
}

func isContainerID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// containerIDsOf returns all 64-hex container IDs matching name in podman's container store.
func containerIDsOf(store, name string) []string {
	var ids []string
	for _, f := range []string{"containers.json", "volatile-containers.json"} {
		b, err := os.ReadFile(filepath.Join(store, "overlay-containers", f))
		if err != nil || len(b) == 0 {
			continue
		}
		var all []struct {
			ID    string   `json:"id"`
			Names []string `json:"names"`
		}
		if err := json.Unmarshal(b, &all); err != nil {
			continue
		}
		for _, c := range all {
			if isContainerID(c.ID) && slices.Contains(c.Names, name) && !slices.Contains(ids, c.ID) {
				ids = append(ids, c.ID)
			}
		}
	}
	return ids
}

func hasSeccomp(raw json.RawMessage) bool {
	var sc struct {
		DefaultAction string            `json:"defaultAction"`
		Syscalls      []json.RawMessage `json:"syscalls"`
	}
	return json.Unmarshal(raw, &sc) == nil && sc.DefaultAction == "SCMP_ACT_ERRNO" && len(sc.Syscalls) > 0
}

// locateCrunContainer resolves the podman container name to an active crun state directory
// containing both status and a valid OCI config.json with seccomp enabled.
func locateCrunContainer(store string, roots []string, name string) (root, cid string, cfg *ociConfig, ok bool) {
	for _, id := range containerIDsOf(store, name) {
		for _, r := range roots {
			dir := filepath.Join(r, id)
			fi, err := os.Stat(filepath.Join(dir, "status"))
			if err != nil || fi.IsDir() || fi.Size() == 0 {
				continue
			}
			b, err := os.ReadFile(filepath.Join(dir, "config.json"))
			if err != nil {
				continue
			}
			var c ociConfig
			if err := json.Unmarshal(b, &c); err != nil || c.Process == nil || c.Linux == nil || !hasSeccomp(c.Linux.Seccomp) {
				continue
			}
			return r, id, &c, true
		}
	}
	return "", "", nil, false
}

// mergeEnv overlays over on top of base ("KEY=VALUE" entries), removing duplicate keys.
func mergeEnv(base []string, over map[string]string) []string {
	m := make(map[string]string, len(base)+len(over))
	for _, kv := range base {
		if k, v, ok := strings.Cut(kv, "="); ok && k != "" {
			m[k] = v
		}
	}
	for k, v := range over {
		m[k] = v
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+m[k])
	}
	return out
}

// buildCrunRlimits carries rlimits from the container's OCI config.json (such as RLIMIT_NPROC)
// while always enforcing RLIMIT_NOFILE and RLIMIT_CORE.
func buildCrunRlimits(base []ociRlimit) []ociRlimit {
	out := make([]ociRlimit, 0, len(base)+2)
	haveNofile, haveCore := false, false
	for _, r := range base {
		switch r.Type {
		case "RLIMIT_NOFILE":
			if !haveNofile {
				out = append(out, ociRlimit{Type: "RLIMIT_NOFILE", Hard: crunNofileLimit, Soft: crunNofileLimit})
				haveNofile = true
			}
		case "RLIMIT_CORE":
			if !haveCore {
				out = append(out, ociRlimit{Type: "RLIMIT_CORE", Hard: crunCoreLimit, Soft: crunCoreLimit})
				haveCore = true
			}
		default:
			out = append(out, r)
		}
	}
	if !haveNofile {
		out = append(out, ociRlimit{Type: "RLIMIT_NOFILE", Hard: crunNofileLimit, Soft: crunNofileLimit})
	}
	if !haveCore {
		out = append(out, ociRlimit{Type: "RLIMIT_CORE", Hard: crunCoreLimit, Soft: crunCoreLimit})
	}
	return out
}

// buildCrunProcess constructs the OCI process spec passed to `crun exec --process`.
// NoNewPrivileges stays false here for the same reason Podman.Create omits it: Ubuntu 24.04
// AppArmor transition fails if no_new_privs is set before exec; box-exec sets PR_SET_NO_NEW_PRIVS
// immediately after the AppArmor transition and before exec'ing the user's shell.
func buildCrunProcess(id string, e ExecSpec, base *ociProcess) *ociProcess {
	uid, gid := uint32(box.UID), uint32(box.UID)
	home := box.Home
	if e.Root {
		uid, gid, home = 0, 0, "/root"
	}
	wd := "/"
	if len(e.Args) > 0 && e.Args[0] == "box-exec" {
		wd = filepath.Join(box.Work, e.Cwd)
	}
	over := map[string]string{"HOME": home}
	if len(e.Args) > 0 && e.Args[0] == "box-exec" {
		for k, v := range cacheEnv {
			over[k] = v
		}
		over["CI"], over["BERTH"] = "true", id
	}
	for k, v := range e.Env {
		over[k] = v
	}
	var baseEnv []string
	var baseRlimits []ociRlimit
	var apparmor, selinux string
	if base != nil {
		baseEnv = base.Env
		baseRlimits = base.Rlimits
		apparmor = base.ApparmorProfile
		selinux = base.SelinuxLabel
	}
	caps := &ociCapabilities{
		Bounding:    slices.Clone(crunTaskCaps),
		Effective:   []string{},
		Inheritable: []string{},
		Permitted:   []string{},
		Ambient:     []string{},
	}
	if e.Root {
		caps.Effective = slices.Clone(crunTaskCaps)
		caps.Permitted = slices.Clone(crunTaskCaps)
	}
	oom := taskOOMScore
	args := make([]string, 0, 1+len(e.Args))
	args = append(args, helper)
	args = append(args, e.Args...)
	return &ociProcess{
		Terminal:        false,
		User:            ociUser{UID: uid, GID: gid},
		Args:            args,
		Env:             mergeEnv(baseEnv, over),
		Cwd:             wd,
		Capabilities:    caps,
		Rlimits:         buildCrunRlimits(baseRlimits),
		NoNewPrivileges: false,
		OOMScoreAdj:     &oom,
		ApparmorProfile: apparmor,
		SelinuxLabel:    selinux,
	}
}

func crunCmd(ctx context.Context, crunPath, root, cid, procPath string, preserveFDs int) *exec.Cmd {
	args := []string{"-n", strconv.Itoa(taskOOMScore), "--", crunPath, "--root", root, "exec"}
	if preserveFDs > 0 {
		args = append(args, "--preserve-fds", strconv.Itoa(preserveFDs))
	}
	args = append(args, "--process", procPath, cid)
	cmd := exec.CommandContext(ctx, "choom", args...)
	cmd.Env = podmanEnv()
	cmd.Dir = podmanDir
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

// closedPipe returns the read end of an anonymous pipe whose write end is already closed.
// Passing it as cmd.Stdin gives an immediate EOF without letting os/exec open the host's
// /dev/null (which crun's maybe_chown_std_streams could fchown to the container's UID).
func closedPipe() (*os.File, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	if err := errors.Join(r.Chmod(0o444), w.Close()); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

// isHostDevNull reports whether v is an *os.File pointing to the host's /dev/null.
func isHostDevNull(v any) bool {
	f, ok := v.(*os.File)
	if !ok || f == nil {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	dn, err := os.Stat(os.DevNull)
	if err != nil {
		return false
	}
	return os.SameFile(fi, dn)
}

// execCrun runs e directly via crun exec without going through podman or conmon.
// Before starting crun, it returns ok=false whenever direct execution is disabled or the
// container state cannot be verified, so Podman.Exec falls back to podman exec. Once crun
// is started, podman is not retried so commands never run twice.
func (p *Podman) execCrun(ctx context.Context, id string, e ExecSpec) (int, error, bool) {
	if len(e.Args) == 0 || crunDisabled(p.Cfg) {
		return 0, nil, false
	}
	crunPath, err := crunLookPath(crunBin)
	if err != nil {
		return 0, nil, false
	}
	root, cid, cfg, ok := locateCrunContainer(crunStoreDir, crunRoots, ctrPrefix+id)
	if !ok {
		return 0, nil, false
	}
	procJSON, err := json.Marshal(buildCrunProcess(id, e, cfg.Process))
	if err != nil {
		return 0, nil, false
	}
	procFile, err := memFile(procJSON)
	if err != nil {
		return 0, nil, false
	}
	if e.Begun != nil {
		said, says, err := os.Pipe()
		if err != nil {
			procFile.Close()
			return -1, err, true
		}
		cmd := crunCmd(context.Background(), crunPath, root, cid, "/proc/self/fd/4", 1)
		code, err := p.execCrunCarried(ctx, cmd, e, said, says, procFile)
		return code, err, true
	}
	cmd := crunCmd(ctx, crunPath, root, cid, "/proc/self/fd/3", 0)
	code, err := p.execCrunDirect(ctx, cmd, e, procFile)
	return code, err, true
}

// execCrunDirect runs a non-carried helper via crun exec, giving it anonymous pipes for
// stdio (never host /dev/null) with 0777 permissions on stdout/stderr and fast drain on exit.
func (p *Podman) execCrunDirect(ctx context.Context, cmd *exec.Cmd, e ExecSpec, procFile *os.File) (int, error) {
	var nullIn *os.File
	if e.Stdin == nil || isHostDevNull(e.Stdin) {
		var err error
		nullIn, err = closedPipe()
		if err != nil {
			_ = procFile.Close()
			return -1, err
		}
		cmd.Stdin = nullIn
	} else {
		cmd.Stdin = e.Stdin
	}
	closeInputs := func() {
		_ = procFile.Close()
		if nullIn != nil {
			_ = nullIn.Close()
		}
	}
	out, outw, err := os.Pipe()
	if err != nil {
		closeInputs()
		return -1, err
	}
	errs, errw, err := os.Pipe()
	if err != nil {
		closeInputs()
		return -1, errors.Join(err, out.Close(), outw.Close())
	}
	if err := errors.Join(outw.Chmod(0o777), errw.Chmod(0o777)); err != nil {
		closeInputs()
		return -1, errors.Join(err, out.Close(), outw.Close(), errs.Close(), errw.Close())
	}
	cmd.ExtraFiles = []*os.File{procFile}
	cmd.Stdout, cmd.Stderr = outw, errw
	err = cmd.Start()
	_, _ = outw.Close(), errw.Close()
	closeInputs()
	outDst, errDst := e.Stdout, e.Stderr
	if outDst == nil {
		outDst = io.Discard
	}
	if errDst == nil {
		errDst = io.Discard
	}
	c := &Child{Out: out, Err: errs, to: [2]io.Writer{outDst, errDst}}
	if err != nil {
		c.close()
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		return 0, err
	}
	var writeMu sync.Mutex
	var writeErr error
	recordWriteErr := func(we error) {
		writeMu.Lock()
		if writeErr == nil {
			writeErr = we
		}
		writeMu.Unlock()
	}
	for i, f := range []*os.File{c.Out, c.Err} {
		_ = f.SetReadDeadline(time.Time{})
		c.copying.Go(func() {
			b := make([]byte, 64<<10)
			for {
				n, rerr := f.Read(b)
				if n > 0 {
					total := c.copied.Add(int64(n))
					nw, werr := c.to[i].Write(b[:n])
					if werr == nil && nw != n {
						werr = io.ErrShortWrite
					}
					if werr != nil {
						recordWriteErr(werr)
						// Close our read end right away so the writer inside the container
						// (e.g. box-tar) receives EPIPE and stops instead of blocking.
						_ = f.Close()
						return
					}
					if capAt := c.capAt.Load(); capAt > 0 && total >= capAt {
						at := time.Now()
						_, _ = c.Out.SetReadDeadline(at), c.Err.SetReadDeadline(at)
						return
					}
				}
				if rerr != nil {
					return
				}
			}
		})
	}
	err = cmd.Wait()
	c.drain(ctx, ctx.Err() != nil)
	c.close()
	writeMu.Lock()
	werr := writeErr
	writeMu.Unlock()
	var x *exec.ExitError
	if errors.As(err, &x) && x.ExitCode() >= 0 {
		return x.ExitCode(), werr // preserve write error even if child got 141 or ignored SIGPIPE
	}
	if err != nil && ctx.Err() != nil {
		return -1, ctx.Err()
	}
	if x != nil {
		if werr != nil {
			return -1, werr
		}
		return -1, fmt.Errorf("crun exec: %v", x)
	}
	if errors.Is(err, exec.ErrWaitDelay) {
		return cmd.ProcessState.ExitCode(), werr // a left-over child held the pipe
	}
	if err != nil {
		return 0, err
	}
	return 0, werr
}

// execCrunCarried mirrors execCarried for direct crun exec. ExtraFiles places says at fd 3
// (passed to box-exec via --preserve-fds 1) and procFile at fd 4 (read by crun before entering
// the container and closed before execv). Stdin uses a closed anonymous pipe instead of /dev/null.
func (p *Podman) execCrunCarried(ctx context.Context, cmd *exec.Cmd, e ExecSpec, said, says, procFile *os.File) (int, error) {
	defer said.Close()
	if ctx.Err() != nil {
		says.Close()
		procFile.Close()
		return -1, ctx.Err()
	}
	nullIn, err := closedPipe()
	if err != nil {
		says.Close()
		procFile.Close()
		return -1, err
	}
	cmd.Stdin = nullIn
	cmd.ExtraFiles = []*os.File{says, procFile}
	if e.Stdout == nil {
		e.Stdout = io.Discard
	}
	if e.Stderr == nil {
		e.Stderr = io.Discard
	}
	c, err := begin(cmd, e)
	nullIn.Close()
	says.Close()
	procFile.Close()
	if err != nil {
		return 0, err
	}
	c.follow()
	if e.Child != nil {
		e.Child(c)
	}
	var begun atomic.Bool
	heard := make(chan struct{})
	go func() {
		defer close(heard)
		if n, _ := said.Read(make([]byte, 1)); n == 1 {
			begun.Store(true)
			e.Begun()
		}
	}()
	end := e.Ended
	e.Ended = func() {
		_ = said.SetReadDeadline(time.Now().Add(time.Second)) // whoever else has it does not count
		<-heard
		if end != nil {
			end()
		}
	}
	code, err := c.wait(ctx, e, true)
	if err == nil && code != 0 && code < 125 && !begun.Load() {
		// crun itself failed before box-exec signaled Begun; report 125 so the agent
		// treats it as a runtime failure rather than a normal command exit code.
		return 125, nil
	}
	return code, err
}
