package agent

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/box"
)

// Podman runs tasks. It has its own storage, run directory, networks and config, so a
// podman or docker that already lives on the server never sees berth's containers.
type Podman struct {
	cgroups sync.Map // id -> cgroup of its container, for Guard, which waits for no lock
	seats   sync.Map // id -> *seat, for boxes whose cores come and go
	Cfg     *Config

	// podman picks the disk quota id by looking at existing layers, so two creations at
	// once would share one quota.
	createMu    sync.Mutex
	pulling     chan struct{} // held during a pull
	mu          sync.Mutex
	info        map[string]ctrInfo
	cacheUse    map[string]string // box -> name of the cache it has mounted, see retireLocked
	imageUse    map[string]string // box -> image
	imageAt     map[string]time.Time
	imgKnown    map[string]bool // images known to exist in podman's local store
	imgGen      uint64          // bumped on every cache invalidation
	imgMutating int             // active pull/trim/rollback image mutations
	imgDone     chan struct{}   // closed when imgMutating returns to 0
	steps       *gate           // of the agent, nil without one
}

var cacheGuardOff = StateDir + "/cache-guard-off"
var cacheRoot = PoolDir + "/cache" // tests put it elsewhere

type ctrInfo struct {
	cgroup, upper string
	memFiles      string // where its files are, when that is in memory
	cache         string // the shared package cache, if it has one
}

const (
	filesDir     = StateDir + "/files"
	helper       = boxHelper
	cacheProjID  = 1 << 24
	boxInodes    = 3_000_000
	cacheInodes  = 3_000_000
	memInodes    = 120_000 // per GB of files in memory
	jobsCgroup   = "/sys/fs/cgroup/berth.slice/" + JobsSlice
	ctrPrefix    = "berth-"
	cleanTimeout = 90 * time.Second
)

// fastPodmanOffPath disables the fast Create/Destroy paths without a restart.
var (
	fastPodmanOffPath  = StateDir + "/fast-podman-off"
	memFilesRoot       = RunDir + "/files"
	poolFiles          = PoolDir + "/files"
	podmanCgroupRoot   = cgroupRoot
	podmanStoreDir     = storeDir
	mountInfoPath      = "/proc/self/mountinfo"
	unmountFn          = func(target string, flags int) error { return syscall.Unmount(target, flags) }
	shutDoorsFn        = shutDoors
	readCgroupEventsFn = os.ReadFile
	poolUsageFn        = func() (int, int) { return usageOf(PoolDir) }
	makeFilesFn        = makeFiles
	boxProjIDFn        = projectID
	boxQuotaFn         = quota
	depopulateTimeout  = 500 * time.Millisecond
	depopulateStep     = 3 * time.Millisecond
	unmountBusyTimeout = 50 * time.Millisecond
	unmountBusyStep    = 5 * time.Millisecond
)

func fastPodman() bool {
	_, err := os.Lstat(fastPodmanOffPath)
	return errors.Is(err, os.ErrNotExist)
}

func NewPodman(cfg *Config) *Podman {
	return &Podman{Cfg: cfg, pulling: make(chan struct{}, 1), info: map[string]ctrInfo{}, cacheUse: map[string]string{},
		imageUse: map[string]string{}, imageAt: map[string]time.Time{}, imgKnown: map[string]bool{}}
}

func podmanEnv() []string {
	return []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "HOME=" + StateDir, "LANG=C.UTF-8",
		"CONTAINERS_CONF=" + filesDir + "/containers.conf", "CONTAINERS_STORAGE_CONF=" + filesDir + "/storage.conf",
		"CONTAINERS_REGISTRIES_CONF=" + filesDir + "/registries.conf", "REGISTRY_AUTH_FILE=" + filesDir + "/no-auth.json", "TMPDIR=" + PoolDir + "/tmp"}
}

// taskOOMScore makes the kernel take tasks before the services of the server, however big
// those are: less than the highest score leaves a big database in front of a small task.
const taskOOMScore = 1000

// behindServices is set on a guest: work for tasks that runs outside their containers then
// gets the same low place, and the same limit for the disk.
var behindServices bool

func aside(cmd *exec.Cmd) *exec.Cmd {
	if behindServices && cmd.Err == nil {
		if path, err := exec.LookPath("systemd-run"); err == nil {
			// A scope: systemd-run becomes the command, so nothing changes for the caller.
			cmd.Args = append([]string{"systemd-run", "--scope", "--quiet", "--collect", "--slice=" + JobsSlice, "--"}, cmd.Args...)
			cmd.Path = path
		} else {
			cmd.Err = err
		}
	}
	return cmd
}

// podmanDir is where podman starts: conmon leaves a file named oom there.
var podmanDir = RunDir

func podmanCmd(ctx context.Context, args ...string) *exec.Cmd {
	base := []string{"--root", PoolDir + "/storage", "--runroot", RunDir + "/storage", "--tmpdir", RunDir + "/libpod",
		"--network-config-dir", StateDir + "/networks", "--storage-driver", "overlay", "--cgroup-manager", "systemd",
		"--runtime", filesDir + "/crun", "--log-level", "error"}
	if len(args) > 0 && (args[0] == "run" || args[0] == "exec") {
		base = append(base, "--conmon", ConmonPath)
	}
	// choom replaces itself with podman. Set here, with root's rights, the value is also the
	// lowest that a task can return to; the agent's own -900 would be otherwise.
	cmd := exec.CommandContext(ctx, "choom", append(append([]string{"-n", strconv.Itoa(taskOOMScore), "--", "podman"}, base...), args...)...)
	cmd.Env = podmanEnv()
	cmd.Dir = podmanDir
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

func run(cmd *exec.Cmd) (string, error) {
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(errb.String())
		if msg == "" {
			msg = err.Error()
		}
		return out.String(), errors.New(cut(msg, 600))
	}
	return strings.TrimSpace(out.String()), nil
}

func (p *Podman) image(name string) string {
	if name == BaseName {
		return p.Cfg.BaseTag
	}
	return name
}

func (p *Podman) markImageKnown(img string) {
	p.mu.Lock()
	if p.imgKnown == nil {
		p.imgKnown = map[string]bool{}
	}
	p.imgKnown[img] = true
	p.mu.Unlock()
}

func (p *Podman) imageCacheEpoch() (uint64, int) {
	p.mu.Lock()
	gen, mut := p.imgGen, p.imgMutating
	p.mu.Unlock()
	return gen, mut
}

// markImageKnownAt records img only if no image mutation was active before or during
// the probe and the cache generation has not changed since before the probe began.
// It reports whether the probe result came from a stable epoch.
func (p *Podman) markImageKnownAt(img string, gen uint64, startMut int) bool {
	p.mu.Lock()
	stable := startMut == 0 && p.imgMutating == 0 && p.imgGen == gen
	if stable {
		if p.imgKnown == nil {
			p.imgKnown = map[string]bool{}
		}
		p.imgKnown[img] = true
	}
	p.mu.Unlock()
	return stable
}

func (p *Podman) markImageKnownAfterPull(img string) {
	p.mu.Lock()
	if p.imgMutating == 1 {
		if p.imgKnown == nil {
			p.imgKnown = map[string]bool{}
		}
		p.imgKnown[img] = true
	}
	p.mu.Unlock()
}

func (p *Podman) forgetImageKnown(img string) {
	p.mu.Lock()
	delete(p.imgKnown, img)
	p.imgGen++
	p.mu.Unlock()
}

func (p *Podman) clearImageKnown() {
	p.mu.Lock()
	clear(p.imgKnown)
	p.imgGen++
	p.mu.Unlock()
}

func (p *Podman) beginImageMutation() {
	p.mu.Lock()
	if p.imgMutating == 0 {
		p.imgDone = make(chan struct{})
	}
	p.imgMutating++
	p.mu.Unlock()
}

func (p *Podman) endImageMutation() {
	p.mu.Lock()
	p.imgMutating--
	if p.imgMutating == 0 && p.imgDone != nil {
		close(p.imgDone)
		p.imgDone = nil
	}
	p.mu.Unlock()
}

func (p *Podman) waitImageMutation(ctx context.Context) error {
	for {
		p.mu.Lock()
		ch := p.imgDone
		p.mu.Unlock()
		if ch == nil {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (p *Podman) isImageKnown(img string) bool {
	p.mu.Lock()
	ok := p.imgKnown[img]
	p.mu.Unlock()
	return ok
}

type imageCheckError struct{ err error }

func (e imageCheckError) Error() string { return e.err.Error() }
func (e imageCheckError) Unwrap() error { return e.err }

type imageState int

const (
	imagePresent imageState = iota
	imageMissing
	imageCheckFailed
)

// probeImageExists distinguishes podman image exists exit codes:
// 0 = present, 1 = absent, anything else (e.g. 125) = storage/access error.
func probeImageExists(ctx context.Context, img string) (imageState, error) {
	if err := ctx.Err(); err != nil {
		return imageCheckFailed, err
	}
	cmd := podmanCmd(ctx, "image", "exists", img)
	var errb bytes.Buffer
	cmd.Stderr = &errb
	err := cmd.Run()
	if err == nil {
		return imagePresent, nil
	}
	if ctx.Err() != nil {
		return imageCheckFailed, ctx.Err()
	}
	var x *exec.ExitError
	if errors.As(err, &x) && x.ExitCode() == 1 {
		return imageMissing, nil
	}
	msg := strings.TrimSpace(errb.String())
	if msg == "" {
		msg = err.Error()
	}
	return imageCheckFailed, errors.New(cut(msg, 600))
}

func (p *Podman) ensureImage(ctx context.Context, name string) (bool, error) {
	return p.ensureImageWith(ctx, name, fastPodman())
}

func (p *Podman) ensureImageWith(ctx context.Context, name string, useCache bool) (bool, error) {
	img := p.image(name)
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if useCache && p.isImageKnown(img) {
			return true, nil
		}
		if name != BaseName {
			if err := p.waitImageMutation(ctx); err != nil {
				return false, err
			}
			if useCache && p.isImageKnown(img) {
				return true, nil
			}
		}
		gen, mut := p.imageCacheEpoch()
		st, err := probeImageExists(ctx, img)
		switch st {
		case imagePresent:
			if p.markImageKnownAt(img, gen, mut) || name == BaseName {
				return false, nil
			}
			// A mutation or generation change overlapped the probe; wait for it to settle and re-check.
			continue
		case imageCheckFailed:
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return false, api.Failf("image", "cannot check %s: %v", img, err)
		}
		err = p.pullMissingImage(ctx, name)
		var ce imageCheckError
		if errors.As(err, &ce) {
			return false, api.Failf("image", "cannot check %s: %v", img, ce.err)
		}
		return false, err
	}
}

func (p *Podman) pullMissingImage(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	img := p.image(name)
	if name == BaseName {
		return api.Failf("image", "the base image is missing on %s: run berth server add again", p.Cfg.Name)
	}
	select {
	case p.pulling <- struct{}{}:
		defer func() { <-p.pulling }()
	case <-ctx.Done():
		return ctx.Err()
	}
	gen, mut := p.imageCacheEpoch()
	st, err := probeImageExists(ctx, img)
	switch st {
	case imagePresent:
		p.markImageKnownAt(img, gen, mut)
		return nil // somebody else pulled it meanwhile
	case imageCheckFailed:
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return imageCheckError{err: err}
	}
	p.beginImageMutation()
	defer p.endImageMutation()
	log.Printf("pulling %s", img)
	if _, err := run(aside(podmanCmd(ctx, "pull", "--quiet", img))); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return api.Failf("image", "cannot pull %s: %v", img, err)
	}
	trimmed := p.trimImages(img)
	if limit, used := poolUsageFn(); used > limit*97/100 {
		p.clearImageKnown()
		_, _ = run(podmanCmd(ctx, "rmi", img)) // by force it would take containers along
		p.clearImageKnown()
		return api.Failf("image", "%s is too big for what is left of the disk space on %s", img, p.Cfg.Name)
	}
	if trimmed {
		st, err := probeImageExists(ctx, img)
		if st == imageCheckFailed {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return imageCheckError{err: err}
		}
		if st != imagePresent {
			return api.Failf("image", "%s was removed before the container could start", img)
		}
	}
	p.markImageKnownAfterPull(img)
	return nil
}

// recoverMissingImage runs after a cached podman run failed. It pulls and returns
// recovered=true ONLY when podman image exists confirms exit 1 (genuinely absent).
// If the image is still present (exit 0) or storage errored (exit 125), it returns
// recovered=false, err=nil so Create returns the original run error without retrying.
// If the first probe saw exit 1 and the second probe under p.pulling hit a storage error,
// both the original run error and the probe failure are preserved.
func (p *Podman) recoverMissingImage(ctx context.Context, name string, runErr error) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if name != BaseName {
		if err := p.waitImageMutation(ctx); err != nil {
			return false, err
		}
	}
	img := p.image(name)
	gen, mut := p.imageCacheEpoch()
	st, _ := probeImageExists(ctx, img)
	switch st {
	case imagePresent:
		p.markImageKnownAt(img, gen, mut)
		return false, nil
	case imageCheckFailed:
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, nil
	case imageMissing:
		if err := p.pullMissingImage(ctx, name); err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			var ce imageCheckError
			if errors.As(err, &ce) {
				return false, fmt.Errorf("%w (image check: %v)", runErr, ce.err)
			}
			return false, err
		}
		return true, nil
	}
	return false, nil
}

type imageSummary struct {
	ID          string   `json:"Id"`
	Names       []string `json:"Names"`
	RepoDigests []string `json:"RepoDigests"`
	Digest      string   `json:"Digest"`
	Size        int64    `json:"Size"`
}

func normalizeImageID(s string) string {
	return strings.TrimPrefix(strings.TrimSpace(s), "sha256:")
}

func resolveImageID(ctx context.Context, ref string) string {
	if ref == "" {
		return ""
	}
	out, err := run(podmanCmd(ctx, "image", "inspect", "--format", "{{.Id}}", ref))
	if err != nil {
		return ""
	}
	return normalizeImageID(out)
}

func imageMatchesRef(im imageSummary, ref string) bool {
	if ref == "" {
		return false
	}
	if id := normalizeImageID(im.ID); id != "" && id == normalizeImageID(ref) {
		return true
	}
	if slices.Contains(im.Names, ref) || slices.Contains(im.RepoDigests, ref) {
		return true
	}
	if _, dig, ok := strings.Cut(ref, "@"); ok {
		if im.Digest != "" && im.Digest == dig {
			return true
		}
		if slices.ContainsFunc(im.RepoDigests, func(rd string) bool { return strings.HasSuffix(rd, "@"+dig) }) {
			return true
		}
		return false
	}
	lastSlash := strings.LastIndexByte(ref, '/')
	if !strings.Contains(ref[lastSlash+1:], ":") {
		latest := ref + ":latest"
		if slices.Contains(im.Names, latest) {
			return true
		}
		if lastSlash < 0 {
			if slices.Contains(im.Names, "localhost/"+latest) || slices.Contains(im.Names, "docker.io/library/"+latest) {
				return true
			}
		}
	}
	return false
}

// trimImages keeps pulled images within a tenth of the pool, dropping those that were
// not used for the longest time. It returns whether any image was removed.
func (p *Podman) trimImages(keep string) bool {
	p.beginImageMutation()
	defer p.endImageMutation()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := run(podmanCmd(ctx, "images", "--format", "json"))
	var all []imageSummary
	if err != nil || json.Unmarshal([]byte(out), &all) != nil {
		return false
	}
	var total int64
	for _, i := range all {
		if len(i.Names) == 0 || imageMatchesRef(i, p.Cfg.BaseTag) {
			continue
		}
		total += i.Size
	}
	budget := int64(p.Cfg.DiskGB) << 30 / 10
	if total <= budget {
		return false
	}

	p.mu.Lock()
	busyRefs := map[string]bool{keep: true, p.Cfg.BaseTag: true}
	for _, i := range p.imageUse {
		busyRefs[i] = true
	}
	imageAt := maps.Clone(p.imageAt)
	p.mu.Unlock()

	busyIDs := map[string]bool{}
	for ref := range busyRefs {
		if id := resolveImageID(ctx, ref); id != "" {
			busyIDs[id] = true
		}
		for _, i := range all {
			if id := normalizeImageID(i.ID); id != "" && imageMatchesRef(i, ref) {
				busyIDs[id] = true
			}
		}
	}

	type im struct {
		name    string
		id      string
		summary imageSummary
		size    int64
		at      time.Time
	}
	var free []im
	for _, i := range all {
		if len(i.Names) == 0 || imageMatchesRef(i, p.Cfg.BaseTag) {
			continue
		}
		id := normalizeImageID(i.ID)
		isBusy := id != "" && busyIDs[id]
		if !isBusy {
			for ref := range busyRefs {
				if imageMatchesRef(i, ref) {
					isBusy = true
					break
				}
			}
		}
		if !isBusy {
			var at time.Time
			for _, n := range i.Names {
				if t := imageAt[n]; t.After(at) {
					at = t
				}
			}
			for _, rd := range i.RepoDigests {
				if t := imageAt[rd]; t.After(at) {
					at = t
				}
			}
			free = append(free, im{i.Names[0], id, i, i.Size, at})
		}
	}
	sort.Slice(free, func(i, j int) bool { return free[i].at.Before(free[j].at) })

	// reserveRemoval re-checks live p.imageUse under p.mu right before rmi, resolves any
	// newly registered refs outside p.mu, and atomically clears imgKnown + bumps imgGen
	// under the same lock once the candidate is confirmed unused.
	reserveRemoval := func(cand im) bool {
		if cand.id != "" && busyIDs[cand.id] {
			return false
		}
		for {
			p.mu.Lock()
			var unchecked []string
			busyNow := false
			for _, ref := range p.imageUse {
				if ref == "" {
					continue
				}
				if imageMatchesRef(cand.summary, ref) {
					busyNow = true
					break
				}
				if !busyRefs[ref] {
					unchecked = append(unchecked, ref)
				}
			}
			if busyNow {
				p.mu.Unlock()
				return false
			}
			if len(unchecked) == 0 {
				clear(p.imgKnown)
				p.imgGen++
				p.mu.Unlock()
				return true
			}
			p.mu.Unlock()

			for _, ref := range unchecked {
				id := resolveImageID(ctx, ref)
				if id == "" || cand.id == "" {
					// Ambiguous: cannot safely prove the newly active ref is a different image.
					return false
				}
				busyIDs[id] = true
				busyRefs[ref] = true
				if id == cand.id {
					return false
				}
			}
		}
	}

	trimmed := false
	for _, i := range free {
		if total <= budget {
			return trimmed
		}
		if !reserveRemoval(i) {
			continue
		}
		log.Printf("dropping the image %s (%d MB)", i.name, i.size>>20)
		if _, err := run(podmanCmd(ctx, "rmi", i.name)); err == nil {
			p.clearImageKnown()
			trimmed = true
			total -= i.size
		}
	}
	return trimmed
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func jobsCgroupPath() string {
	return podmanCgroupRoot + "/berth.slice/" + JobsSlice
}

// verifyNoSymlinkDir walks root/elems... using O_NOFOLLOW|O_DIRECTORY at every component
// so neither root nor any intermediate directory can redirect through a symlink.
func verifyNoSymlinkDir(root string, elems ...string) (string, bool) {
	fi, err := os.Lstat(root)
	if err != nil || !fi.IsDir() {
		return "", false
	}
	fd, err := syscall.Open(root, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return "", false
	}
	cur := root
	for _, elem := range elems {
		next, err := syscall.Openat(fd, elem, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
		_ = syscall.Close(fd)
		if err != nil {
			return "", false
		}
		fd = next
		cur = filepath.Join(cur, elem)
	}
	_ = syscall.Close(fd)
	return cur, true
}

func upperDirFromStore(store, cid, ctrName string) (string, bool) {
	var matchedLayer string
	matches := 0
	for _, f := range []string{"containers.json", "volatile-containers.json"} {
		b, err := os.ReadFile(filepath.Join(store, "overlay-containers", f))
		if errors.Is(err, os.ErrNotExist) || err == nil && len(b) == 0 {
			continue
		} else if err != nil {
			return "", false
		}
		var all []struct {
			ID    string   `json:"id"`
			Names []string `json:"names"`
			Layer string   `json:"layer"`
		}
		if err := json.Unmarshal(b, &all); err != nil {
			return "", false
		}
		for _, c := range all {
			idMatch := c.ID == cid
			nameMatch := slices.Contains(c.Names, ctrName)
			if !idMatch && !nameMatch {
				continue
			}
			if !idMatch || !nameMatch || !isHex64(c.Layer) {
				return "", false
			}
			matches++
			if matches > 1 {
				return "", false
			}
			matchedLayer = c.Layer
		}
	}
	if matches != 1 {
		return "", false
	}
	overlayRoot := filepath.Join(store, "overlay")
	upper, ok := verifyNoSymlinkDir(overlayRoot, matchedLayer, "diff")
	if !ok || !strings.HasPrefix(upper, overlayRoot+"/") {
		return "", false
	}
	return upper, true
}

func fastContainerPaths(cid, ctrName string) (cg, upper string, ok bool) {
	if !isHex64(cid) {
		return "", "", false
	}
	scope := "libpod-" + cid + ".scope"
	cg = "/berth.slice/" + JobsSlice + "/" + scope
	fullCg, ok := verifyNoSymlinkDir(podmanCgroupRoot, "berth.slice", JobsSlice, scope)
	if !ok || filepath.Clean(fullCg) != fullCg || !strings.HasPrefix(fullCg, jobsCgroupPath()+"/") {
		return "", "", false
	}
	upper, ok = upperDirFromStore(podmanStoreDir, cid, ctrName)
	if !ok {
		return "", "", false
	}
	return cg, upper, true
}

func (p *Podman) Create(ctx context.Context, s BoxSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	img := p.image(s.Image)
	p.mu.Lock()
	p.imageUse[s.ID], p.imageAt[img] = img, time.Now()
	p.mu.Unlock()
	imgCached, err := p.ensureImage(ctx, s.Image)
	if err != nil {
		return err
	}
	ids := fmt.Sprintf("0:%d:%d", s.UIDBase, uidRange)
	files, err := makeFilesFn(s)
	if err != nil {
		return err
	}
	mem := strconv.Itoa(s.limitMB()) + "m"
	args := []string{"run", "--detach", "--name", ctrPrefix + s.ID, "--hostname", "berth", "--pull", "never",
		"--uidmap", ids, "--gidmap", ids, "--user", "0:0", "--workdir", "/",
		"--cap-drop", "ALL", "--cap-add", "CHOWN,DAC_OVERRIDE,FOWNER,FSETID,KILL,SETGID,SETUID,NET_BIND_SERVICE",
		"--cgroup-parent", JobsSlice, "--cpuset-cpus", joinInts(s.CPUs),
		"--memory", mem, "--memory-swap", mem, "--pids-limit", "8192", "--ulimit", "nofile=65536:65536",
		// One byte is the only value at which the kernel does not start the host's crash
		// handler (apport, systemd-coredump), which would run as root outside every limit.
		// The seccomp profile keeps a task from changing it.
		"--ulimit", "core=1:1",
		"--oom-score-adj", strconv.Itoa(taskOOMScore),
		"--shm-size", strconv.Itoa(max(64, s.MemMB/2)) + "m", "--storage-opt", fmt.Sprintf("size=%dG", s.poolGB()),
		"--network", "berth", "--log-driver", "none", "--no-healthcheck", "--systemd", "false", "--http-proxy=false",
		// Volumes declared by an image would live outside the task's disk limit.
		"--image-volume", "ignore",
		// podman's own copies of these sit on the host's /run and are writable from inside.
		"--volume", filesDir + "/resolv.conf:/etc/resolv.conf:ro", "--volume", filesDir + "/hosts:/etc/hosts:ro",
		"--volume", filesDir + "/hostname:/etc/hostname:ro",
		"--volume", filesDir + "/empty:/run/.containerenv:ro",
		// The whole directory, not the file in it: a mount point cannot be renamed away.
		"--volume", filesDir + "/helper:" + filepath.Dir(helper) + ":ro",
		"--security-opt", "seccomp=" + seccompPath}
	shared := ""
	if s.CacheKey != "" {
		if shared, err = p.cache(s); err != nil {
			return err
		}
	}
	args = append(args, "--volume", cmp.Or(shared, filepath.Join(files, "cache"))+":/cache:rw,nosuid,nodev")
	for _, d := range taskDirs {
		args = append(args, "--volume", filepath.Join(files, d.name)+":"+d.at+":rw,nosuid,nodev")
	}
	args = append(args, "--entrypoint", helper, img, "box-init")
	runContainer := func() (string, error) {
		cmd := podmanCmd(ctx, args...)
		// Podman cut off here can leave a door open, see shutDoors, and SIGTERM ends it just as
		// abruptly. It is done in a moment, so it may finish; WaitDelay ends one that hangs.
		cmd.Cancel = func() error { return nil }
		p.createMu.Lock()
		defer p.createMu.Unlock()
		return run(cmd)
	}
	cid, runErr := runContainer()
	if runErr != nil && imgCached {
		p.forgetImageKnown(img)
		if err := ctx.Err(); err != nil {
			return err
		}
		recovered, err := p.recoverMissingImage(ctx, s.Image, runErr)
		if err != nil {
			return err
		}
		if !recovered {
			return runErr
		}
		cid, runErr = runContainer()
	}
	if runErr != nil {
		return runErr
	}
	var cg, upper string
	fastOK := false
	if fastPodman() {
		cg, upper, fastOK = fastContainerPaths(cid, ctrPrefix+s.ID)
	}
	if !fastOK {
		out, err := run(podmanCmd(ctx, "inspect", "--format", "{{.State.CgroupPath}}|{{.GraphDriver.Data.UpperDir}}", ctrPrefix+s.ID))
		if err != nil {
			return err
		}
		var ok bool
		cg, upper, ok = strings.Cut(out, "|")
		if !ok || cg == "" || upper == "" {
			return fmt.Errorf("podman inspect returned %q", out)
		}
	}
	fullCg := podmanCgroupRoot + cg
	if err := checkLimits(fullCg, s); err != nil {
		return err
	}
	if p.Cfg.Class == "guest" {
		if err := checkShare(); err != nil {
			return fmt.Errorf("the services of the server are not protected: %w", err)
		}
	}
	// Known to Guard before anything of the task runs.
	if !strings.HasPrefix(fullCg, jobsCgroupPath()+"/") {
		return fmt.Errorf("the container runs in %s, outside the limits of all tasks", cg)
	}
	p.cgroups.Store(s.ID, fullCg)
	if s.Late {
		p.seats.Store(s.ID, newSeat(fullCg, s.CPUs))
		if err := p.SetCores(s.ID, nil); err != nil {
			return fmt.Errorf("the container cannot be set aside: %w", err)
		}
	}
	proj, err := boxProjIDFn(upper)
	if err != nil || proj == 0 {
		return fmt.Errorf("the container has no disk quota (%d, %v)", proj, err)
	}
	rules := []string{fmt.Sprintf("limit -p ihard=%d %d", boxInodes, proj)}
	in := ctrInfo{cgroup: fullCg, upper: upper, cache: shared}
	if s.InMemory {
		in.memFiles = files
	} else {
		// One quota for the container's own layer and its files.
		rules = append(rules, fmt.Sprintf("project -s -p %s %d", files, proj))
	}
	if err := boxQuotaFn(rules...); err != nil {
		return err
	}
	if !s.InMemory {
		for _, d := range taskDirs {
			if got, err := boxProjIDFn(filepath.Join(files, d.name)); err != nil || got != proj {
				return fmt.Errorf("the files have no disk quota (%d, %v)", got, err)
			}
		}
	}
	p.mu.Lock()
	p.info[s.ID] = in
	p.mu.Unlock()
	code, err := p.Exec(ctx, s.ID, ExecSpec{Args: []string{"box-setup"}, Root: true, Stderr: os.Stderr})
	if err != nil || code != 0 {
		return fmt.Errorf("the container did not start (%d, %v)", code, err)
	}
	return nil
}

// taskDirs are the places a task writes to all the time. Everything else in the container
// is the layer podman makes on the disk.
var taskDirs = []struct {
	name, at string
	uid      int
	mode     os.FileMode
}{
	{"work", box.Work, box.UID, 0o755},
	{"home", box.Home, box.UID, 0o755},
	{"tmp", "/tmp", 0, 0o777 | os.ModeSticky},
	{"vartmp", "/var/tmp", 0, 0o777 | os.ModeSticky},
}

// makeFiles prepares the directory for the files of a task: a tmpfs of a fixed size, or a
// directory in the pool. What a task writes to the tmpfs counts against its own memory
// limit, which has that much room on top.
func makeFiles(s BoxSpec) (string, error) {
	dir := filepath.Join(poolFiles, s.ID)
	if s.InMemory {
		dir = filepath.Join(memFilesRoot, s.ID)
	}
	if err := os.MkdirAll(dir, 0o711); err != nil {
		return "", err
	}
	if s.InMemory {
		// Not named "berth": the helper refuses to start over a writable mount of that name.
		opts := fmt.Sprintf("size=%dm,nr_inodes=%d,nosuid,nodev,noatime", s.DiskGB<<10, s.DiskGB*memInodes)
		if _, err := sh("mount", "-t", "tmpfs", "-o", opts, "berth-files", dir); err != nil {
			return "", err
		}
	}
	// Only root and the task itself get in: the server may have other users.
	if err := errors.Join(os.Chown(dir, 0, s.UIDBase), os.Chmod(dir, 0o710)); err != nil {
		return "", err
	}
	own := func(name string, uid int, mode os.FileMode) error {
		d := filepath.Join(dir, name)
		return errors.Join(os.Mkdir(d, 0o700), os.Chown(d, s.UIDBase+uid, s.UIDBase+uid), os.Chmod(d, mode))
	}
	for _, d := range taskDirs {
		if err := own(d.name, d.uid, d.mode); err != nil {
			return "", err
		}
	}
	return dir, own("cache", box.UID, 0o755)
}

func unescapeMountPath(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func mountInfoHas(mountinfo, dir string) bool {
	dir = filepath.Clean(dir)
	for l := range strings.Lines(mountinfo) {
		if f := strings.Fields(l); len(f) > 4 && unescapeMountPath(f[4]) == dir {
			return true
		}
	}
	return false
}

func isMounted(dir string) (bool, error) {
	b, err := os.ReadFile(mountInfoPath)
	if err != nil {
		return false, err
	}
	return mountInfoHas(string(b), dir), nil
}

// dropFiles frees the memory or the disk that the files of a task take.
func dropFiles(id string) error {
	dir := filepath.Join(memFilesRoot, id)
	if _, err := os.Lstat(dir); err == nil {
		if fastPodman() {
			isMnt, err := isMounted(dir)
			if err != nil {
				return err
			}
			if isMnt {
				if err := unmountFn(dir, 0); err != nil {
					return err
				}
			}
		} else if mounted(dir) {
			if _, err := sh("umount", dir); err != nil {
				return err
			}
		}
		// An unmount in the middle of makeFiles leaves its empty directories here.
		for _, d := range taskDirs {
			os.Remove(filepath.Join(dir, d.name))
		}
		os.Remove(filepath.Join(dir, "cache"))
		if err := os.Remove(dir); err != nil {
			return err
		}
	}
	return removeTree(filepath.Join(poolFiles, id))
}

// removeTree deletes what a task has made. os.RemoveAll holds a descriptor for every
// level, and a task can nest a million directories: that would take all descriptors of the
// agent and delete nothing. rm needs a few, and is a process of its own.
func removeTree(dir string) error {
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	// --one-file-system does not stop at a second mount of the same one.
	if in, err := mountsBelow(dir); err != nil || len(in) > 0 {
		return fmt.Errorf("%s stays: mounted in it is %v (%v)", dir, in, err)
	}
	cmd := exec.Command("rm", "-rf", "--one-file-system", "--", dir)
	cmd.Env = podmanEnv()
	_, err := run(aside(cmd))
	return err
}

// Sweep drops files whose container is gone: the agent was killed in the middle.
func (p *Podman) Sweep() error {
	for _, root := range []string{memFilesRoot, poolFiles} {
		ents, err := os.ReadDir(root)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		for _, e := range ents {
			p.mu.Lock()
			_, lives := p.info[e.Name()]
			p.mu.Unlock()
			if lives {
				continue
			}
			log.Printf("removing the files of %s, left by the previous run", e.Name())
			if err := dropFiles(e.Name()); err != nil {
				log.Printf("%s: %v", e.Name(), err) // no reason to keep the server out of work
			}
		}
	}
	ents, _ := os.ReadDir(cacheRoot)
	p.mu.Lock()
	used := maps.Clone(p.cacheUse)
	p.mu.Unlock()
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".old") && !slices.Contains(slices.Collect(maps.Values(used)), e.Name()) {
			go removeTree(filepath.Join(cacheRoot, e.Name()))
		}
	}
	return nil
}

// checkLimits reads the limits back from the kernel: a task never starts without them.
func checkLimits(cg string, s BoxSpec) error {
	cg = leafOf(cg)
	want := map[string]string{"memory.max": strconv.Itoa(s.limitMB() << 20), "memory.swap.max": "0", "pids.max": "8192"}
	for f, v := range want {
		b, err := os.ReadFile(filepath.Join(cg, f))
		if err != nil {
			return err
		}
		if got := strings.TrimSpace(string(b)); got != v {
			return fmt.Errorf("%s is %s instead of %s", f, got, v)
		}
	}
	b, err := os.ReadFile(filepath.Join(cg, "cpuset.cpus"))
	if err != nil {
		return err
	}
	if n := countCPUs(strings.TrimSpace(string(b))); n != len(s.CPUs) {
		return fmt.Errorf("cpuset is %q instead of %v", strings.TrimSpace(string(b)), s.CPUs)
	}
	return nil
}

// checkShare reads back what keeps all tasks together behind the services: systemd leaves
// out, without an error, what a file system or a kernel cannot do.
func checkShare() error {
	b, err := os.ReadFile(filepath.Dir(jobsCgroup) + "/cpu.weight")
	if err != nil {
		return err
	}
	if w := strings.TrimSpace(string(b)); w != "1" {
		return fmt.Errorf("cpu.weight is %s instead of 1", w)
	}
	if readInt(jobsCgroup+"/memory.max") <= 0 {
		return errors.New("memory.max is not set")
	}
	b, err = os.ReadFile(jobsCgroup + "/io.max")
	if err != nil {
		return err
	}
	if !ioCapped(string(b)) {
		return fmt.Errorf("io.max is %q", strings.TrimSpace(string(b)))
	}
	return nil
}

// ioCapped looks for a disk with a limit in both directions.
func ioCapped(s string) bool {
	for l := range strings.Lines(s) {
		if strings.Contains(l, " rbps=") && strings.Contains(l, " wbps=") && !strings.Contains(l, "bps=max") {
			return true
		}
	}
	return false
}

func countCPUs(s string) int {
	n := 0
	for part := range strings.SplitSeq(s, ",") {
		lo, hi, ok := strings.Cut(part, "-")
		a, err := strconv.Atoi(lo)
		if err != nil {
			continue
		}
		b := a
		if ok {
			b, _ = strconv.Atoi(hi)
		}
		n += b - a + 1
	}
	return n
}

// CacheDir is where the cache of a project lies, whether or not there is one.
func (p *Podman) CacheDir(key string) string { return filepath.Join(cacheRoot, key) }

// cache chooses the mount before the box starts. An empty path uses the
// box's own cache directory, charged to its files like --no-cache.
func (p *Podman) cache(s BoxSpec) (shared string, err error) {
	_, switchErr := os.Lstat(cacheGuardOff)
	guard := os.IsNotExist(switchErr)
	p.trimCaches(s.CacheKey)
	dir := filepath.Join(cacheRoot, s.CacheKey)
	p.mu.Lock()
	defer p.mu.Unlock()
	inUse := map[string]bool{}
	for _, k := range p.cacheUse {
		inUse[k] = true
	}
	taken := len(inUse)
	// One that nobody has still takes its place when trimCaches cannot put it aside, because
	// the one before it is there.
	stuck, _ := filepath.Glob(filepath.Join(cacheRoot, "*.old"))
	for _, d := range stuck {
		d = strings.TrimSuffix(d, ".old")
		if _, err := os.Lstat(d); err == nil && d != dir && !inUse[filepath.Base(d)] {
			taken++
		}
	}
	room := (taken+1)*p.Cfg.ProjectCacheGB() <= p.Cfg.CacheDiskGB()
	if !inUse[s.CacheKey] && !room {
		if guard && s.cacheNote != nil {
			*s.cacheNote = "shared cache space is full; using an empty cache in this box's files"
		}
		return "", nil
	}
	bytes := fmt.Sprintf("bhard=%dg", p.Cfg.ProjectCacheGB())
	old := dir + ".old"
	// Two quota numbers for each project: while the old cache is being deleted, which takes
	// minutes, it must not count against the new one.
	first := uint32(cacheProjID + 2*(s.UIDBase-uidFirst)/uidRange)
	was, readErr := xfs.projectID(dir)
	legacy := readErr == nil && !inUse[s.CacheKey] && was != first && was != first+1
	var full bool
	if readErr == nil {
		var low bool
		full, low = p.cachePressure(dir)
		if guard && low && !full {
			full = s.FreshCache || legacy || takeCacheRefresh(s.CacheKey)
		}
	}
	if full && !s.FreshCache {
		log.Printf("the package cache %s is almost full: starting a new one", s.CacheKey)
	}
	if full && guard && s.cacheNote != nil {
		defer func() {
			if err != nil {
				return
			}
			if shared == "" {
				*s.cacheNote = "project cache is nearly full; using an empty cache in this box's files"
			} else {
				*s.cacheNote = "project cache is nearly full; using a new shared cache"
			}
		}()
	}
	if s.FreshCache || legacy || full {
		// A busy project never lets go of its cache, so this cannot wait until nobody has it.
		ok := room || !inUse[s.CacheKey]
		if ok {
			var err error
			if ok, err = p.retireLocked(s.CacheKey); err != nil {
				return "", err
			}
		}
		// With both generations busy a private directory is fresh too.
		if !ok && s.FreshCache && !(guard && full) {
			return "", api.Failf("busy", "the cache before this one is still in use or being deleted: repeat in a few minutes, or use --no-cache")
		} else if !ok {
			return "", nil // slower without one, but in a full one it would fail
		}
	}
	p.cacheUse[s.ID] = s.CacheKey
	if _, err := os.Lstat(dir); err == nil {
		proj, err := xfs.projectID(dir)
		if err != nil {
			return "", err
		}
		now := time.Now()
		return dir, errors.Join(xfs.quota(fmt.Sprintf("limit -p %s %d", bytes, proj)), os.Chtimes(dir, now, now))
	}
	if err := os.MkdirAll(cacheRoot, 0o711); err != nil {
		return "", err
	}
	tmp := dir + ".new"
	os.RemoveAll(tmp)
	if err := os.Mkdir(tmp, 0o700); err != nil {
		return "", err
	}
	proj := first
	if was, err := xfs.projectID(old); err == nil && was == proj {
		proj++
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		// With the number of the old one, the two would share one limit.
		log.Printf("no package cache for %s: the number of the one before it is unknown: %v", s.ID, err)
		delete(p.cacheUse, s.ID)
		return "", nil
	}
	if err := xfs.quota(fmt.Sprintf("project -s -p %s %d", tmp, proj), fmt.Sprintf("limit -p %s ihard=%d %d", bytes, cacheInodes, proj)); err != nil {
		return "", err
	}
	if got, err := xfs.projectID(tmp); err != nil || got != proj {
		return "", fmt.Errorf("cache quota was not set (%d, %v)", got, err)
	}
	if err := os.Chown(tmp, s.UIDBase+box.UID, s.UIDBase+box.UID); err != nil {
		return "", err
	}
	return dir, os.Rename(tmp, dir)
}

// retireLocked puts the cache of a project aside, so that the next task starts a new one.
// Tasks that have it mounted keep it, and it is deleted with the last of them. It says no
// while the one before is still there, or while a task is about to mount this one by name.
func (p *Podman) retireLocked(key string) (bool, error) {
	dir := filepath.Join(cacheRoot, key)
	old := dir + ".old"
	if _, err := os.Lstat(old); err == nil {
		return false, nil
	}
	var users []string
	for id, k := range p.cacheUse {
		if _, up := p.info[id]; k == key && !up {
			return false, nil
		} else if k == key {
			users = append(users, id)
		}
	}
	if err := os.Rename(dir, old); errors.Is(err, os.ErrNotExist) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	for _, id := range users {
		in := p.info[id]
		in.cache = old
		p.info[id], p.cacheUse[id] = in, key+".old"
	}
	if len(users) == 0 {
		go removeTree(old)
	}
	return true, nil
}

// leaveCacheLocked forgets that the box has a cache, and deletes one put aside after its
// last box.
func (p *Podman) leaveCacheLocked(id string) {
	name := p.cacheUse[id]
	delete(p.cacheUse, id)
	if !strings.HasSuffix(name, ".old") {
		return
	}
	for _, k := range p.cacheUse {
		if k == name {
			return
		}
	}
	go removeTree(filepath.Join(cacheRoot, name))
}

// The 85% limit always applies. Only the extra gigabyte of headroom
// for installs on small caches is subject to the six-hour interval.
func (p *Podman) cachePressure(dir string) (full, low bool) {
	limit, used := xfs.usage(dir)
	var st syscall.Statfs_t
	if limit == 0 || syscall.Statfs(dir, &st) != nil {
		return false, false
	}
	limit = min(limit, p.Cfg.ProjectCacheGB()<<10)
	return used > limit*85/100 || st.Files-st.Ffree > min(st.Files, cacheInodes)*85/100, limit-used < 1024
}

// takeCacheRefresh is called under p.mu. Keep the time outside both
// generations so it survives replacement and agent restarts. A private
// fallback also costs a download. If we cannot record it, keep the cache.
func takeCacheRefresh(key string) bool {
	dir := filepath.Join(cacheRoot, ".headroom")
	stamp := filepath.Join(dir, key)
	fi, err := os.Lstat(stamp)
	if err == nil {
		if time.Since(fi.ModTime()) < 6*time.Hour {
			return false
		}
		now := time.Now()
		return os.Chtimes(stamp, now, now) == nil
	}
	if !os.IsNotExist(err) || os.MkdirAll(dir, 0o700) != nil {
		return false
	}
	return os.WriteFile(stamp, nil, 0o600) == nil
}

// trimCaches drops the least recently used caches when all of them together are close
// to their share of the pool.
func (p *Podman) trimCaches(keep string) {
	ents, err := os.ReadDir(cacheRoot)
	if err != nil {
		return
	}
	type c struct {
		key  string
		used int
		at   time.Time
	}
	var all []c
	total := 0
	for _, e := range ents {
		fi, err := e.Info()
		if err != nil || !api.KeyRe.MatchString(e.Name()) {
			continue // being made or being deleted
		}
		_, used := xfs.usage(filepath.Join(cacheRoot, e.Name()))
		total += used
		all = append(all, c{e.Name(), used, fi.ModTime()})
	}
	retired := map[string]bool{}
	p.mu.Lock()
	for _, k := range p.cacheUse {
		if strings.HasSuffix(k, ".old") && !retired[k] {
			_, used := xfs.usage(filepath.Join(cacheRoot, k))
			retired[k], total = true, total+used
		}
	}
	p.mu.Unlock()
	sort.Slice(all, func(i, j int) bool { return all[i].at.Before(all[j].at) })
	limit := (p.Cfg.CacheDiskGB() - p.Cfg.ProjectCacheGB()) << 10
	for _, e := range all {
		if total <= limit {
			return
		}
		p.mu.Lock()
		busy := e.key == keep
		for _, k := range p.cacheUse {
			busy = busy || k == e.key
		}
		if !busy {
			// Renamed under the lock, so that nobody can start using it half deleted.
			busy = os.Rename(filepath.Join(cacheRoot, e.key), filepath.Join(cacheRoot, e.key+".old")) != nil
		}
		p.mu.Unlock()
		if busy {
			continue
		}
		log.Printf("dropping the package cache %s (%d MB)", e.key, e.used)
		go removeTree(filepath.Join(cacheRoot, e.key+".old")) // takes minutes on a slow disk
		total -= e.used
	}
}

func (p *Podman) Exec(ctx context.Context, id string, e ExecSpec) (int, error) {
	if code, err, ok := p.execCrun(ctx, id, e); ok {
		return code, err
	}
	user := fmt.Sprintf("%d:%d", box.UID, box.UID)
	home := box.Home
	if e.Root {
		user, home = "0:0", "/root"
	}
	wd := "/"
	if e.Args[0] == "box-exec" {
		wd = filepath.Join(box.Work, e.Cwd)
	}
	args := []string{"exec", "--user", user, "--workdir", wd}
	if e.Stdin != nil {
		args = append(args, "--interactive")
	}
	env := map[string]string{"HOME": home}
	if e.Args[0] == "box-exec" {
		for k, v := range cacheEnv {
			env[k] = v
		}
		env["CI"], env["BERTH"] = "true", id // CI: package managers must not ask questions
	}
	for k, v := range e.Env {
		env[k] = v
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		args = append(args, "--env", k+"="+env[k])
	}
	var said, says *os.File
	if e.Begun != nil {
		var err error
		if said, says, err = os.Pipe(); err != nil {
			return -1, err
		}
		args = append(args, "--preserve-fds", "1")
	}
	args = append(args, ctrPrefix+id, helper)
	args = append(args, e.Args...)
	if e.Begun != nil {
		return p.execCarried(ctx, args, e, said, says)
	}
	cmd := podmanCmd(ctx, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = e.Stdin, e.Stdout, e.Stderr
	err := cmd.Run()
	var x *exec.ExitError
	if errors.As(err, &x) && x.ExitCode() >= 0 {
		return x.ExitCode(), nil // whatever ctx says: podman was not cut off
	}
	if err != nil && ctx.Err() != nil {
		return -1, ctx.Err()
	}
	if x != nil {
		return -1, fmt.Errorf("podman exec: %v", x)
	}
	if errors.Is(err, exec.ErrWaitDelay) {
		return cmd.ProcessState.ExitCode(), nil // a left-over child held the pipe
	}
	return 0, err
}

// execCarried runs a command of a task, which goes on when the agent is replaced.
func (p *Podman) execCarried(ctx context.Context, args []string, e ExecSpec, said, says *os.File) (int, error) {
	defer said.Close()
	if ctx.Err() != nil {
		says.Close()
		return -1, ctx.Err()
	}
	cmd := podmanCmd(context.Background(), args...) // Child.wait listens to ctx
	cmd.ExtraFiles = []*os.File{says}
	c, err := begin(cmd, e)
	says.Close()
	if err != nil {
		return 0, err
	}
	c.follow()
	if e.Child != nil {
		e.Child(c)
	}
	heard := make(chan struct{})
	go func() {
		defer close(heard)
		if n, _ := said.Read(make([]byte, 1)); n == 1 {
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
	return c.wait(ctx, e, false)
}

// Resume is the rest of an Exec whose command has begun.
func (p *Podman) Resume(ctx context.Context, c *Child, e ExecSpec) (int, error) {
	c.to = [2]io.Writer{e.Stdout, e.Stderr}
	c.follow()
	if e.Child != nil {
		e.Child(c)
	}
	return c.wait(ctx, e, !crunDisabled(p.Cfg))
}

// cacheEnv points package managers at the project's cache.
var cacheEnv = map[string]string{
	"npm_config_cache": "/cache/npm", "npm_config_store_dir": "/cache/pnpm", "pnpm_config_store_dir": "/cache/pnpm", "YARN_CACHE_FOLDER": "/cache/yarn",
	"BUN_INSTALL_CACHE_DIR": "/cache/bun", "PIP_CACHE_DIR": "/cache/pip", "UV_CACHE_DIR": "/cache/uv", "UV_LINK_MODE": "copy",
	"GOMODCACHE": "/cache/go-mod", "GOCACHE": "/cache/go-build", "CARGO_HOME": "/cache/cargo", "XDG_CACHE_HOME": "/cache/xdg",
	"COREPACK_HOME": "/cache/corepack", "COREPACK_ENABLE_DOWNLOAD_PROMPT": "0",
	"GRADLE_USER_HOME": "/cache/gradle", "DENO_DIR": "/cache/deno", "CCACHE_DIR": "/cache/ccache",
}

func (p *Podman) KillAll(id string) error { return p.kill(id, "box-killall") }

func (p *Podman) KillNow(id string) error {
	cg, ok := p.cgroups.Load(id)
	if !ok {
		return errors.New("no container yet")
	}
	return killCgroup(cg.(string))
}

func (p *Podman) KillEverything() error { return killTasks(jobsCgroup) }

// killTasks spares what cleans up after tasks: conmon tells podman that a container has
// ended, and the scopes of systemd-run delete files. They hold next to no memory.
func killTasks(slice string) error {
	ents, err := os.ReadDir(slice)
	for _, e := range ents {
		n := e.Name()
		if e.IsDir() && !strings.HasPrefix(n, "libpod-conmon-") && !strings.HasPrefix(n, "run-") {
			if e := killCgroup(filepath.Join(slice, n)); !errors.Is(e, os.ErrNotExist) {
				err = errors.Join(err, e)
			}
		}
	}
	return err
}

func killCgroup(cg string) error {
	return os.WriteFile(filepath.Join(cg, "cgroup.kill"), []byte("1"), 0)
}

func (p *Podman) Weigh() map[string]int {
	m := map[string]int{}
	p.cgroups.Range(func(id, cg any) bool {
		st := keyed(filepath.Join(cg.(string), "memory.stat"))
		// Files that are also on the disk count as free already; those in memory do not.
		all := readInt(filepath.Join(cg.(string), "memory.current"))
		m[id.(string)] = int(max(0, all-st["file"]+st["shmem"]) >> 20)
		return true
	})
	return m
}

func (p *Podman) KillPack(id, key string) error { return p.kill(id, "box-killpack", key) }

func (p *Podman) kill(id string, args ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	code, err := p.Exec(ctx, id, ExecSpec{Args: args, Root: true})
	// The helper may be hit by a signal from the very processes it kills.
	if err == nil && code != 0 && code != 137 {
		err = fmt.Errorf("exit code %d", code)
	}
	return err
}

// step runs podman where the caller is no step of the agent.
func (p *Podman) step(cmd *exec.Cmd) (string, error) {
	if p.steps != nil {
		p.steps.join()
		defer p.steps.leave()
	}
	return run(cmd)
}

func cgroupDepopulated(cg string) (bool, error) {
	b, err := readCgroupEventsFn(filepath.Join(cg, "cgroup.events"))
	if err != nil {
		return false, err
	}
	for l := range strings.Lines(string(b)) {
		k, v, ok := strings.Cut(strings.TrimSpace(l), " ")
		if ok && k == "populated" {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return false, err
			}
			return n == 0, nil
		}
	}
	return false, errors.New("cgroup.events has no populated field")
}

// waitDepopulated waits for cgroup.events to report populated 0 after KillNow.
// On systemd hosts, systemd can rmdir the empty libpod-<cid>.scope within a
// millisecond of cgroup.kill (which cgroup_rmdir only allows once zero tasks
// and child cgroups remain), turning ReadFile into ENOENT or ENODEV.
func waitDepopulated(cg string, timeout, step time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		empty, err := cgroupDepopulated(cg)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENODEV) {
				if _, statErr := os.Lstat(cg); errors.Is(statErr, os.ErrNotExist) {
					return nil
				}
				if errors.Is(err, syscall.ENODEV) && !time.Now().After(deadline) {
					time.Sleep(step)
					continue
				}
			}
			return err
		}
		if empty {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("cgroup still populated")
		}
		time.Sleep(step)
	}
}

func unmountAndRemoveMemFiles(dir string) error {
	deadline := time.Now().Add(unmountBusyTimeout)
	for {
		err := unmountFn(dir, 0)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EBUSY) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(unmountBusyStep)
	}
	return os.Remove(dir)
}

func (p *Podman) earlyStopMemFiles(id string, in ctrInfo) error {
	if in.cgroup == "" || in.memFiles == "" {
		return errors.New("missing cgroup or memFiles")
	}
	if err := p.KillNow(id); err != nil {
		return err
	}
	if err := waitDepopulated(in.cgroup, depopulateTimeout, depopulateStep); err != nil {
		return err
	}
	return unmountAndRemoveMemFiles(in.memFiles)
}

func (p *Podman) Destroy(id string, stopped func()) error {
	var stopOnce sync.Once
	notifyStopped := func() {
		if stopped != nil {
			stopOnce.Do(stopped)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), cleanTimeout)
	defer cancel()
	if _, err := os.Lstat(filepath.Join(poolFiles, id)); err == nil {
		// The files go before the container: podman gives its quota to the next one as soon
		// as it is removed. And not by podman itself, which would hold up every other task
		// of the server until the last file is deleted.
		if _, err := p.step(podmanCmd(ctx, "stop", "--ignore", "--time", "0", ctrPrefix+id)); err == nil {
			notifyStopped()
		}
		if err := dropFiles(id); err != nil {
			return err
		}
	} else {
		p.mu.Lock()
		in := p.info[id]
		p.mu.Unlock()
		if in.memFiles != "" && stopped != nil && fastPodman() {
			if err := p.earlyStopMemFiles(id, in); err == nil {
				notifyStopped()
			}
		}
	}
	ctx, cancel2 := context.WithTimeout(context.Background(), cleanTimeout) // the files may have taken long
	defer cancel2()
	if p.steps != nil { // from here on it is podman's work, which must not be cut off
		p.steps.join()
		defer p.steps.leave()
	}
	if err := shutDoorsFn(ctrPrefix + id); err != nil {
		return err // the caller tries again
	}
	if _, err := run(podmanCmd(ctx, "rm", "--force", "--ignore", "--time", "0", "--volumes", ctrPrefix+id)); err != nil {
		// Podman cannot delete a layer nested deeper than its open files limit.
		up, e := run(podmanCmd(ctx, "inspect", "--type", "container", "--format", "{{.GraphDriver.Data.UpperDir}}", ctrPrefix+id))
		if e == nil && filepath.Base(up) == "diff" && strings.HasPrefix(up, PoolDir+"/storage/overlay/") {
			_, _ = run(podmanCmd(ctx, "stop", "--ignore", "--time", "0", ctrPrefix+id))
			_ = removeTree(up)
		}
		return err // the caller tries again
	}
	if !fastPodman() {
		if _, err := run(podmanCmd(ctx, "container", "exists", ctrPrefix+id)); err == nil {
			return errors.New("the container is still there")
		}
	}
	if err := dropFiles(id); err != nil {
		return err
	}
	p.cgroups.Delete(id)
	p.seats.Delete(id)
	p.mu.Lock()
	delete(p.info, id)
	p.leaveCacheLocked(id)
	delete(p.imageUse, id)
	p.mu.Unlock()
	return nil
}

func (p *Podman) HasCache(key string) bool {
	if !api.KeyRe.MatchString(key) {
		return false
	}
	_, err := os.Lstat(filepath.Join(cacheRoot, key))
	return err == nil
}

func (p *Podman) Alive(id string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out, err := run(podmanCmd(ctx, "inspect", "--format", "{{.State.Running}}", ctrPrefix+id))
	return err == nil && out == "true"
}

func (p *Podman) List() ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := run(podmanCmd(ctx, "ps", "--all", "--format", "{{.Names}}"))
	if err != nil {
		return nil, err
	}
	var ids []string
	for n := range strings.FieldsSeq(out) {
		if id, ok := strings.CutPrefix(n, ctrPrefix); ok {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// Cgroup never names anything above a task: other cgroups hold the services of the server.
func (p *Podman) Cgroup(id string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cg := p.info[id].cgroup; strings.HasPrefix(cg, jobsCgroup+"/") {
		return cg
	}
	return ""
}

func (p *Podman) Usage(id string) (u Usage) {
	p.reweigh(id)
	p.mu.Lock()
	in, ok := p.info[id]
	p.mu.Unlock()
	if !ok {
		return
	}
	cpu := keyed(filepath.Join(in.cgroup, "cpu.stat"))
	u.CPUSeconds = float64(cpu["usage_usec"]) / 1e6
	st := keyed(filepath.Join(in.cgroup, "memory.stat"))
	u.MemMB = max(0, int((readInt(filepath.Join(in.cgroup, "memory.current"))-st["inactive_file"])>>20))
	u.PeakMB = int(readInt(filepath.Join(in.cgroup, "memory.peak")) >> 20)
	// The scope includes both the initial systemd limit and the
	// container's adjustable limit. The leaf alone can miss the former.
	events := keyed(filepath.Join(in.cgroup, "memory.events"))
	kills, ok := events["oom_kill"]
	u.OOMKills = int(kills)
	u.OOMs, u.OOMKnown = events["oom"]
	u.OOMKnown = u.OOMKnown && ok
	_, u.LayerMB = usageOf(in.upper)
	u.DiskMB = u.LayerMB
	u.LayerFull, u.CacheFull = full(in.upper), in.cache != "" && full(in.cache)
	if in.memFiles != "" {
		_, files := usageOf(in.memFiles)
		u.MemMB, u.DiskMB, u.Full = max(0, u.MemMB-files), u.DiskMB+files, full(in.memFiles)
	}
	return
}

func readInt(p string) int64 {
	b, _ := os.ReadFile(p)
	n, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return n
}

// readKernel reads a small file of the kernel's. os.ReadFile makes three times as many calls,
// and the agent reads such files all day, next to services of others.
func readKernel(p string) []byte {
	fd, err := syscall.Open(p, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil
	}
	defer syscall.Close(fd)
	var out []byte
	b := make([]byte, 8<<10)
	for {
		n, err := syscall.Read(fd, b)
		if err == syscall.EINTR {
			continue
		}
		if err != nil || n <= 0 {
			return out
		}
		out = append(out, b[:n]...)
	}
}

func keyed(p string) map[string]int64 {
	m := map[string]int64{}
	b := readKernel(p)
	for l := range strings.Lines(string(b)) {
		if k, v, ok := strings.Cut(strings.TrimSpace(l), " "); ok {
			m[strings.TrimSuffix(k, ":")], _ = strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), " kB")), 10, 64)
		}
	}
	return m
}

// usageOf returns the limit and use, in MB, that XFS reports for a quota directory.
func usageOf(dir string) (limit, used int) {
	var st syscall.Statfs_t
	if syscall.Statfs(dir, &st) != nil {
		return
	}
	bs := uint64(st.Bsize)
	return int(st.Blocks * bs >> 20), int((st.Blocks - st.Bfree) * bs >> 20)
}

// full says whether a directory with a limit has no blocks or no inodes left to speak of.
func full(dir string) bool {
	var st syscall.Statfs_t
	return syscall.Statfs(dir, &st) == nil && (st.Bfree < st.Blocks/50 || st.Ffree < st.Files/50)
}

func quota(cmds ...string) error {
	args := []string{"-x"}
	for _, c := range cmds {
		args = append(args, "-c", c)
	}
	cmd := exec.Command("xfs_quota", append(args, PoolDir)...)
	cmd.Env = podmanEnv()
	var errb bytes.Buffer
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil || errb.Len() > 0 {
		return fmt.Errorf("xfs_quota: %v %s", err, strings.TrimSpace(errb.String()))
	}
	return nil
}

// xfs is what the package caches ask of the file system; tests have none with quotas.
var xfs = struct {
	usage     func(dir string) (limit, used int)
	quota     func(cmds ...string) error
	projectID func(dir string) (uint32, error)
}{usageOf, quota, projectID}

func projectID(dir string) (uint32, error) {
	f, err := os.Open(dir)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var x struct {
		flags, extsize, nextents, proj, cow uint32
		_                                   [8]byte
	}
	const fsGetXattr = 0x801c581f // FS_IOC_FSGETXATTR
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), fsGetXattr, uintptr(unsafe.Pointer(&x))); e != 0 {
		return 0, e
	}
	return x.proj, nil
}
