package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// fakePodmanBin puts a fake choom script on PATH that intercepts podman invocations,
// records each podman subcommand line to logPath, and executes caller-supplied shell logic.
type fakePodmanEnv struct {
	dir     string
	binDir  string
	logPath string
	state   string
}

func setupFastPodmanTest(t *testing.T, choomBody string) *fakePodmanEnv {
	t.Helper()
	dir := t.TempDir()
	binDir := filepath.Join(dir, "bin")
	stateDir := filepath.Join(dir, "state")
	memDir := filepath.Join(dir, "memfiles")
	poolDir := filepath.Join(dir, "poolfiles")
	cgDir := filepath.Join(dir, "cgroup")
	store := filepath.Join(dir, "storage")
	logPath := filepath.Join(dir, "podman.log")
	mountInfo := filepath.Join(dir, "mountinfo")

	for _, d := range []string{binDir, stateDir, memDir, poolDir, cgDir, store} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(mountInfo, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	// choom strips "-n <score> -- podman <global flags...>" down to the podman subcommand
	// (image/images/pull/rmi/run/inspect/rm/container/stop/exec) before running choomBody.
	script := fmt.Sprintf(`#!/bin/sh
set -eu
LOG=%q
STATE=%q
# Skip choom args until "podman"
while [ "$#" -gt 0 ] && [ "$1" != "podman" ]; do shift; done
[ "$#" -gt 0 ] && shift # drop "podman"
# Skip global podman flags (all take one arg, e.g. --root X)
while [ "$#" -gt 0 ]; do
	case "$1" in
		--*) shift 2 ;;
		*) break ;;
	esac
done
echo "$*" >> "$LOG"
%s
`, logPath, stateDir, choomBody)
	if err := os.WriteFile(filepath.Join(binDir, "choom"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	oldOff := fastPodmanOffPath
	oldPodmanDir := podmanDir
	oldMemFiles := memFilesRoot
	oldPoolFiles := poolFiles
	oldCgroupRoot := podmanCgroupRoot
	oldStoreDir := podmanStoreDir
	oldMountInfo := mountInfoPath
	oldUnmount := unmountFn
	oldShutDoors := shutDoorsFn
	oldReadCgroupEvents := readCgroupEventsFn
	oldPoolUsage := poolUsageFn
	oldMakeFiles := makeFilesFn
	oldProjID := boxProjIDFn
	oldQuota := boxQuotaFn
	oldDepopTimeout := depopulateTimeout
	oldDepopStep := depopulateStep
	oldUnmountTimeout := unmountBusyTimeout
	oldUnmountStep := unmountBusyStep

	fastPodmanOffPath = filepath.Join(dir, "fast-podman-off")
	podmanDir = dir
	memFilesRoot = memDir
	poolFiles = poolDir
	podmanCgroupRoot = cgDir
	podmanStoreDir = store
	mountInfoPath = mountInfo
	shutDoorsFn = func(names ...string) error { return nil }
	poolUsageFn = func() (int, int) { return 100 << 10, 10 << 10 }
	makeFilesFn = func(s BoxSpec) (string, error) {
		root := poolFiles
		if s.InMemory {
			root = memFilesRoot
		}
		d := filepath.Join(root, s.ID)
		if err := os.MkdirAll(d, 0o755); err != nil {
			return "", err
		}
		for _, td := range taskDirs {
			if err := os.MkdirAll(filepath.Join(d, td.name), 0o755); err != nil {
				return "", err
			}
		}
		return d, os.MkdirAll(filepath.Join(d, "cache"), 0o755)
	}
	boxProjIDFn = func(string) (uint32, error) { return 42, nil }
	boxQuotaFn = func(...string) error { return nil }
	depopulateTimeout = 60 * time.Millisecond
	depopulateStep = 2 * time.Millisecond
	unmountBusyTimeout = 25 * time.Millisecond
	unmountBusyStep = 3 * time.Millisecond

	t.Cleanup(func() {
		fastPodmanOffPath = oldOff
		podmanDir = oldPodmanDir
		memFilesRoot = oldMemFiles
		poolFiles = oldPoolFiles
		podmanCgroupRoot = oldCgroupRoot
		podmanStoreDir = oldStoreDir
		mountInfoPath = oldMountInfo
		unmountFn = oldUnmount
		shutDoorsFn = oldShutDoors
		readCgroupEventsFn = oldReadCgroupEvents
		poolUsageFn = oldPoolUsage
		makeFilesFn = oldMakeFiles
		boxProjIDFn = oldProjID
		boxQuotaFn = oldQuota
		depopulateTimeout = oldDepopTimeout
		depopulateStep = oldDepopStep
		unmountBusyTimeout = oldUnmountTimeout
		unmountBusyStep = oldUnmountStep
	})

	return &fakePodmanEnv{dir: dir, binDir: binDir, logPath: logPath, state: stateDir}
}

func (e *fakePodmanEnv) calls(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile(e.logPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for l := range strings.Lines(strings.TrimSpace(string(b))) {
		if s := strings.TrimSpace(l); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func (e *fakePodmanEnv) countPrefix(t *testing.T, prefix string) int {
	t.Helper()
	n := 0
	for _, c := range e.calls(t) {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

func (e *fakePodmanEnv) clearLog(t *testing.T) {
	t.Helper()
	_ = os.Remove(e.logPath)
}

func writeValidCgroupLimits(t *testing.T, cg string, s BoxSpec) {
	t.Helper()
	if err := os.MkdirAll(cg, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"memory.max":      fmt.Sprintf("%d\n", s.limitMB()<<20),
		"memory.swap.max": "0\n",
		"pids.max":        "8192\n",
		"cpuset.cpus":     joinInts(s.CPUs) + "\n",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(cg, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func writeContainersJSON(t *testing.T, store, filename, content string) {
	t.Helper()
	dir := filepath.Join(store, "overlay-containers")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, filename), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestFastPodmanEnsureImageCacheAndInvalidate(t *testing.T) {
	const baseTag = "localhost/berth-base:abc123"
	const customImg = "ghcr.io/example/app:1"
	const oldImg = "ghcr.io/example/old:1"
	const oldAlias = "ghcr.io/example/old:alias"
	const hugeImg = "ghcr.io/example/huge:1"

	env := setupFastPodmanTest(t, `
case "$1" in
	image)
		case "$2" in
			exists)
				img="$3"
				key=$(printf '%s' "$img" | tr '/:@' '___')
				[ -f "$STATE/img-$key" ] && exit 0
				exit 1
				;;
			inspect)
				# image inspect --format {{.Id}} <img...>
				img="$5"
				key=$(printf '%s' "$img" | tr '/:@' '___')
				if [ -f "$STATE/id-$key" ]; then
					cat "$STATE/id-$key"
					exit 0
				fi
				exit 1
				;;
		esac
		;;
	pull)
		# pull --quiet <img...>
		img="$3"
		key=$(printf '%s' "$img" | tr '/:@' '___')
		: > "$STATE/img-$key"
		exit 0
		;;
	images)
		if [ -f "$STATE/images.json" ]; then
			cat "$STATE/images.json"
		else
			echo '[]'
		fi
		exit 0
		;;
	rmi)
		img="$2"
		key=$(printf '%s' "$img" | tr '/:@' '___')
		rm -f "$STATE/img-$key"
		exit 0
		;;
esac
echo "unexpected podman call: $*" >&2
exit 2
`)

	markPresent := func(img string) {
		key := strings.NewReplacer("/", "_", ":", "_").Replace(img)
		if err := os.WriteFile(filepath.Join(env.state, "img-"+key), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	markPresent(baseTag)
	markPresent(oldImg)

	p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
	ctx := context.Background()

	// 1. First ensureImage checks podman and caches it; second skips podman image exists.
	cached, err := p.ensureImage(ctx, BaseName)
	if err != nil || cached {
		t.Fatalf("first ensureImage: cached=%v err=%v", cached, err)
	}
	if n := env.countPrefix(t, "image exists "+baseTag); n != 1 {
		t.Fatalf("expected 1 image exists, got %d", n)
	}
	cached, err = p.ensureImage(ctx, BaseName)
	if err != nil || !cached {
		t.Fatalf("second ensureImage: cached=%v err=%v", cached, err)
	}
	if n := env.countPrefix(t, "image exists "+baseTag); n != 1 {
		t.Fatalf("cache hit should not call image exists again, got %d", n)
	}

	// 2. Pulled custom image is cached after pull.
	cached, err = p.ensureImage(ctx, customImg)
	if err != nil || cached {
		t.Fatalf("pull ensureImage: cached=%v err=%v", cached, err)
	}
	if env.countPrefix(t, "pull --quiet "+customImg) != 1 {
		t.Fatalf("expected 1 pull, calls=%v", env.calls(t))
	}
	env.clearLog(t)
	cached, err = p.ensureImage(ctx, customImg)
	if err != nil || !cached {
		t.Fatalf("cached custom ensureImage: cached=%v err=%v", cached, err)
	}
	if len(env.calls(t)) != 0 {
		t.Fatalf("expected 0 podman calls on cache hit, got %v", env.calls(t))
	}

	// 3. trimImages drops image and invalidates imgKnown (including all tag aliases).
	p.markImageKnown(oldImg)
	p.markImageKnown(oldAlias)
	imagesJSON, _ := json.Marshal([]map[string]any{
		{"Names": []string{oldImg, oldAlias}, "Size": int64(20) << 30}, // > 10% of 100 GB
	})
	if err := os.WriteFile(filepath.Join(env.state, "images.json"), imagesJSON, 0o644); err != nil {
		t.Fatal(err)
	}
	env.clearLog(t)
	p.trimImages(customImg)
	if env.countPrefix(t, "rmi "+oldImg) != 1 {
		t.Fatalf("expected rmi %s, calls=%v", oldImg, env.calls(t))
	}
	if p.isImageKnown(oldImg) || p.isImageKnown(oldAlias) {
		t.Fatalf("imgKnown must drop removed image and aliases: old=%v alias=%v", p.isImageKnown(oldImg), p.isImageKnown(oldAlias))
	}
	// Reset images.json for subsequent pulls.
	if err := os.WriteFile(filepath.Join(env.state, "images.json"), []byte("[]"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 4. Disk-full rollback in ensureImage runs rmi and does NOT cache the image.
	poolUsageFn = func() (int, int) { return 100, 99 } // > 97%
	env.clearLog(t)
	if _, err := p.ensureImage(ctx, hugeImg); err == nil {
		t.Fatal("expected disk-full error")
	}
	if env.countPrefix(t, "rmi "+hugeImg) != 1 {
		t.Fatalf("expected rmi rollback for %s, calls=%v", hugeImg, env.calls(t))
	}
	if p.isImageKnown(hugeImg) {
		t.Fatal("rolled-back image must not remain in imgKnown")
	}
	poolUsageFn = func() (int, int) { return 100 << 10, 10 << 10 }

	// 5. fast-podman-off forces podman image exists on every call even if cached.
	if err := os.WriteFile(fastPodmanOffPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	env.clearLog(t)
	for i := range 2 {
		cached, err := p.ensureImage(ctx, BaseName)
		if err != nil || cached {
			t.Fatalf("call %d with fast-podman-off: cached=%v err=%v", i, cached, err)
		}
	}
	if n := env.countPrefix(t, "image exists "+baseTag); n != 2 {
		t.Fatalf("with fast-podman-off expected 2 image exists calls, got %d", n)
	}
	// Removing the switch immediately re-enables the cache without restart.
	if err := os.Remove(fastPodmanOffPath); err != nil {
		t.Fatal(err)
	}
	env.clearLog(t)
	if cached, err := p.ensureImage(ctx, BaseName); err != nil || !cached {
		t.Fatalf("after removing fast-podman-off: cached=%v err=%v", cached, err)
	}
	if len(env.calls(t)) != 0 {
		t.Fatalf("expected 0 podman calls after re-enabling fast-podman, got %v", env.calls(t))
	}
}

func TestFastPodmanCreateRetryOnRunMiss(t *testing.T) {
	const customImg = "ghcr.io/example/flaky:1"
	const cid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const layer = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"

	env := setupFastPodmanTest(t, `
case "$1" in
	image)
		[ -f "$STATE/img-present" ] && exit 0
		exit 1
		;;
	pull)
		: > "$STATE/img-present"
		exit 0
		;;
	images)
		echo '[]'
		exit 0
		;;
	run)
		if [ -f "$STATE/always-fail-run" ]; then
			echo "Error: run failed permanently" >&2
			exit 125
		fi
		if [ ! -f "$STATE/img-present" ]; then
			echo "Error: image not known" >&2
			exit 125
		fi
		echo "`+cid+`"
		exit 0
		;;
	exec)
		exit 0
		;;
esac
echo "unexpected podman call: $*" >&2
exit 2
`)

	spec := BoxSpec{ID: "box-retry", CPUs: []int{0, 1}, MemMB: 512, DiskGB: 1, InMemory: true, Image: customImg, UIDBase: 100000}
	cgRel := "/berth.slice/" + JobsSlice + "/libpod-" + cid + ".scope"
	writeValidCgroupLimits(t, podmanCgroupRoot+cgRel, spec)
	upper := filepath.Join(podmanStoreDir, "overlay", layer, "diff")
	if err := os.MkdirAll(upper, 0o755); err != nil {
		t.Fatal(err)
	}
	writeContainersJSON(t, podmanStoreDir, "containers.json",
		fmt.Sprintf(`[{"id":%q,"names":[%q],"layer":%q}]`, cid, ctrPrefix+spec.ID, layer))

	p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: "localhost/berth-base:1"})
	// Stale cache entry: image was externally deleted (img-present does not exist).
	p.markImageKnown(customImg)

	if err := p.Create(context.Background(), spec); err != nil {
		t.Fatalf("Create with stale imgKnown should recover via 1 retry, got: %v", err)
	}
	calls := env.calls(t)
	if env.countPrefix(t, "run ") != 2 {
		t.Fatalf("expected exactly 2 podman run calls (1 fail + 1 retry), calls=%v", calls)
	}
	if env.countPrefix(t, "image exists "+customImg) < 1 {
		t.Fatalf("expected real image exists during retry, calls=%v", calls)
	}
	if env.countPrefix(t, "pull --quiet "+customImg) != 1 {
		t.Fatalf("expected 1 pull during retry, calls=%v", calls)
	}
	// Ensure image exists happened AFTER the first failed run, not before it.
	if !strings.HasPrefix(calls[0], "run ") {
		t.Fatalf("first podman call on cache hit should be run, got %q (all=%v)", calls[0], calls)
	}
	if !p.isImageKnown(customImg) {
		t.Fatal("image should be cached again after successful retry")
	}

	// Unrelated permanent run failure while the image IS present must NOT retry run or pull.
	if err := os.WriteFile(filepath.Join(env.state, "always-fail-run"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	env.clearLog(t)
	spec2 := spec
	spec2.ID = "box-retry-fail"
	err := p.Create(context.Background(), spec2)
	if err == nil || !strings.Contains(err.Error(), "run failed permanently") {
		t.Fatalf("expected original run failure, got: %v", err)
	}
	if n := env.countPrefix(t, "run "); n != 1 {
		t.Fatalf("unrelated run failure with live image must not retry run, got %d (calls=%v)", n, env.calls(t))
	}
	if n := env.countPrefix(t, "pull "); n != 0 {
		t.Fatalf("unrelated run failure with live image must not pull, got %d (calls=%v)", n, env.calls(t))
	}

	// Missing image + successful pull + failing second run must still retry at most ONCE (2 total runs).
	_ = os.Remove(filepath.Join(env.state, "img-present"))
	p.markImageKnown(customImg)
	env.clearLog(t)
	spec2b := spec
	spec2b.ID = "box-retry-once-max"
	if err := p.Create(context.Background(), spec2b); err == nil {
		t.Fatal("expected second run failure to fail Create")
	}
	if n := env.countPrefix(t, "run "); n != 2 {
		t.Fatalf("expected at most 1 retry after missing-image recovery (2 total runs), got %d (calls=%v)", n, env.calls(t))
	}
	if n := env.countPrefix(t, "pull --quiet "+customImg); n != 1 {
		t.Fatalf("expected 1 pull for missing image, got %d (calls=%v)", n, env.calls(t))
	}

	// With fast-podman-off, image was not served from cache, so run must NOT retry.
	if err := os.WriteFile(fastPodmanOffPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	env.clearLog(t)
	spec3 := spec
	spec3.ID = "box-no-retry-off"
	if err := p.Create(context.Background(), spec3); err == nil {
		t.Fatal("expected run failure with fast-podman-off")
	}
	if n := env.countPrefix(t, "run "); n != 1 {
		t.Fatalf("expected 1 run call without cache hit, got %d (calls=%v)", n, env.calls(t))
	}
}

func TestFastPodmanCreateRunErrorsNoSpuriousRetry(t *testing.T) {
	const customImg = "ghcr.io/example/live:1"
	const baseTag = "localhost/berth-base:1"

	t.Run("unrelated run failure with live image returns original error without retry or pull", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	image)
		[ "$2" = "exists" ] && exit 0
		exit 1
		;;
	run)
		echo "Error: the container name \"berth-conflict\" is already in use" >&2
		exit 125
		;;
	pull)
		echo "pull must not run" >&2
		exit 99
		;;
esac
exit 2
`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		p.markImageKnown(customImg)
		spec := BoxSpec{ID: "conflict", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: customImg, UIDBase: 100000}

		err := p.Create(context.Background(), spec)
		if err == nil || !strings.Contains(err.Error(), "already in use") {
			t.Fatalf("expected original name-conflict error, got: %v", err)
		}
		if n := env.countPrefix(t, "run "); n != 1 {
			t.Fatalf("expected 1 run call, got %d (calls=%v)", n, env.calls(t))
		}
		if n := env.countPrefix(t, "image exists "+customImg); n != 1 {
			t.Fatalf("expected 1 image exists check, got %d (calls=%v)", n, env.calls(t))
		}
		if n := env.countPrefix(t, "pull "); n != 0 {
			t.Fatalf("expected 0 pull calls, got %d (calls=%v)", n, env.calls(t))
		}
	})

	t.Run("image exists exit 125 storage error skips pull and returns original run error", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	image)
		echo "Error: storage database locked" >&2
		exit 125
		;;
	run)
		echo "Error: initial run failure: cgroup OOM" >&2
		exit 125
		;;
	pull)
		echo "Error: pull failed" >&2
		exit 125
		;;
esac
exit 2
`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		p.markImageKnown(customImg)
		spec := BoxSpec{ID: "storage-err", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: customImg, UIDBase: 100000}

		err := p.Create(context.Background(), spec)
		if err == nil || !strings.Contains(err.Error(), "initial run failure: cgroup OOM") {
			t.Fatalf("expected original run error, got: %v", err)
		}
		if n := env.countPrefix(t, "run "); n != 1 {
			t.Fatalf("expected 1 run call on storage exit 125, got %d (calls=%v)", n, env.calls(t))
		}
		if n := env.countPrefix(t, "image exists "+customImg); n != 1 {
			t.Fatalf("expected 1 image exists check, got %d (calls=%v)", n, env.calls(t))
		}
		if n := env.countPrefix(t, "pull "); n != 0 {
			t.Fatalf("expected 0 pull calls on storage exit 125, got %d (calls=%v)", n, env.calls(t))
		}
		if p.isImageKnown(customImg) {
			t.Fatal("imgKnown must stay cleared after storage error")
		}
	})

	t.Run("cancelled context on warm BaseName returns ctx.Err with zero subprocesses", func(t *testing.T) {
		env := setupFastPodmanTest(t, `exit 1`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		p.markImageKnown(baseTag)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		spec := BoxSpec{ID: "canceled-warm", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: BaseName, UIDBase: 100000}
		err := p.Create(ctx, spec)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got: %v", err)
		}
		if len(env.calls(t)) != 0 {
			t.Fatalf("expected 0 podman calls on cancelled ctx, got %v", env.calls(t))
		}
	})

	t.Run("cancelled context on cold BaseName returns ctx.Err not base image missing", func(t *testing.T) {
		env := setupFastPodmanTest(t, `exit 1`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := p.ensureImage(ctx, BaseName); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got: %v", err)
		}
		if len(env.calls(t)) != 0 {
			t.Fatalf("expected 0 podman calls on cancelled ctx, got %v", env.calls(t))
		}
	})

	t.Run("storage exit 125 in cold ensureImage does not trigger pull", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	image)
		echo "Error: storage corrupted" >&2
		exit 125
		;;
	pull)
		echo "pull must not run on exit 125" >&2
		exit 99
		;;
esac
exit 2
`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		if _, err := p.ensureImage(context.Background(), customImg); err == nil || !strings.Contains(err.Error(), "storage corrupted") {
			t.Fatalf("expected storage error, got: %v", err)
		}
		if n := env.countPrefix(t, "pull "); n != 0 {
			t.Fatalf("expected 0 pull calls on image exists exit 125, got %d (calls=%v)", n, env.calls(t))
		}
	})
}

func TestFastPodmanTrimImagesUntaggedAndDigest(t *testing.T) {
	const baseTag = "localhost/berth-base:abc123"
	const fooID = "1111111111111111111111111111111111111111111111111111111111111111"
	const fooRaw = "127.0.0.1:5000/foo"
	const fooLatest = "127.0.0.1:5000/foo:latest"
	const fooDigestOnly = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const fooDigestRef = "127.0.0.1:5000/foo@" + fooDigestOnly
	const oldID = "2222222222222222222222222222222222222222222222222222222222222222"
	const oldRaw = "127.0.0.1:5000/old"
	const oldLatest = "127.0.0.1:5000/old:latest"
	const oldDigestRef = "127.0.0.1:5000/old@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	newEnv := func(t *testing.T) *fakePodmanEnv {
		t.Helper()
		return setupFastPodmanTest(t, `
case "$1" in
	image)
		case "$2" in
			exists)
				img="$3"
				case "$img" in
					"`+fooRaw+`"|"`+fooLatest+`"|"`+fooDigestRef+`") [ -f "$STATE/present-foo" ] && exit 0; exit 1 ;;
					"`+oldRaw+`"|"`+oldLatest+`"|"`+oldDigestRef+`") [ -f "$STATE/present-old" ] && exit 0; exit 1 ;;
				esac
				exit 1
				;;
			inspect)
				# image inspect --format {{.Id}} <img...>
				img="$5"
				case "$img" in
					"`+fooRaw+`"|"`+fooLatest+`"|"`+fooDigestRef+`") [ -f "$STATE/present-foo" ] && echo "`+fooID+`" && exit 0; exit 1 ;;
					"`+oldRaw+`"|"`+oldLatest+`"|"`+oldDigestRef+`") [ -f "$STATE/present-old" ] && echo "`+oldID+`" && exit 0; exit 1 ;;
				esac
				exit 1
				;;
		esac
		;;
	pull)
		img="$3"
		case "$img" in
			"`+fooRaw+`"|"`+fooLatest+`"|"`+fooDigestRef+`") : > "$STATE/present-foo"; exit 0 ;;
			"`+oldRaw+`"|"`+oldLatest+`"|"`+oldDigestRef+`") : > "$STATE/present-old"; exit 0 ;;
		esac
		exit 1
		;;
	images)
		printf '['
		sep=""
		if [ -f "$STATE/present-foo" ]; then
			printf '%s{"Id":"%s","Names":["%s"],"RepoDigests":["%s"],"Digest":"%s","Size":2097152}' "$sep" "`+fooID+`" "`+fooLatest+`" "`+fooDigestRef+`" "`+fooDigestOnly+`"
			sep=","
		fi
		if [ -f "$STATE/present-old" ]; then
			printf '%s{"Id":"%s","Names":["%s"],"RepoDigests":["%s"],"Digest":"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","Size":2097152}' "$sep" "`+oldID+`" "`+oldLatest+`" "`+oldDigestRef+`"
			sep=","
		fi
		printf ']\n'
		exit 0
		;;
	rmi)
		img="$2"
		case "$img" in
			"`+fooRaw+`"|"`+fooLatest+`"|"`+fooDigestRef+`") rm -f "$STATE/present-foo"; exit 0 ;;
			"`+oldRaw+`"|"`+oldLatest+`"|"`+oldDigestRef+`") rm -f "$STATE/present-old"; exit 0 ;;
		esac
		exit 0
		;;
esac
echo "unexpected podman call: $*" >&2
exit 2
`)
	}

	t.Run("pulling untagged image under forced trim keeps image and imgKnown accurate", func(t *testing.T) {
		env := newEnv(t)
		// DiskGB=0 forces trimImages threshold to 0 bytes, matching Astra's reproducer.
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 0, BaseTag: baseTag})
		if _, err := p.ensureImage(context.Background(), fooRaw); err != nil {
			t.Fatalf("ensureImage(%s) failed: %v", fooRaw, err)
		}
		if env.countPrefix(t, "rmi "+fooLatest) != 0 {
			t.Fatalf("trimImages must NOT remove just-pulled untagged image %s (calls=%v)", fooRaw, env.calls(t))
		}
		if _, err := os.Stat(filepath.Join(env.state, "present-foo")); err != nil {
			t.Fatalf("image %s disappeared from storage after trimImages", fooRaw)
		}
		if !p.isImageKnown(fooRaw) {
			t.Fatalf("kept image %s should be cached in imgKnown", fooRaw)
		}
	})

	t.Run("pulling digest reference under forced trim keeps image and imgKnown accurate", func(t *testing.T) {
		env := newEnv(t)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 0, BaseTag: baseTag})
		if _, err := p.ensureImage(context.Background(), fooDigestRef); err != nil {
			t.Fatalf("ensureImage(%s) failed: %v", fooDigestRef, err)
		}
		if env.countPrefix(t, "rmi "+fooLatest) != 0 {
			t.Fatalf("trimImages must NOT remove just-pulled digest image %s (calls=%v)", fooDigestRef, env.calls(t))
		}
		if _, err := os.Stat(filepath.Join(env.state, "present-foo")); err != nil {
			t.Fatalf("digest image %s disappeared from storage after trimImages", fooDigestRef)
		}
		if !p.isImageKnown(fooDigestRef) {
			t.Fatalf("kept digest image %s should be cached in imgKnown", fooDigestRef)
		}
	})

	t.Run("trimming an inactive image clears untagged, latest, and digest entries from imgKnown", func(t *testing.T) {
		env := newEnv(t)
		if err := os.WriteFile(filepath.Join(env.state, "present-old"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(env.state, "present-foo"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 0, BaseTag: baseTag})
		p.markImageKnown(oldRaw)
		p.markImageKnown(oldLatest)
		p.markImageKnown(oldDigestRef)
		p.mu.Lock()
		p.imageUse["box-keep"] = fooRaw // untagged active ref protects foo
		p.mu.Unlock()

		p.trimImages(fooRaw)

		if env.countPrefix(t, "rmi "+oldLatest) != 1 {
			t.Fatalf("expected inactive old image to be trimmed, calls=%v", env.calls(t))
		}
		if env.countPrefix(t, "rmi "+fooLatest) != 0 {
			t.Fatalf("active untagged image must not be trimmed, calls=%v", env.calls(t))
		}
		if p.isImageKnown(oldRaw) || p.isImageKnown(oldLatest) || p.isImageKnown(oldDigestRef) {
			t.Fatalf("all cached forms of trimmed image must be cleared: raw=%v latest=%v digest=%v",
				p.isImageKnown(oldRaw), p.isImageKnown(oldLatest), p.isImageKnown(oldDigestRef))
		}
	})

	t.Run("if image disappears during trimImages ensureImage does not record false positive in imgKnown", func(t *testing.T) {
		// Simulate an opaque alias where neither Id nor Name matched and trimImages dropped it anyway.
		const opaqueRef = "127.0.0.1:5000/opaque-alias"
		env := setupFastPodmanTest(t, `
case "$1" in
	image)
		case "$2" in
			exists) [ -f "$STATE/present" ] && exit 0; exit 1 ;;
			inspect) exit 1 ;;
		esac
		;;
	pull)
		: > "$STATE/present"
		exit 0
		;;
	images)
		if [ -f "$STATE/present" ]; then
			echo '[{"Id":"","Names":["127.0.0.1:5000/different-tag:v1"],"Size":2097152}]'
		else
			echo '[]'
		fi
		exit 0
		;;
	rmi)
		rm -f "$STATE/present"
		exit 0
		;;
esac
exit 2
`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 0, BaseTag: baseTag})
		if _, err := p.ensureImage(context.Background(), opaqueRef); err == nil {
			t.Fatalf("expected error when pulled image was removed during trimImages (calls=%v)", env.calls(t))
		}
		if p.isImageKnown(opaqueRef) {
			t.Fatal("removed image must NEVER be left as true in imgKnown")
		}
	})
}

func TestFastPodmanCreatePathsAndInspectFallback(t *testing.T) {
	const baseTag = "localhost/berth-base:1"
	const validCID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const validLayer = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	cases := []struct {
		name           string
		runStdout      string
		makeCgroup     bool
		jsonFile       string
		jsonBody       string
		secondJSONFile string
		secondJSONBody string
		makeUpper      bool
		symlinkOverlay bool
		symlinkLayer   bool
		symlinkUp      bool
		fastOff        bool
		wantInspect    bool
	}{
		{
			name:        "fast path containers.json skips inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   true,
			wantInspect: false,
		},
		{
			name:        "fast path volatile-containers.json skips inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "volatile-containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   true,
			wantInspect: false,
		},
		{
			name:        "short cid falls back to inspect",
			runStdout:   "aaaaaaaaaaaa",
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "uppercase non-hex cid falls back to inspect",
			runStdout:   strings.ToUpper(validCID),
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "missing cgroup falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  false,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "corrupt containers.json falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    `[{"id":`,
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "empty containers.json falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    `[]`,
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "wrong container name falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-other"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "path traversal layer falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":"../escape"}]`, validCID),
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "missing upper diff dir falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   false,
			wantInspect: true,
		},
		{
			name:        "symlink upper diff falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   false,
			symlinkUp:   true,
			wantInspect: true,
		},
		{
			name:         "symlink intermediate layer dir falls back to inspect",
			runStdout:    validCID,
			makeCgroup:   true,
			jsonFile:     "containers.json",
			jsonBody:     fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:    false,
			symlinkLayer: true,
			wantInspect:  true,
		},
		{
			name:           "symlink overlay root falls back to inspect",
			runStdout:      validCID,
			makeCgroup:     true,
			jsonFile:       "containers.json",
			jsonBody:       fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:      false,
			symlinkOverlay: true,
			wantInspect:    true,
		},
		{
			name:        "non-64-hex layer id falls back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":"short-layer-id"}]`, validCID),
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:        "duplicate cid entries in containers.json fall back to inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q},{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer, validCID, validLayer),
			makeUpper:   true,
			wantInspect: true,
		},
		{
			name:           "ambiguous name across containers and volatile json falls back to inspect",
			runStdout:      validCID,
			makeCgroup:     true,
			jsonFile:       "containers.json",
			jsonBody:       fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			secondJSONFile: "volatile-containers.json",
			secondJSONBody: fmt.Sprintf(`[{"id":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","names":["berth-box"],"layer":%q}]`, validLayer),
			makeUpper:      true,
			wantInspect:    true,
		},
		{
			name:        "fast-podman-off forces inspect",
			runStdout:   validCID,
			makeCgroup:  true,
			jsonFile:    "containers.json",
			jsonBody:    fmt.Sprintf(`[{"id":%q,"names":["berth-box"],"layer":%q}]`, validCID, validLayer),
			makeUpper:   true,
			fastOff:     true,
			wantInspect: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fallbackCgRel := "/berth.slice/" + JobsSlice + "/libpod-fallback.scope"
			env := setupFastPodmanTest(t, `
case "$1" in
	image) exit 0 ;;
	run)
		cat "$STATE/run.out"
		exit 0
		;;
	inspect)
		cat "$STATE/inspect.out"
		exit 0
		;;
	exec) exit 0 ;;
esac
echo "unexpected podman call: $*" >&2
exit 2
`)
			spec := BoxSpec{ID: "box", CPUs: []int{0, 1}, MemMB: 256, DiskGB: 1, InMemory: true, Image: BaseName, UIDBase: 100000}
			fallbackUpper := filepath.Join(podmanStoreDir, "overlay", "fallback-layer", "diff")
			if err := os.MkdirAll(fallbackUpper, 0o755); err != nil {
				t.Fatal(err)
			}
			writeValidCgroupLimits(t, podmanCgroupRoot+fallbackCgRel, spec)

			if err := os.WriteFile(filepath.Join(env.state, "run.out"), []byte(tc.runStdout+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(env.state, "inspect.out"), []byte(fallbackCgRel+"|"+fallbackUpper+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}

			fastCgRel := "/berth.slice/" + JobsSlice + "/libpod-" + validCID + ".scope"
			if tc.makeCgroup {
				writeValidCgroupLimits(t, podmanCgroupRoot+fastCgRel, spec)
			}
			fastUpper := filepath.Join(podmanStoreDir, "overlay", validLayer, "diff")
			if tc.makeUpper {
				if err := os.MkdirAll(fastUpper, 0o755); err != nil {
					t.Fatal(err)
				}
				// Also create diff under non-64-hex layer name so only layer-format validation decides.
				if err := os.MkdirAll(filepath.Join(podmanStoreDir, "overlay", "short-layer-id", "diff"), 0o755); err != nil {
					t.Fatal(err)
				}
			} else if tc.symlinkUp {
				if err := os.MkdirAll(filepath.Dir(fastUpper), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(fallbackUpper, fastUpper); err != nil {
					t.Fatal(err)
				}
			} else if tc.symlinkLayer {
				// Intermediate <store>/overlay/<layer> is a symlink to an outside directory containing diff.
				outside := filepath.Join(env.dir, "outside-layer")
				if err := os.MkdirAll(filepath.Join(outside, "diff"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(podmanStoreDir, "overlay"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, filepath.Join(podmanStoreDir, "overlay", validLayer)); err != nil {
					t.Fatal(err)
				}
			} else if tc.symlinkOverlay {
				// <store>/overlay itself is a symlink to an outside directory containing <layer>/diff.
				outsideOverlay := filepath.Join(env.dir, "outside-overlay")
				if err := os.MkdirAll(filepath.Join(outsideOverlay, validLayer, "diff"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(outsideOverlay, "fallback-layer", "diff"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.RemoveAll(filepath.Join(podmanStoreDir, "overlay")); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outsideOverlay, filepath.Join(podmanStoreDir, "overlay")); err != nil {
					t.Fatal(err)
				}
			}
			if tc.jsonFile != "" {
				writeContainersJSON(t, podmanStoreDir, tc.jsonFile, tc.jsonBody)
			}
			if tc.secondJSONFile != "" {
				writeContainersJSON(t, podmanStoreDir, tc.secondJSONFile, tc.secondJSONBody)
			}
			if tc.fastOff {
				if err := os.WriteFile(fastPodmanOffPath, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
			if err := p.Create(context.Background(), spec); err != nil {
				t.Fatalf("Create failed: %v", err)
			}

			gotInspect := env.countPrefix(t, "inspect ")
			if tc.wantInspect && gotInspect != 1 {
				t.Fatalf("expected 1 podman inspect fallback, got %d (calls=%v)", gotInspect, env.calls(t))
			}
			if !tc.wantInspect && gotInspect != 0 {
				t.Fatalf("expected 0 podman inspect calls on fast path, got %d (calls=%v)", gotInspect, env.calls(t))
			}

			p.mu.Lock()
			in := p.info[spec.ID]
			p.mu.Unlock()
			wantCg := podmanCgroupRoot + fastCgRel
			wantUpper := fastUpper
			if tc.wantInspect {
				wantCg = podmanCgroupRoot + fallbackCgRel
				wantUpper = fallbackUpper
			}
			if in.cgroup != wantCg || in.upper != wantUpper {
				t.Fatalf("info mismatch: got (%q, %q), want (%q, %q)", in.cgroup, in.upper, wantCg, wantUpper)
			}
		})
	}
}

func TestFastPodmanDestroyEarlyStoppedAndFallbacks(t *testing.T) {
	setupBox := func(t *testing.T, env *fakePodmanEnv, id, eventsContent string) (*Podman, string, string) {
		t.Helper()
		cg := filepath.Join(podmanCgroupRoot, "berth.slice", JobsSlice, "libpod-"+id+".scope")
		if err := os.MkdirAll(cg, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cg, "cgroup.kill"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if eventsContent != "<omit>" {
			if err := os.WriteFile(filepath.Join(cg, "cgroup.events"), []byte(eventsContent), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		memDir := filepath.Join(memFilesRoot, id)
		if err := os.MkdirAll(memDir, 0o755); err != nil {
			t.Fatal(err)
		}
		// Mark memDir as mounted in fake mountinfo.
		line := fmt.Sprintf("100 1 0:50 / %s rw,nosuid,nodev,noatime - tmpfs berth-files rw\n", memDir)
		if err := os.WriteFile(mountInfoPath, []byte(line), 0o644); err != nil {
			t.Fatal(err)
		}
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100})
		p.cgroups.Store(id, cg)
		p.info[id] = ctrInfo{cgroup: cg, memFiles: memDir}
		return p, cg, memDir
	}

	t.Run("happy path kills waits populated 0 unmounts non-lazy then calls stopped before shutDoors and rm", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	rm)
		[ -f "$STATE/stopped-happened" ] || { echo "rm ran before stopped" >&2; exit 9; }
		exit 0
		;;
	container)
		echo "container exists must not run on fast path" >&2
		exit 0
		;;
esac
exit 2
`)
		p, cg, memDir := setupBox(t, env, "box-fast", "populated 1\nfrozen 0\n")
		depopulateTimeout = 10 * time.Second // on a busy machine the end of the tasks is seen late
		ctx, cancel := context.WithTimeout(t.Context(), depopulateTimeout)
		defer cancel()

		// Transition populated 1 -> populated 0 atomically only after cgroup.kill receives "1".
		doneWatch := make(chan struct{})
		go func() {
			defer close(doneWatch)
			for ; ctx.Err() == nil; time.Sleep(time.Millisecond) {
				if b, err := os.ReadFile(filepath.Join(cg, "cgroup.kill")); err == nil && strings.TrimSpace(string(b)) == "1" {
					time.Sleep(5 * time.Millisecond)
					tmp := filepath.Join(cg, "cgroup.events.tmp")
					if err := os.WriteFile(tmp, []byte("populated 0\nfrozen 0\n"), 0o644); err == nil {
						_ = os.Rename(tmp, filepath.Join(cg, "cgroup.events"))
					}
					return
				}
			}
		}()

		var mu sync.Mutex
		var order []string
		record := func(ev string) {
			mu.Lock()
			order = append(order, ev)
			mu.Unlock()
		}

		unmountFn = func(target string, flags int) error {
			if target != memDir {
				return fmt.Errorf("unexpected unmount target %q", target)
			}
			if flags != 0 {
				t.Errorf("unmount must be non-lazy (flags=0), got %d", flags)
			}
			// Verify cgroup.kill was written and populated is already 0 before unmount!
			kb, _ := os.ReadFile(filepath.Join(cg, "cgroup.kill"))
			if strings.TrimSpace(string(kb)) != "1" {
				t.Errorf("unmount called before cgroup.kill was written: %q", kb)
			}
			if empty, err := cgroupDepopulated(cg); err != nil || !empty {
				t.Errorf("unmount called before populated 0: empty=%v err=%v", empty, err)
			}
			record("unmount")
			// Clear mountinfo entry to simulate kernel unmount.
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}
		shutDoorsFn = func(names ...string) error {
			record("shutDoors")
			return nil
		}

		var stoppedCalls atomic.Int32
		stopped := func() {
			stoppedCalls.Add(1)
			if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("memFiles dir must be removed before stopped(), err=%v", err)
			}
			_ = os.WriteFile(filepath.Join(env.state, "stopped-happened"), nil, 0o644)
			record("stopped")
		}

		if err := p.Destroy("box-fast", stopped); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		<-doneWatch

		if stoppedCalls.Load() != 1 {
			t.Fatalf("expected stopped called once, got %d", stoppedCalls.Load())
		}
		if want := []string{"unmount", "stopped", "shutDoors"}; !slices.Equal(order, want) {
			t.Fatalf("event order = %v, want %v", order, want)
		}
		if env.countPrefix(t, "container exists") != 0 {
			t.Fatalf("container exists should be skipped when rm succeeds, calls=%v", env.calls(t))
		}
		if env.countPrefix(t, "rm ") != 1 {
			t.Fatalf("expected 1 rm call, calls=%v", env.calls(t))
		}
	})

	t.Run("transient EBUSY retries and succeeds early stopped", func(t *testing.T) {
		env := setupFastPodmanTest(t, `case "$1" in rm) exit 0 ;; esac; exit 2`)
		p, _, memDir := setupBox(t, env, "box-retry-umount", "populated 0\nfrozen 0\n")
		unmountBusyTimeout = 10 * time.Second // on a busy machine the second try comes late

		var tries atomic.Int32
		unmountFn = func(target string, flags int) error {
			if flags != 0 {
				t.Errorf("expected flags=0, got %d", flags)
			}
			if tries.Add(1) == 1 {
				return syscall.EBUSY
			}
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}
		var stoppedCalls atomic.Int32
		if err := p.Destroy("box-retry-umount", func() { stoppedCalls.Add(1) }); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 1 || tries.Load() != 2 {
			t.Fatalf("stoppedCalls=%d unmountTries=%d, want 1 and 2", stoppedCalls.Load(), tries.Load())
		}
		if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("memDir still exists: %v", err)
		}
	})

	t.Run("persistent EBUSY skips early stopped and cleans up after rm", func(t *testing.T) {
		env := setupFastPodmanTest(t, `case "$1" in rm) : > "$STATE/rm-done"; exit 0 ;; esac; exit 2`)
		p, _, memDir := setupBox(t, env, "box-ebusy", "populated 0\nfrozen 0\n")

		unmountFn = func(target string, flags int) error {
			if flags != 0 {
				t.Errorf("expected flags=0, got %d", flags)
			}
			// Busy until podman rm finishes, then succeeds in dropFiles.
			if _, err := os.Lstat(filepath.Join(env.state, "rm-done")); err != nil {
				return syscall.EBUSY
			}
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}

		var stoppedCalls atomic.Int32
		if err := p.Destroy("box-ebusy", func() { stoppedCalls.Add(1) }); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 0 {
			t.Fatalf("stopped must NOT be called early on EBUSY, got %d", stoppedCalls.Load())
		}
		if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dropFiles should have removed memDir after rm: %v", err)
		}
	})

	t.Run("populated 1 timeout skips early stopped and does not unmount before shutDoors", func(t *testing.T) {
		env := setupFastPodmanTest(t, `case "$1" in rm) exit 0 ;; esac; exit 2`)
		p, _, memDir := setupBox(t, env, "box-pop1", "populated 1\nfrozen 0\n")

		var shutCalled atomic.Bool
		shutDoorsFn = func(names ...string) error {
			shutCalled.Store(true)
			return nil
		}
		unmountFn = func(target string, flags int) error {
			if !shutCalled.Load() {
				t.Errorf("unmount must not be called before shutDoors when cgroup stays populated 1")
			}
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}

		var stoppedCalls atomic.Int32
		if err := p.Destroy("box-pop1", func() { stoppedCalls.Add(1) }); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 0 {
			t.Fatalf("stopped must NOT be called early while populated 1, got %d", stoppedCalls.Load())
		}
		if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("memDir should be removed by dropFiles: %v", err)
		}
	})

	t.Run("missing or malformed cgroup.events skips early stopped", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			content string
		}{
			{"missing file", "<omit>"},
			{"missing populated key", "frozen 0\n"},
			{"malformed populated value", "populated nope\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				env := setupFastPodmanTest(t, `case "$1" in rm) exit 0 ;; esac; exit 2`)
				p, _, _ := setupBox(t, env, "box-badev", tc.content)

				unmountFn = func(target string, flags int) error {
					_ = os.WriteFile(mountInfoPath, nil, 0o644)
					return nil
				}
				var stoppedCalls atomic.Int32
				if err := p.Destroy("box-badev", func() { stoppedCalls.Add(1) }); err != nil {
					t.Fatalf("Destroy failed: %v", err)
				}
				if stoppedCalls.Load() != 0 {
					t.Fatalf("stopped must NOT be called early for %s, got %d", tc.name, stoppedCalls.Load())
				}
			})
		}
	})

	t.Run("scope removed by systemd after KillNow succeeds early stopped", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	rm)
		[ -f "$STATE/stopped-happened" ] || { echo "rm ran before stopped" >&2; exit 9; }
		exit 0
		;;
	container)
		echo "container exists must not run on fast path" >&2
		exit 0
		;;
esac
exit 2
`)
		p, cg, memDir := setupBox(t, env, "box-reaped", "populated 1\nfrozen 0\n")
		depopulateTimeout = 10 * time.Second // on a busy machine the end of the tasks is seen late
		ctx, cancel := context.WithTimeout(t.Context(), depopulateTimeout)
		defer cancel()

		// Simulate systemd removing the empty scope right after cgroup.kill receives "1"
		// before waitDepopulated ever observes populated 0.
		doneWatch := make(chan struct{})
		go func() {
			defer close(doneWatch)
			for ; ctx.Err() == nil; time.Sleep(time.Millisecond) {
				if b, err := os.ReadFile(filepath.Join(cg, "cgroup.kill")); err == nil && strings.TrimSpace(string(b)) == "1" {
					time.Sleep(5 * time.Millisecond)
					_ = os.Rename(cg, cg+".gone") // at once, as rmdir in the kernel: not first the files and then the directory
					return
				}
			}
		}()

		var mu sync.Mutex
		var order []string
		record := func(ev string) {
			mu.Lock()
			order = append(order, ev)
			mu.Unlock()
		}

		unmountFn = func(target string, flags int) error {
			if target != memDir {
				return fmt.Errorf("unexpected unmount target %q", target)
			}
			if flags != 0 {
				t.Errorf("unmount must be non-lazy (flags=0), got %d", flags)
			}
			if _, err := os.Lstat(cg); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("unmount called while scope still existed with populated 1: err=%v", err)
			}
			record("unmount")
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}
		shutDoorsFn = func(names ...string) error {
			record("shutDoors")
			return nil
		}

		var stoppedCalls atomic.Int32
		stopped := func() {
			stoppedCalls.Add(1)
			if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("memFiles dir must be removed before stopped(), err=%v", err)
			}
			_ = os.WriteFile(filepath.Join(env.state, "stopped-happened"), nil, 0o644)
			record("stopped")
		}

		if err := p.Destroy("box-reaped", stopped); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		<-doneWatch

		if stoppedCalls.Load() != 1 {
			t.Fatalf("expected stopped called once, got %d", stoppedCalls.Load())
		}
		if want := []string{"unmount", "stopped", "shutDoors"}; !slices.Equal(order, want) {
			t.Fatalf("event order = %v, want %v", order, want)
		}
	})

	t.Run("scope already missing before KillNow skips early stopped", func(t *testing.T) {
		env := setupFastPodmanTest(t, `case "$1" in rm) exit 0 ;; esac; exit 2`)
		p, cg, memDir := setupBox(t, env, "box-missing-cg", "populated 0\nfrozen 0\n")
		if err := os.RemoveAll(cg); err != nil {
			t.Fatal(err)
		}

		var shutCalled atomic.Bool
		shutDoorsFn = func(names ...string) error {
			shutCalled.Store(true)
			return nil
		}
		unmountFn = func(target string, flags int) error {
			if !shutCalled.Load() {
				t.Errorf("unmount must not run early when KillNow failed on missing scope")
			}
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}

		var stoppedCalls atomic.Int32
		if err := p.Destroy("box-missing-cg", func() { stoppedCalls.Add(1) }); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 0 {
			t.Fatalf("stopped must NOT be called early when KillNow fails, got %d", stoppedCalls.Load())
		}
		if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("memDir should be removed by dropFiles after rm: %v", err)
		}
	})

	t.Run("scope removed mid-read ENODEV after KillNow succeeds early stopped", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	rm)
		[ -f "$STATE/stopped-happened" ] || { echo "rm ran before stopped" >&2; exit 9; }
		exit 0
		;;
esac
exit 2
`)
		p, cg, memDir := setupBox(t, env, "box-enodev-gone", "populated 1\nfrozen 0\n")

		// Simulate kernel kernfs returning ENODEV during read(cgroup.events) right as
		// systemd unlinks the empty scope directory.
		readCgroupEventsFn = func(path string) ([]byte, error) {
			_ = os.RemoveAll(cg)
			return nil, &os.PathError{Op: "read", Path: path, Err: syscall.ENODEV}
		}

		var mu sync.Mutex
		var order []string
		record := func(ev string) {
			mu.Lock()
			order = append(order, ev)
			mu.Unlock()
		}

		unmountFn = func(target string, flags int) error {
			if target != memDir || flags != 0 {
				t.Errorf("unexpected unmount(%q, %d)", target, flags)
			}
			record("unmount")
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}
		shutDoorsFn = func(names ...string) error {
			record("shutDoors")
			return nil
		}

		var stoppedCalls atomic.Int32
		stopped := func() {
			stoppedCalls.Add(1)
			_ = os.WriteFile(filepath.Join(env.state, "stopped-happened"), nil, 0o644)
			record("stopped")
		}

		if err := p.Destroy("box-enodev-gone", stopped); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 1 {
			t.Fatalf("expected stopped called once, got %d", stoppedCalls.Load())
		}
		if want := []string{"unmount", "stopped", "shutDoors"}; !slices.Equal(order, want) {
			t.Fatalf("event order = %v, want %v", order, want)
		}
	})

	t.Run("ENODEV while scope dir still exists skips early stopped", func(t *testing.T) {
		env := setupFastPodmanTest(t, `case "$1" in rm) exit 0 ;; esac; exit 2`)
		p, _, memDir := setupBox(t, env, "box-enodev-alive", "populated 1\nfrozen 0\n")

		readCgroupEventsFn = func(path string) ([]byte, error) {
			return nil, &os.PathError{Op: "read", Path: path, Err: syscall.ENODEV}
		}

		var shutCalled atomic.Bool
		shutDoorsFn = func(names ...string) error {
			shutCalled.Store(true)
			return nil
		}
		unmountFn = func(target string, flags int) error {
			if !shutCalled.Load() {
				t.Errorf("unmount must not run early when scope dir still exists on ENODEV")
			}
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}

		var stoppedCalls atomic.Int32
		if err := p.Destroy("box-enodev-alive", func() { stoppedCalls.Add(1) }); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 0 {
			t.Fatalf("stopped must NOT be called early while scope dir still exists, got %d", stoppedCalls.Load())
		}
		if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("memDir should be removed by dropFiles after rm: %v", err)
		}
	})

	t.Run("fast-podman-off skips early stopped and checks container exists", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	rm) exit 0 ;;
	container)
		[ -f "$STATE/still-exists" ] && exit 0
		exit 1
		;;
esac
exit 2
`)
		// Provide fake mountpoint & umount scripts for the fast-podman-off dropFiles path.
		if err := os.WriteFile(filepath.Join(env.binDir, "mountpoint"), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(fastPodmanOffPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		p, _, _ := setupBox(t, env, "box-off", "populated 0\nfrozen 0\n")

		var stoppedCalls atomic.Int32
		unmountFn = func(target string, flags int) error {
			t.Errorf("syscall unmount must not be called when fast-podman-off is set")
			return nil
		}

		// When container exists returns 0, Destroy must fail with "still there".
		if err := os.WriteFile(filepath.Join(env.state, "still-exists"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := p.Destroy("box-off", func() { stoppedCalls.Add(1) }); err == nil {
			t.Fatal("expected error when container exists returns 0 under fast-podman-off")
		}
		if stoppedCalls.Load() != 0 {
			t.Fatalf("stopped must NOT be called early under fast-podman-off, got %d", stoppedCalls.Load())
		}
		if env.countPrefix(t, "container exists "+ctrPrefix+"box-off") != 1 {
			t.Fatalf("expected container exists under fast-podman-off, calls=%v", env.calls(t))
		}

		// Now container is gone -> Destroy succeeds, still no early stopped.
		_ = os.Remove(filepath.Join(env.state, "still-exists"))
		if err := p.Destroy("box-off", func() { stoppedCalls.Add(1) }); err != nil {
			t.Fatalf("Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 0 {
			t.Fatalf("stopped must NOT be called early under fast-podman-off, got %d", stoppedCalls.Load())
		}
	})

	t.Run("retry after rm failure calls stopped at most once", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	rm)
		if [ ! -f "$STATE/rm-failed-once" ]; then
			: > "$STATE/rm-failed-once"
			echo "transient rm error" >&2
			exit 1
		fi
		exit 0
		;;
	inspect)
		exit 1
		;;
esac
exit 2
`)
		p, _, memDir := setupBox(t, env, "box-retry-rm", "populated 0\nfrozen 0\n")

		unmountFn = func(target string, flags int) error {
			if _, err := os.Lstat(target); err != nil {
				return syscall.ENOENT
			}
			_ = os.WriteFile(mountInfoPath, nil, 0o644)
			return nil
		}

		var stoppedCalls atomic.Int32
		stopped := func() { stoppedCalls.Add(1) }

		// Attempt 1: early stop unmounts+removes memDir and calls stopped(), then rm fails.
		if err := p.Destroy("box-retry-rm", stopped); err == nil {
			t.Fatal("expected first Destroy to fail on rm")
		}
		if stoppedCalls.Load() != 1 {
			t.Fatalf("expected 1 stopped call after attempt 1, got %d", stoppedCalls.Load())
		}
		if _, err := os.Lstat(memDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("memDir should already be removed after attempt 1: %v", err)
		}

		// Attempt 2: rm succeeds, stopped() must NOT be called a second time.
		if err := p.Destroy("box-retry-rm", stopped); err != nil {
			t.Fatalf("second Destroy failed: %v", err)
		}
		if stoppedCalls.Load() != 1 {
			t.Fatalf("stopped must be called at most once across retries, got %d", stoppedCalls.Load())
		}
	})
}

func TestFastPodmanDropFiles(t *testing.T) {
	t.Run("fast path checks mountinfo and calls non-lazy unmount", func(t *testing.T) {
		setupFastPodmanTest(t, "exit 0")

		dirA := filepath.Join(memFilesRoot, "box-a")
		dirLookalike := filepath.Join(memFilesRoot, "box-a2")
		dirOptOnly := filepath.Join(memFilesRoot, "box-opt")
		dirUnmounted := filepath.Join(memFilesRoot, "box-unm")
		for _, d := range []string{dirA, dirOptOnly, dirUnmounted} {
			if err := os.MkdirAll(filepath.Join(d, "work"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(d, "cache"), 0o755); err != nil {
				t.Fatal(err)
			}
		}

		info := strings.Join([]string{
			fmt.Sprintf("101 1 0:50 / %s rw,nosuid,nodev - tmpfs berth-files rw", dirA),
			fmt.Sprintf("102 1 0:51 / %s rw,nosuid,nodev - tmpfs berth-files rw", dirLookalike),
			// Mention dirOptOnly only in mount options (field 10), not mountpoint (field 5).
			fmt.Sprintf("103 1 0:52 / /elsewhere rw - overlay overlay rw,upperdir=%s", dirOptOnly),
		}, "\n") + "\n"
		if err := os.WriteFile(mountInfoPath, []byte(info), 0o644); err != nil {
			t.Fatal(err)
		}

		var unmounted []string
		unmountFn = func(target string, flags int) error {
			if flags != 0 {
				t.Errorf("dropFiles must pass flags=0 (non-lazy), got %d", flags)
			}
			unmounted = append(unmounted, target)
			return nil
		}

		if err := dropFiles("box-a"); err != nil {
			t.Fatalf("dropFiles(box-a): %v", err)
		}
		if !slices.Equal(unmounted, []string{dirA}) {
			t.Fatalf("unmounted=%v, want [%s]", unmounted, dirA)
		}
		if _, err := os.Lstat(dirA); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dirA still exists: %v", err)
		}

		// box-opt (only in mount options) and box-unm (not in mountinfo) must NOT call unmount.
		unmounted = nil
		if err := dropFiles("box-opt"); err != nil {
			t.Fatalf("dropFiles(box-opt): %v", err)
		}
		if err := dropFiles("box-unm"); err != nil {
			t.Fatalf("dropFiles(box-unm): %v", err)
		}
		if len(unmounted) != 0 {
			t.Fatalf("unexpected unmount calls for non-mounted dirs: %v", unmounted)
		}
		for _, d := range []string{dirOptOnly, dirUnmounted} {
			if _, err := os.Lstat(d); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s still exists: %v", d, err)
			}
		}

		// Exact mountpoint match: box-a must NOT match box-a2 when box-a is absent.
		onlyLookalike := fmt.Sprintf("102 1 0:51 / %s rw - tmpfs berth-files rw\n", dirLookalike)
		if mountInfoHas(onlyLookalike, dirA) {
			t.Fatalf("mountInfoHas matched prefix %q against %q", dirA, dirLookalike)
		}
	})

	t.Run("unmount EBUSY returns error and keeps directory", func(t *testing.T) {
		setupFastPodmanTest(t, "exit 0")
		dir := filepath.Join(memFilesRoot, "box-busy")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		line := fmt.Sprintf("101 1 0:50 / %s rw - tmpfs berth-files rw\n", dir)
		if err := os.WriteFile(mountInfoPath, []byte(line), 0o644); err != nil {
			t.Fatal(err)
		}
		unmountFn = func(target string, flags int) error { return syscall.EBUSY }

		if err := dropFiles("box-busy"); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("expected EBUSY, got %v", err)
		}
		if _, err := os.Lstat(dir); err != nil {
			t.Fatalf("directory must remain on unmount failure: %v", err)
		}
	})

	t.Run("fast-podman-off falls back to mountpoint and umount subprocesses", func(t *testing.T) {
		env := setupFastPodmanTest(t, "exit 0")
		if err := os.WriteFile(fastPodmanOffPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(memFilesRoot, "box-subproc")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}

		subLog := filepath.Join(env.dir, "sub.log")
		mpScript := fmt.Sprintf("#!/bin/sh\necho \"mountpoint $*\" >> %q\nexit 0\n", subLog)
		umScript := fmt.Sprintf("#!/bin/sh\necho \"umount $*\" >> %q\nexit 0\n", subLog)
		if err := os.WriteFile(filepath.Join(env.binDir, "mountpoint"), []byte(mpScript), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(env.binDir, "umount"), []byte(umScript), 0o755); err != nil {
			t.Fatal(err)
		}

		unmountFn = func(target string, flags int) error {
			t.Errorf("syscall unmount must not be used when fast-podman-off is set")
			return nil
		}
		if err := dropFiles("box-subproc"); err != nil {
			t.Fatalf("dropFiles with fast-podman-off: %v", err)
		}
		b, err := os.ReadFile(subLog)
		if err != nil {
			t.Fatal(err)
		}
		got := string(b)
		if !strings.Contains(got, "mountpoint -q "+dir) || !strings.Contains(got, "umount "+dir) {
			t.Fatalf("expected mountpoint and umount calls, got:\n%s", got)
		}
		if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dir still exists: %v", err)
		}
	})
}

func TestFastPodmanConcurrentImageCache(t *testing.T) {
	setupFastPodmanTest(t, `
case "$1" in
	image) exit 0 ;;
	images) echo '[{"Names":["ghcr.io/example/old:1"],"Size":21474836480}]' ;;
	rmi) exit 0 ;;
esac
`)
	p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: "localhost/berth-base:1"})
	ctx := context.Background()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for range 15 {
				_, _ = p.ensureImage(ctx, BaseName)
				p.markImageKnown("ghcr.io/example/old:1")
				_ = p.isImageKnown("ghcr.io/example/old:1")
				if i%2 == 0 {
					p.trimImages(BaseName)
				} else {
					p.forgetImageKnown("ghcr.io/example/old:1")
				}
			}
		}(g)
	}
	wg.Wait()
}

type earlyDestroyPodmanRT struct {
	*Podman
	t *testing.T
}

func (r *earlyDestroyPodmanRT) Create(_ context.Context, s BoxSpec) error {
	cg := filepath.Join(podmanCgroupRoot, "berth.slice", JobsSlice, "libpod-"+s.ID+".scope")
	if err := os.MkdirAll(cg, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(cg, "cgroup.kill"), nil, 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(cg, "cgroup.events"), []byte("populated 0\nfrozen 0\n"), 0o644); err != nil {
		return err
	}
	memDir := filepath.Join(memFilesRoot, s.ID)
	if err := os.MkdirAll(memDir, 0o755); err != nil {
		return err
	}
	r.cgroups.Store(s.ID, cg)
	r.mu.Lock()
	r.info[s.ID] = ctrInfo{cgroup: cg, memFiles: memDir}
	r.mu.Unlock()
	return nil
}

func (r *earlyDestroyPodmanRT) Exec(context.Context, string, ExecSpec) (int, error) { return 0, nil }
func (r *earlyDestroyPodmanRT) KillAll(string) error                                { return nil }
func (r *earlyDestroyPodmanRT) KillEverything() error                               { return nil }
func (r *earlyDestroyPodmanRT) Weigh() map[string]int                               { return map[string]int{} }
func (r *earlyDestroyPodmanRT) KillPack(string, string) error                       { return nil }
func (r *earlyDestroyPodmanRT) Alive(string) bool                                   { return true }
func (r *earlyDestroyPodmanRT) Usage(string) Usage                                  { return Usage{} }
func (r *earlyDestroyPodmanRT) SetWeight(string, int) error                         { return nil }
func (r *earlyDestroyPodmanRT) SetCores(string, []int) error                        { return nil }
func (r *earlyDestroyPodmanRT) List() ([]string, error)                             { return nil, nil }

func TestFastPodmanDestroyAgentStoppedCompat(t *testing.T) {
	setupFastPodmanTest(t, `case "$1" in rm) exit 0 ;; esac; exit 2`)

	unmountFn = func(target string, flags int) error {
		if flags != 0 {
			t.Errorf("expected flags=0, got %d", flags)
		}
		return nil
	}
	inShutDoors := make(chan struct{})
	releaseRM := make(chan struct{})
	shutDoorsFn = func(names ...string) error {
		close(inShutDoors)
		<-releaseRM
		return nil
	}

	p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100})
	a, _, _ := setup(t, newRT())
	a.RT = &earlyDestroyPodmanRT{Podman: p, t: t}
	r := req("fast", 2, 1024)
	b, f := a.Reserve("desk", r)
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)

	a.mu.Lock()
	st := a.boxes[b.ID]
	gone := st.gone
	a.mu.Unlock()

	// a.Stop must return as soon as early stopped() fires, BEFORE shutDoors/podman rm finishes!
	if f := a.Stop(b.ID, "stopped", "done"); f != nil {
		t.Fatal(f)
	}
	<-inShutDoors

	a.mu.Lock()
	cores, mem, files, disk := a.freeLocked()
	stoppedNow := st.isStopped()
	a.mu.Unlock()
	if !stoppedNow {
		t.Fatal("box must be marked stopped before podman rm finishes")
	}
	// Cores, memory, and files memory are already released; pool disk stays held until rm ends.
	if cores != a.Cfg.CPU || mem != a.Cfg.MemMB || files != a.Cfg.FilesMemMB() {
		t.Fatalf("resources not freed on early stopped: cores=%d mem=%d files=%d", cores, mem, files)
	}
	if disk >= a.Cfg.TaskDiskGB() {
		t.Fatalf("pool disk must stay held until rm finishes: disk=%d limit=%d", disk, a.Cfg.TaskDiskGB())
	}

	close(releaseRM)
	select {
	case <-gone:
	case <-time.After(5 * time.Second):
		t.Fatal("box did not finish removal after rm released")
	}

	a.mu.Lock()
	_, _, _, diskAfter := a.freeLocked()
	_, stillPresent := a.boxes[b.ID]
	a.mu.Unlock()
	if stillPresent || diskAfter != a.Cfg.TaskDiskGB() {
		t.Fatalf("box cleanup incomplete: stillPresent=%v diskAfter=%d", stillPresent, diskAfter)
	}
}

func TestFastPodmanSecondProbe125(t *testing.T) {
	const img = "docker.io/library/alpine:latest"
	const baseTag = "localhost/berth-base:1"

	t.Run("cached run error then image exists 1 then 125 preserves both errors without pull or retry", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	run)
		echo "first-run-error" >&2
		exit 125
		;;
	image)
		if [ -f "$STATE/first-probe-done" ]; then
			echo "store-error" >&2
			exit 125
		fi
		: > "$STATE/first-probe-done"
		exit 1
		;;
	pull)
		echo "pull must not run" >&2
		exit 99
		;;
esac
exit 2
`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		p.markImageKnown(img)
		spec := BoxSpec{ID: "rsecond", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: img, UIDBase: 100000}

		err := p.Create(context.Background(), spec)
		if err == nil {
			t.Fatal("expected Create error")
		}
		if !strings.Contains(err.Error(), "first-run-error") {
			t.Fatalf("original run error lost after 1 -> 125 probes: %v", err)
		}
		if !strings.Contains(err.Error(), "store-error") {
			t.Fatalf("image check error missing after 1 -> 125 probes: %v", err)
		}
		if _, isAPIFail := err.(*api.Fail); isAPIFail {
			t.Fatalf("expected wrapped run error (not *api.Fail) for Agent.create, got %T: %v", err, err)
		}
		if n := env.countPrefix(t, "run "); n != 1 {
			t.Fatalf("expected 1 run call, got %d", n)
		}
		if n := env.countPrefix(t, "image exists "+img); n != 2 {
			t.Fatalf("expected 2 image exists probes, got %d", n)
		}
		if n := env.countPrefix(t, "pull "); n != 0 {
			t.Fatalf("expected 0 pull calls, got %d", n)
		}
	})

	t.Run("cancelled context on second probe keeps ctx.Err priority", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	run)
		echo "first-run-error" >&2
		exit 125
		;;
	image)
		if [ -f "$STATE/first-probe-done" ]; then
			: > "$STATE/in-second-probe"
			exec sleep 5
		fi
		: > "$STATE/first-probe-done"
		exit 1
		;;
esac
exit 2
`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		p.markImageKnown(img)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			for range 500 {
				if _, err := os.Stat(filepath.Join(env.state, "in-second-probe")); err == nil {
					cancel()
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		spec := BoxSpec{ID: "rcancel", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: img, UIDBase: 100000}
		err := p.Create(ctx, spec)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled priority, got %v", err)
		}
	})
}

func TestFastPodmanTrimConcurrent(t *testing.T) {
	const raw = "docker.io/library/alpine"
	const latest = raw + ":latest"
	const busybox = "docker.io/library/busybox:1"
	const baseTag = "localhost/berth-base:1"

	t.Run("Create registering image after trim snapshot prevents rmi", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	image)
		case "$2" in
			inspect)
				if [ "$5" = "`+busybox+`" ]; then
					: > "$STATE/snapshot"
					for i in $(seq 1 500); do [ -f "$STATE/release-inspect" ] && break; sleep 0.005; done
					echo bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
					exit 0
				fi
				exit 1
				;;
			exists)
				[ ! -f "$STATE/gone" ] && exit 0
				exit 1
				;;
		esac
		;;
	images)
		echo '[{"Id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","Names":["`+latest+`"],"Size":12884901888},{"Id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","Names":["`+busybox+`"],"Size":1048576}]'
		exit 0
		;;
	rmi)
		[ "$2" = "`+latest+`" ] || exit 125
		: > "$STATE/gone"
		exit 0
		;;
	run)
		if [ -f "$STATE/gone" ]; then
			echo "image not known" >&2
			exit 125
		fi
		echo "retained" >&2
		exit 99
		;;
esac
exit 2
`)
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		trimDone := make(chan bool, 1)
		go func() { trimDone <- p.trimImages(busybox) }()

		for range 500 {
			if _, err := os.Stat(filepath.Join(env.state, "snapshot")); err == nil {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if _, err := os.Stat(filepath.Join(env.state, "snapshot")); err != nil {
			t.Fatal("trimImages did not reach inspect pause")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		createDone := make(chan error, 1)
		go func() {
			spec := BoxSpec{ID: "rsecond", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: latest, UIDBase: 100000}
			createDone <- p.Create(ctx, spec)
		}()

		// Wait until Create has registered imageUse (plus brief pause so uncoordinated probes run first).
		for range 500 {
			p.mu.Lock()
			used := p.imageUse["rsecond"]
			p.mu.Unlock()
			if used == latest {
				break
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(30 * time.Millisecond)
		if err := os.WriteFile(filepath.Join(env.state, "release-inspect"), nil, 0o600); err != nil {
			t.Fatal(err)
		}

		trimmed := <-trimDone
		runErr := <-createDone
		if trimmed || env.countPrefix(t, "rmi "+latest) > 0 {
			t.Fatalf("trim removed image of concurrent starting Create: trimmed=%v rmi=%d runErr=%v", trimmed, env.countPrefix(t, "rmi "), runErr)
		}
		if runErr == nil || !strings.Contains(runErr.Error(), "retained") {
			t.Fatalf("expected run to see retained image, got: %v", runErr)
		}
	})

	t.Run("Create arriving while rmi is already in flight waits and re-pulls cleanly", func(t *testing.T) {
		env := setupFastPodmanTest(t, `
case "$1" in
	image)
		case "$2" in
			inspect)
				[ "$5" = "`+busybox+`" ] && echo bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb && exit 0
				exit 1
				;;
			exists)
				[ -f "$STATE/present" ] && exit 0
				exit 1
				;;
		esac
		;;
	images)
		if [ -f "$STATE/present" ]; then
			echo '[{"Id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","Names":["`+latest+`"],"Size":12884901888},{"Id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","Names":["`+busybox+`"],"Size":1048576}]'
		else
			echo '[{"Id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","Names":["`+busybox+`"],"Size":1048576}]'
		fi
		exit 0
		;;
	rmi)
		if [ "$2" = "`+latest+`" ]; then
			: > "$STATE/in-rmi"
			sleep 0.06
			rm -f "$STATE/present"
		fi
		exit 0
		;;
	pull)
		: > "$STATE/present"
		exit 0
		;;
	run)
		if [ ! -f "$STATE/present" ]; then
			echo "image not known" >&2
			exit 125
		fi
		echo "retained" >&2
		exit 99
		;;
esac
exit 2
`)
		if err := os.WriteFile(filepath.Join(env.state, "present"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
		trimDone := make(chan bool, 1)
		go func() { trimDone <- p.trimImages(busybox) }()

		for range 500 {
			if _, err := os.Stat(filepath.Join(env.state, "in-rmi")); err == nil {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if _, err := os.Stat(filepath.Join(env.state, "in-rmi")); err != nil {
			t.Fatal("trimImages did not reach rmi")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		spec := BoxSpec{ID: "rafter-rmi", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: latest, UIDBase: 100000}
		runErr := p.Create(ctx, spec)
		<-trimDone
		if runErr == nil || !strings.Contains(runErr.Error(), "retained") {
			t.Fatalf("Create racing with in-flight rmi must wait and recover via pull, got: %v (calls=%v)", runErr, env.calls(t))
		}
		if env.countPrefix(t, "pull --quiet "+latest) != 1 {
			t.Fatalf("expected 1 pull after in-flight rmi finished, calls=%v", env.calls(t))
		}
	})
}

func TestFastPodmanLateProbe(t *testing.T) {
	const latest = "docker.io/library/alpine:latest"
	const busybox = "docker.io/library/busybox:1"
	const baseTag = "localhost/berth-base:1"

	env := setupFastPodmanTest(t, `
case "$1" in
	image)
		case "$2" in
			inspect)
				[ "$5" = "`+busybox+`" ] && echo bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb && exit 0
				exit 1
				;;
			exists)
				if [ "$3" = "`+busybox+`" ]; then
					[ -f "$STATE/pulled" ] && exit 0
					exit 1
				fi
				if [ ! -f "$STATE/probed" ]; then
					: > "$STATE/probed"
					for i in $(seq 1 500); do [ -f "$STATE/trim-finished" ] && exit 0; sleep 0.005; done
					exit 125
				fi
				[ ! -f "$STATE/gone" ] && exit 0
				exit 1
				;;
		esac
		;;
	pull)
		case "$*" in
			*"`+latest+`"*)
				echo "repull-blocked" >&2
				exit 1
				;;
		esac
		: > "$STATE/pulled"
		exit 0
		;;
	images)
		echo '[{"Id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","Names":["`+latest+`"],"Size":12884901888},{"Id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","Names":["`+busybox+`"],"Size":1048576}]'
		exit 0
		;;
	rmi)
		[ "$2" = "`+latest+`" ] || exit 125
		: > "$STATE/gone"
		exit 0
		;;
esac
exit 2
`)

	p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Start a probe for alpine:latest BEFORE trimImages runs; hold its exit-0 reply until after trim completes.
	lateDone := make(chan error, 1)
	go func() {
		_, err := p.ensureImage(ctx, latest)
		lateDone <- err
	}()
	for range 500 {
		if _, err := os.Stat(filepath.Join(env.state, "probed")); err == nil {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if _, err := os.Stat(filepath.Join(env.state, "probed")); err != nil {
		t.Fatal("late probe did not start")
	}

	if _, err := p.ensureImage(ctx, busybox); err != nil {
		t.Fatalf("ensureImage(busybox) failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(env.state, "trim-finished"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// The late exit-0 came from a stale epoch before trim; ensureImage must reject it,
	// re-probe storage (seeing imageMissing), and attempt to re-pull rather than returning nil.
	if err := <-lateDone; err == nil || !strings.Contains(err.Error(), "repull-blocked") {
		t.Fatalf("late ensureImage must reject stale probe and re-pull, got: %v", err)
	}

	if env.countPrefix(t, "rmi "+latest) != 1 {
		t.Fatalf("expected alpine to be trimmed, calls=%v", env.calls(t))
	}
	if st, err := probeImageExists(ctx, latest); err != nil || st != imageMissing {
		t.Fatalf("expected alpine missing in storage, got st=%v err=%v", st, err)
	}
	if p.isImageKnown(latest) {
		t.Fatal("late probe from before trim must NOT write a stale positive into imgKnown")
	}
}

func TestFastPodmanRollbackAlias(t *testing.T) {
	const raw = "docker.io/library/alpine"
	const latest = raw + ":latest"
	const digest = raw + "@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const baseTag = "localhost/berth-base:1"

	for _, tc := range []struct {
		name  string
		alias string
	}{
		{"latest alias", latest},
		{"digest alias", digest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := setupFastPodmanTest(t, `
case "$1" in
	image)
		[ "$2" = "exists" ] || exit 125
		[ -f "$STATE/present" ] && exit 0
		exit 1
		;;
	pull)
		: > "$STATE/present"
		exit 0
		;;
	images)
		echo '[{"Id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","Names":["`+latest+`"],"RepoDigests":["`+digest+`"],"Size":2097152}]'
		exit 0
		;;
	rmi)
		rm -f "$STATE/present"
		exit 0
		;;
	run)
		if [ ! -f "$STATE/present" ]; then
			echo "image not known" >&2
			exit 125
		fi
		echo "should-not-run-unaccepted" >&2
		exit 99
		;;
esac
exit 2
`)
			p := NewPodman(&Config{Name: "s1", Class: "primary", DiskGB: 100, BaseTag: baseTag})
			started := make(chan struct{})
			proceed := make(chan struct{})
			var firstCheck sync.Once
			poolUsageFn = func() (int, int) {
				firstCheck.Do(func() {
					close(started)
					<-proceed
				})
				return 100, 98 // > 97% -> force rollback
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			res1 := make(chan error, 1)
			go func() {
				_, err := p.ensureImage(ctx, raw)
				res1 <- err
			}()

			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("first pull did not reach disk check")
			}

			res2 := make(chan error, 1)
			go func() {
				spec := BoxSpec{ID: "rsecond", CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: tc.alias, UIDBase: 100000}
				res2 <- p.Create(ctx, spec)
			}()

			// Wait until second Create has registered imageUse (plus brief window for uncoordinated probes).
			for range 500 {
				p.mu.Lock()
				used := p.imageUse["rsecond"]
				p.mu.Unlock()
				if used == tc.alias {
					break
				}
				time.Sleep(time.Millisecond)
			}
			time.Sleep(30 * time.Millisecond)
			close(proceed)

			err1 := <-res1
			if err1 == nil || !strings.Contains(err1.Error(), "too big") {
				t.Fatalf("expected rollback disk error for first pull, got: %v", err1)
			}
			_ = <-res2

			if st, err := probeImageExists(ctx, tc.alias); err != nil || st != imageMissing {
				t.Fatalf("expected image absent after rollback, got st=%v err=%v", st, err)
			}
			if p.isImageKnown(raw) || p.isImageKnown(tc.alias) {
				t.Fatalf("rollback must leave no alias cached: raw=%v alias=%v", p.isImageKnown(raw), p.isImageKnown(tc.alias))
			}
			if n := env.countPrefix(t, "run "); n != 0 {
				t.Fatalf("concurrent Create must not run unaccepted image before disk check finishes, got %d run calls", n)
			}
			env.clearLog(t)
			hit, _ := p.ensureImage(ctx, tc.alias)
			if hit {
				t.Fatalf("subsequent ensureImage(%s) got stale cache hit after rollback", tc.alias)
			}
		})
	}
}

func TestFastPodmanProbeCrossesPull(t *testing.T) {
	const raw = "docker.io/library/alpine"
	for _, suffix := range []string{":latest", "@sha256:" + strings.Repeat("a", 64)} {
		for _, pct := range []int{98, 97} {
			t.Run(fmt.Sprintf("%s-%d", suffix[:6], pct), func(t *testing.T) {
				alias := raw + suffix
				env := setupFastPodmanTest(t, `
case "$1" in
	image)
		[ "$2" = exists ] || exit 125
		if [ "$3" = "`+alias+`" ] && [ ! -f "$STATE/first" ]; then
			: > "$STATE/first"
			for i in $(seq 1 800); do [ -f "$STATE/check" ] && break; sleep 0.003; done
			[ -f "$STATE/check" ] || exit 125
		fi
		[ -f "$STATE/present" ] && exit 0
		exit 1
		;;
	pull)
		: > "$STATE/present"
		exit 0
		;;
	images)
		echo '[{"Names":["docker.io/library/alpine:latest"],"Size":2097152}]'
		exit 0
		;;
	rmi)
		rm -f "$STATE/present"
		exit 0
		;;
	run)
		if [ ! -f "$STATE/released" ]; then echo early-run >&2; exit 99; fi
		echo accepted-run >&2
		exit 99
		;;
	*)
		exit 125
		;;
esac`)
				p := NewPodman(&Config{Name: "test", Class: "primary", DiskGB: 100, Port: 12345, CPU: 4, MemMB: 4096, BaseTag: "localhost/berth/base:foo", Images: DefaultImages})
				if p.Cfg.Validate() != nil || !p.Cfg.ImageAllowed(raw) || !p.Cfg.ImageAllowed(alias) {
					t.Fatal("invalid fixture")
				}
				ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
				defer cancel()
				checked, proceed := make(chan struct{}), make(chan struct{})
				touch := func(name string) {
					if err := os.WriteFile(filepath.Join(env.state, name), nil, 0o600); err != nil {
						t.Error(err)
					}
				}
				var once sync.Once
				poolUsageFn = func() (int, int) {
					once.Do(func() {
						touch("check")
						close(checked)
						select {
						case <-proceed:
						case <-ctx.Done():
						}
					})
					return 100, pct
				}
				spec := func(id, img string) BoxSpec {
					return BoxSpec{ID: id, CPUs: []int{0}, MemMB: 256, DiskGB: 1, InMemory: true, Image: img, UIDBase: 100000}
				}
				a, b := make(chan error, 1), make(chan error, 1)
				go func() { a <- p.Create(ctx, spec("alias", alias)) }()
				for {
					if _, err := os.Stat(filepath.Join(env.state, "first")); err == nil {
						break
					}
					if ctx.Err() != nil {
						t.Fatal("no alias probe")
					}
					time.Sleep(time.Millisecond)
				}
				go func() { b <- p.Create(ctx, spec("raw", raw)) }()
				select {
				case <-checked:
				case <-ctx.Done():
					t.Fatal("no disk check")
				}
				var ae error
				early := false
				select {
				case ae = <-a:
					early = true
				case <-time.After(150 * time.Millisecond):
				}
				_, mut := p.imageCacheEpoch()
				touch("released")
				close(proceed)
				be := <-b
				if !early {
					ae = <-a
				}
				runs := env.countPrefix(t, "run ")
				pulls := env.countPrefix(t, "pull ")
				removes := env.countPrefix(t, "rmi ")
				p.mu.Lock()
				idle := p.imgDone == nil && p.imgMutating == 0
				p.mu.Unlock()
				if !idle || mut != 1 || ctx.Err() != nil {
					t.Fatalf("bad barrier or leaked mutation: idle=%v mut=%d ctx=%v", idle, mut, ctx.Err())
				}
				if pct == 98 {
					if be == nil || !strings.Contains(be.Error(), "too big") || removes < 1 || p.isImageKnown(raw) || p.isImageKnown(alias) {
						t.Fatalf("bad rollback: be=%v removes=%d known=%v/%v", be, removes, p.isImageKnown(raw), p.isImageKnown(alias))
					}
					if runs != 0 || early {
						t.Fatalf("Create ran an unaccepted image: runs=%d early=%v ae=%v", runs, early, ae)
					}
				} else if runs != 2 || pulls != 1 || removes != 0 || !p.isImageKnown(raw) {
					t.Fatalf("wrong boundary behavior: runs=%d pulls=%d removes=%d known=%v ae=%v be=%v", runs, pulls, removes, p.isImageKnown(raw), ae, be)
				}
			})
		}
	}
}

func TestFastPodmanNestedMutation(t *testing.T) {
	env := setupFastPodmanTest(t, `[ "$1" = image ] && [ "$2" = exists ] && exit 0; exit 125`)
	p := NewPodman(&Config{Name: "test", BaseTag: "localhost/berth/base:foo"})
	p.beginImageMutation()
	ch := p.imgDone
	p.beginImageMutation()
	p.endImageMutation()
	base, stop := context.WithTimeout(t.Context(), 10*time.Second) // starts a program, which may take long
	defer stop()
	if hit, err := p.ensureImage(base, BaseName); hit || err != nil {
		t.Fatalf("base hit=%v err=%v", hit, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
	defer cancel()
	if _, err := p.ensureImage(ctx, "docker.io/library/alpine"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline, got %v", err)
	}
	if n := env.countPrefix(t, "image exists "); n != 1 {
		t.Fatalf("pending non-base probe leaked, count=%d", n)
	}
	if ch != p.imgDone || p.imgMutating != 1 {
		t.Fatal("premature close")
	}
	var group sync.WaitGroup
	ctx2, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	for range 24 {
		group.Add(1)
		go func() {
			defer group.Done()
			if e := p.waitImageMutation(ctx2); e != nil {
				t.Error(e)
			}
		}()
	}
	p.endImageMutation()
	group.Wait()
	select {
	case <-ch:
	default:
		t.Fatal("leaked channel")
	}
	if p.imgDone != nil || p.imgMutating != 0 {
		t.Fatal("not idle")
	}
	p.beginImageMutation()
	if p.imgDone == nil || p.imgDone == ch {
		t.Fatal("old epoch")
	}
	p.endImageMutation()
}

func TestFastPodmanSeededAliasRollback(t *testing.T) {
	const raw = "docker.io/library/alpine"
	latest, digest := raw+":latest", raw+"@sha256:"+strings.Repeat("a", 64)
	env := setupFastPodmanTest(t, `case "$1" in
	image) exit 1;;
	pull|rmi) exit 0;;
	images) echo '[]';;
	*) exit 125;;
esac`)
	p := NewPodman(&Config{Name: "test", DiskGB: 100, BaseTag: "localhost/berth/base:foo"})
	p.markImageKnown(latest)
	p.markImageKnown(digest)
	poolUsageFn = func() (int, int) { return 100, 98 }
	_, err := p.ensureImage(context.Background(), raw)
	if err == nil || !strings.Contains(err.Error(), "too big") || env.countPrefix(t, "rmi ") != 1 {
		t.Fatalf("bad rollback: err=%v rmi=%d", err, env.countPrefix(t, "rmi "))
	}
	if p.isImageKnown(raw) || p.isImageKnown(latest) || p.isImageKnown(digest) {
		t.Fatal("stale alias")
	}
}
