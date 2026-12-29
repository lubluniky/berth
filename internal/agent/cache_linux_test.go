package agent

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/box"
)

// cachesOnPaper gives a Podman whose caches lie in a plain directory: it says how full each
// is, and which quota number it has.
func cachesOnPaper(t *testing.T) (p *Podman, usedGB map[string]int, proj map[string]uint32, unread map[string]bool) {
	usedGB, proj, unread = map[string]int{}, map[string]uint32{}, map[string]bool{}
	was, real, off := cacheRoot, xfs, cacheGuardOff
	cacheRoot = t.TempDir()
	cacheGuardOff = filepath.Join(t.TempDir(), "cache-guard-off")
	t.Cleanup(func() { cacheRoot, xfs, cacheGuardOff = was, real, off })
	p = &Podman{Cfg: &Config{Class: "primary", DiskGB: 200}, info: map[string]ctrInfo{}, cacheUse: map[string]string{}}
	name := filepath.Base
	xfs.usage = func(dir string) (int, int) { return p.Cfg.ProjectCacheGB() << 10, usedGB[name(dir)] << 10 }
	xfs.projectID = func(dir string) (uint32, error) {
		if _, err := os.Lstat(dir); err != nil {
			return 0, err
		} else if unread[filepath.Base(dir)] {
			return 0, errors.New("input/output error")
		}
		return proj[name(dir)], nil
	}
	xfs.quota = func(cmds ...string) error {
		var dir string
		var id uint32
		if n, _ := fmt.Sscanf(cmds[0], "project -s -p %s %d", &dir, &id); n == 2 {
			proj[filepath.Base(dir)] = id
		}
		return nil
	}
	return
}

func key(c string) string { return strings.Repeat(c, 32) }

// A project whose cache was replaced can have two. When its new tasks are gone, the newer one
// cannot be put aside while the older is in use, and it still takes a place.
func TestStuckCacheTakesItsPlace(t *testing.T) {
	p, usedGB, proj, _ := cachesOnPaper(t)
	each := p.Cfg.ProjectCacheGB()
	if n := p.Cfg.CacheDiskGB() / each; n != 5 {
		t.Fatal(n, "places")
	}
	have := func(dir, id, use string) {
		if err := os.Mkdir(filepath.Join(cacheRoot, dir), 0o700); err != nil {
			t.Fatal(err)
		}
		usedGB[dir], proj[dir] = each-1, uint32(len(proj)+1)
		if use != "" {
			p.cacheUse[id], p.info[id] = use, ctrInfo{cache: filepath.Join(cacheRoot, dir)}
		}
	}
	uid := os.Getuid() - box.UID
	have(key("a")+".old", "t1", key("a")+".old")
	have(key("a"), "", "")
	have(key("b"), "t2", key("b"))
	have(key("c"), "t3", key("c"))
	have(key("d"), "t4", key("d"))
	if dir, err := p.cache(BoxSpec{ID: "t5", CacheKey: key("e"), UIDBase: uid}); dir != "" || err != nil {
		t.Fatalf("a sixth cache of %d GB in a share of %d GB: %q %v", each, p.Cfg.CacheDiskGB(), dir, err)
	}
	p.mu.Lock()
	delete(p.info, "t4")
	p.leaveCacheLocked("t4") // now d can go
	p.mu.Unlock()
	if dir, err := p.cache(BoxSpec{ID: "t5", CacheKey: key("e"), UIDBase: uid}); dir == "" || err != nil {
		t.Fatal("no cache though there is a place:", err)
	}
}

// Two caches of one project never get the same quota number, not even when the number of the
// older one cannot be read.
func TestCachesDoNotShareQuota(t *testing.T) {
	p, _, proj, unread := cachesOnPaper(t)
	s := BoxSpec{ID: "t2", CacheKey: key("a"), UIDBase: os.Getuid() - box.UID}
	old := key("a") + ".old"
	if err := os.Mkdir(filepath.Join(cacheRoot, old), 0o700); err != nil {
		t.Fatal(err)
	}
	p.cacheUse["t1"], p.info["t1"] = old, ctrInfo{}
	proj[old] = uint32(cacheProjID + 2*(s.UIDBase-uidFirst)/uidRange)
	unread[old] = true
	before := maps.Clone(p.cacheUse)
	if dir, err := p.cache(s); dir != "" || err != nil || !maps.Equal(p.cacheUse, before) {
		t.Fatal("a cache with a number that may be taken:", dir, err, p.cacheUse)
	}
	unread[old] = false
	if dir, err := p.cache(s); dir == "" || err != nil || proj[key("a")+".new"] != proj[old]+1 {
		t.Fatal(dir, err, proj)
	}
}

// A project that always has tasks never lets go of its cache: a full one is put aside with
// them and deleted after the last, while new tasks get another.
func TestFullCacheOfBusyProject(t *testing.T) {
	was := cacheRoot
	cacheRoot = t.TempDir()
	defer func() { cacheRoot = was }()
	dir := filepath.Join(cacheRoot, "zz")
	there := func(name string) bool { _, err := os.Lstat(filepath.Join(cacheRoot, name)); return err == nil }
	fresh := func() {
		t.Helper()
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	p := &Podman{info: map[string]ctrInfo{"a": {cache: dir}, "other": {cache: "x"}}, cacheUse: map[string]string{"a": "zz", "b": "zz", "other": "yy"}}
	retire := func(want bool) {
		t.Helper()
		p.mu.Lock()
		defer p.mu.Unlock()
		if ok, err := p.retireLocked("zz"); ok != want || err != nil {
			t.Fatal(ok, err)
		}
	}
	leave := func(id string) { p.mu.Lock(); p.leaveCacheLocked(id); delete(p.info, id); p.mu.Unlock() }
	fresh()
	retire(false) // b is about to mount it
	if !there("zz") {
		t.Fatal("moved away from under a new task")
	}
	p.info["b"] = ctrInfo{cache: dir}
	retire(true)
	if there("zz") || !there("zz.old") || p.info["a"].cache != dir+".old" || p.cacheUse["b"] != "zz.old" || p.cacheUse["other"] != "yy" {
		t.Fatal(p.info, p.cacheUse)
	}
	fresh()
	p.info["c"], p.cacheUse["c"] = ctrInfo{cache: dir}, "zz"
	retire(false) // one at a time
	leave("a")
	time.Sleep(200 * time.Millisecond)
	if !there("zz.old") {
		t.Fatal("deleted while b had it")
	}
	leave("b")
	for i := 0; there("zz.old"); i++ {
		if i > 100 {
			t.Fatal("still there after its last task")
		}
		time.Sleep(50 * time.Millisecond)
	}
	leave("c")
	if !there("zz") {
		t.Fatal("the cache in use went with its last task")
	}
	retire(true) // nobody has it: straight away
	for i := 0; there("zz.old"); i++ {
		if i > 100 {
			t.Fatal("still there")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A small guest cache at 82% has only 552 MB left for the next install.
// The old box must keep its mount while the new box gets an empty one.
func TestCacheHeadroomForNextBox(t *testing.T) {
	p, _, _, _ := cachesOnPaper(t)
	p.Cfg = &Config{Class: "guest", DiskGB: 38}
	k := key("a")
	dir := p.CacheDir(k)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	p.cacheUse["first"], p.info["first"] = k, ctrInfo{cache: dir}
	xfs.usage = func(string) (int, int) { return 3072, 2520 }
	var note string
	s := BoxSpec{ID: "second", CacheKey: k, UIDBase: os.Getuid() - box.UID, cacheNote: &note}
	if err := os.WriteFile(cacheGuardOff, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := p.cache(s); err != nil || got != dir || p.cacheUse["first"] != k || note != "" {
		t.Fatal("switch off", got, err, p.cacheUse, note)
	}
	delete(p.cacheUse, s.ID)
	if err := os.Remove(cacheGuardOff); err != nil {
		t.Fatal(err)
	}
	if got, err := p.cache(s); err != nil || got != dir || p.cacheUse["first"] != k+".old" || p.info["first"].cache != dir+".old" || !strings.Contains(note, "new shared cache") {
		t.Fatal(got, err, p.cacheUse)
	}
}

// Neither generation can go. Even --fresh-cache must be able to start empty.
func TestCacheFullWithTwoGenerations(t *testing.T) {
	p, used, _, _ := cachesOnPaper(t)
	k := key("a")
	for id, name := range map[string]string{"first": k + ".old", "second": k} {
		dir := p.CacheDir(name)
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		p.cacheUse[id], p.info[id] = name, ctrInfo{cache: dir}
		used[name] = p.Cfg.ProjectCacheGB()
	}
	before := maps.Clone(p.cacheUse)
	var note string
	s := BoxSpec{ID: "third", CacheKey: k, UIDBase: os.Getuid() - box.UID, cacheNote: &note}
	for _, fresh := range []bool{false, true} {
		note = ""
		s.FreshCache = fresh
		if dir, err := p.cache(s); dir != "" || err != nil || !maps.Equal(before, p.cacheUse) || !strings.Contains(note, "empty cache") {
			t.Fatal(dir, err, p.cacheUse, note)
		}
	}
	// A healthy cache must still honour an explicit request to throw it away.
	used[k] = 0
	note = ""
	if _, err := p.cache(s); err == nil || note != "" {
		t.Fatal("ignored --fresh-cache", err, note)
	}
	s.FreshCache = false
	if got, err := p.cache(s); err != nil || got != p.CacheDir(k) || note != "" {
		t.Fatal("warm cache", got, err, note)
	}
}

// Five consecutive boxes need the same 2100 MB of packages. A new
// generation costs a download, as does a private cache on every box.
func TestCacheHeadroomCooldown(t *testing.T) {
	p, _, proj, _ := cachesOnPaper(t)
	p.Cfg = &Config{Class: "guest", DiskGB: 38}
	k := key("a")
	dir := p.CacheDir(k)
	s := BoxSpec{ID: "box", CacheKey: k, UIDBase: os.Getuid() - box.UID}
	used := 2100
	xfs.usage = func(string) (int, int) { return p.Cfg.ProjectCacheGB() << 10, used }
	enter := func() bool {
		t.Helper()
		before, _ := os.Stat(dir)
		var note string
		s.cacheNote = &note
		got, err := p.cache(s)
		if err != nil || got != dir {
			t.Fatalf("want shared cache, got %q: %v", got, err)
		}
		after, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		changed := before != nil && !os.SameFile(before, after)
		if before == nil || changed {
			// The quota follows the rename from .new on XFS.
			proj[k] = proj[k+".new"]
		}
		if changed != (note != "") {
			t.Fatalf("changed=%v note=%q", changed, note)
		}
		p.mu.Lock()
		p.leaveCacheLocked(s.ID)
		p.mu.Unlock()
		for i := 0; ; i++ {
			if _, err := os.Lstat(dir + ".old"); os.IsNotExist(err) {
				break
			}
			if i == 200 {
				t.Fatal("old cache still there")
			}
			time.Sleep(10 * time.Millisecond)
		}
		return changed
	}
	changes := 0
	for range 5 {
		if enter() {
			changes++
		}
	}
	if changes != 1 {
		t.Fatalf("five boxes: %d replacements, %d MB fetched", changes, (1+changes)*used)
	}
	age := func(d time.Duration) {
		t.Helper()
		at := time.Now().Add(-d)
		if err := os.Chtimes(filepath.Join(cacheRoot, ".headroom", k), at, at); err != nil {
			t.Fatal(err)
		}
	}
	age(6*time.Hour - time.Minute)
	if enter() {
		t.Fatal("refreshed too early")
	}
	age(6 * time.Hour)
	if !enter() || enter() {
		t.Fatal("expected one refresh after six hours")
	}
	used = 2612 // above 85%: never wait for the cooldown
	if !enter() {
		t.Fatal("kept a full cache")
	}
}
