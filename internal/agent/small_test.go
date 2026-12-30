package agent

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

// What a server gives by default, all tasks together and the largest one. The numbers of
// "before" are those of the version that kept back 2 GB everywhere: from 11 GB on they must
// stay, because another size is another unit, and then the agent cannot be replaced in place.
func TestMemoryBySize(t *testing.T) {
	for _, c := range []struct {
		class                       string
		total                       int
		before, mostBefore, mb, top int
	}{
		{"primary", 3910, 1862, 326, 2560, 1024}, // a real one of 4 GB
		{"primary", 4 << 10, 2048, 512, 2560, 1024},
		{"primary", 6 << 10, 4096, 2560, 4096, 2560},
		{"primary", 8 << 10, 6144, 4608, 6144, 4608},
		{"primary", 11 << 10, 9216, 7527, 9216, 7527},
		{"primary", 48 << 10, 45056, 37685, 45056, 37685},
		{"primary", 94 << 10, 88235, 73799, 88235, 73799},
		{"primary", 251 << 10, 235606, 197053, 235606, 197053},
		{"guest", 3910, 977, 977, 977, 977}, // refused, see below
		{"guest", 4 << 10, 1024, 1024, 1024, 1024},
		{"guest", 8 << 10, 2048, 2048, 2048, 2048},
		{"guest", 11 << 10, 2816, 2816, 2816, 2816},
		{"guest", 48 << 10, 12288, 12288, 12288, 12288},
		{"guest", 94 << 10, 24064, 24064, 24064, 24064},
		{"guest", 251 << 10, 64256, 64256, 64256, 64256},
	} {
		if c.total >= 11<<10 && (c.mb != c.before || c.top != c.mostBefore) {
			t.Fatalf("%s with %d MB: the table itself wants a change", c.class, c.total)
		}
		mb := memoryFor(c.class, c.total)
		cfg := &Config{Class: c.class, MemMB: mb}
		h := &fakeHost{}
		h.has(c.total, floorMB(c.class, c.total))
		a := &Agent{Cfg: cfg, Host: h}
		if top := a.mostMB(); mb != c.mb || top != c.top {
			t.Errorf("%s with %d MB: %d MB for tasks and %d for one, not %d and %d", c.class, c.total, mb, top, c.mb, c.top)
		}
	}
	// Every size, against the formulas of before.
	last := 0
	for total := 1 << 10; total <= 1<<20; total++ {
		mb := memoryFor("primary", total)
		if total >= 4608 && mb != total-max(2048, total/12) || memoryFor("guest", total) != total/4 {
			t.Fatalf("another default with %d MB: %d", total, mb)
		}
		if mb < last {
			t.Fatalf("%d MB of memory give %d MB, one less gives %d", total, mb, last)
		}
		last = mb
		if floorMB("primary", total) != max(512, total/20) || floorMB("guest", total) != max(512, total/20*3) {
			t.Fatalf("another floor with %d MB", total)
		}
	}
}

// The refusal names a size whenever there is one, and that size passes.
func TestMemoryAdvice(t *testing.T) {
	size := regexp.MustCompile(`With --mem (\d+)([mg]) a task gets up to (\d+) MB`)
	advice := func(err error) (mb, top int) {
		m := size.FindStringSubmatch(err.Error())
		if m == nil {
			return 0, 0
		}
		mb, _ = strconv.Atoi(m[1])
		if m[2] == "g" {
			mb <<= 10
		}
		top, _ = strconv.Atoi(m[3])
		return mb, top
	}
	for _, c := range []struct {
		class          string
		mb, total      int
		ok             bool
		adviceMB, most int
	}{
		{"primary", 2560, 3910, true, 0, 0},
		{"primary", 1862, 3910, false, 2560, 1024}, // left by the version before
		{"primary", 2047, 3910, false, 2560, 1024},
		{"primary", 2048, 3910, true, 0, 0},
		{"primary", 3398, 3910, true, 0, 0}, // 512 are left
		{"primary", 3399, 3910, false, 2560, 1024},
		{"primary", 1500, 2559, false, 0, 0}, // no size helps
		{"primary", 1919, 2560, false, 2048, 512},
		{"primary", 2025, 2700, false, 2048, 512},
		{"primary", 2048, 48 << 10, false, 45056, 37685},
		{"primary", 1024, 1143902, false, 1 << 20, 1<<20 - 3*57195}, // over a million MB
		{"primary", 2 << 20, 2 << 20, false, 1877 << 10, 1877<<10 - 3*104857},
		{"guest", 977, 3910, false, 1024, 1024},
		{"guest", 1024, 3910, true, 0, 0},
		{"guest", 3398, 3910, true, 0, 0},
		{"guest", 3399, 3910, false, 1024, 1024},
		{"guest", 1024, 48 << 10, true, 0, 0},
		{"guest", 384, 1536, false, 1024, 1024},
		{"guest", 383, 1535, false, 0, 0},
	} {
		err := checkMemory(c.class, c.mb, c.total)
		if (err == nil) != c.ok {
			t.Errorf("%s, %d of %d MB: %v", c.class, c.mb, c.total, err)
		}
		if err == nil {
			continue
		}
		if mb, top := advice(err); mb != c.adviceMB || top != c.most {
			t.Errorf("%s, %d of %d MB: want %d and %d in: %v", c.class, c.mb, c.total, c.adviceMB, c.most, err)
		}
	}
	for total := 1; total <= 2<<20; total += 1 + total/4000 {
		for _, class := range []string{"primary", "guest"} {
			least := 1024
			if class == "primary" {
				least = 3*floorMB(class, total) + probeMB
			}
			for _, mb := range []int{1, total} { // too little, too much
				err := checkMemory(class, mb, total)
				if err == nil {
					t.Fatalf("%s: %d of %d MB pass", class, mb, total)
				}
				n, _ := advice(err)
				if (n != 0) != (least <= total-512) {
					t.Fatalf("%s, %d of %d MB: %v", class, mb, total, err)
				}
				if n != 0 && checkMemory(class, n, total) != nil {
					t.Fatalf("%s with %d MB: the advice of %d MB does not pass", class, total, n)
				}
			}
		}
	}
	for _, class := range []string{"primary", "guest"} {
		if err := checkMemory(class, 2560, 0); err == nil || !strings.Contains(err.Error(), "/proc/meminfo") {
			t.Errorf("%s, memory not known: %v", class, err)
		}
	}
}

// Files in memory are booked at a quarter. On a small server that setup gave more than before,
// three boxes would hold more than it has: there they go to the disk unless a task asks.
func TestSmallServerPutsFilesOnDisk(t *testing.T) {
	for total := 1 << 10; total <= 1<<19; total++ {
		if raised := memoryFor("primary", total) > total-max(2048, total/12); smallServer(total) != raised || raised != (total < 4608) {
			t.Fatalf("%d MB: small %v, raised %v", total, smallServer(total), raised)
		}
	}
	for _, c := range []struct {
		first       bool
		files, want string
	}{
		{true, "", api.FilesDisk},
		{true, api.FilesAuto, api.FilesDisk},
		{true, api.FilesMemory, api.FilesMemory},
		{false, api.FilesAuto, api.FilesMemory}, // set up before, with a size of its own
	} {
		a, h, _ := setup(t, newRT())
		a.Cfg.MemMB, a.Cfg.DiskFirst = 2560, c.first
		h.has(3072, 512)
		if got := a.Status().Machine.Free.DiskFirst; got != c.first {
			t.Errorf("the client hears disk first: %v", got)
		}
		for i := range 3 {
			r := req(strconv.Itoa(i), 1, 512)
			r.DiskGB, r.Files = 1, c.files
			b, f := a.Reserve("desk", r)
			if f != nil {
				t.Fatalf("%+v: %v", c, f)
			}
			if b.Files != c.want {
				t.Errorf("%+v: files in %s", c, b.Files)
			}
		}
	}
}
