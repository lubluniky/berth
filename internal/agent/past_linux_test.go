package agent

import (
	"fmt"
	"testing"
)

func TestPastGrowth(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(14000, 512)
	previous(a, "build 1", 200, 5)
	b, cg := memoryBox(t, a, "growing", 1024)
	for i := range 4 {
		takePast(t, a, pastRequest(fmt.Sprint(i), 5200))
	}
	// 21824 MB of full orders, 3072 MB of individual bookings. The
	// shared savings limit leaves 1113 MB for growth, not zero.
	if room := a.roomForGrowthLocked(b, cg); room != 1113 {
		t.Fatalf("room for growth: %d MB", room)
	}
	pressureMB(t, cg, 1000, 0, 0)
	adjustMemory(a, b, cg)
	limits(t, cg, 1280, 1241)
	h.has(1536+100, 512)
	if room := a.roomForGrowthLocked(b, cg); room != 100 {
		t.Fatalf("physical margin: %d MB", room)
	}
}

// The first grant must convert the whole process and file allowance
// before lending a single byte. It also consumes ceiling headroom.
func TestPastGrowthBounds(t *testing.T) {
	a, h, _ := setup(t, newRT())
	h.has(14000, 512)
	b, cg := memoryBox(t, a, "growing", 2048)
	b.State, b.pastMB = "running", 512
	b.cur = &execState{pastMB: 512}
	b.spec.DiskGB, b.spec.InMemory = 1, true
	other, _ := memoryBox(t, a, "other", 13000)
	if room := a.roomForGrowthLocked(b, cg); room != 184 {
		t.Fatalf("failed to book the entire new limit: %d MB", room)
	}
	other.spec.MemMB = 1250
	other.spec.DiskGB, other.spec.InMemory = 8, true
	for i, gb := range []int{8, 7, 6} {
		box, _ := memoryBox(t, a, fmt.Sprint(i), 1000)
		box.spec.DiskGB, box.spec.InMemory = gb, true
	}
	// Sum of ceilings = 40858, ordinary after conversion = 15802.
	if room := a.roomForGrowthLocked(b, cg); room != 582 {
		t.Fatalf("an ordinary grant should still fit: %d MB", room)
	}
	other.spec.MemMB = 1950
	other.pastMB, other.State = 512, "creating"
	if room := a.roomForGrowthLocked(b, cg); room != 0 {
		t.Fatalf("discounted loan above the ceiling: %d MB", room)
	}
}
