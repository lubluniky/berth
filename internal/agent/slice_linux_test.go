package agent

import (
	"slices"
	"strings"
	"testing"
)

// An image can bring the node of a disk. Only the slice keeps tasks from opening it.
func TestTheSliceOfTheTasksClosesDevices(t *testing.T) {
	open := []string{"DeviceAllow=char-pts rw", "DeviceAllow=/dev/tty rw", "DeviceAllow=/dev/ptmx rw"}
	for _, class := range []string{"primary", "guest"} {
		_, slice, _ := strings.Cut(sliceUnit(&Config{Class: class, CPU: 4, MemMB: 8192}), "[Slice]\n")
		lines := strings.Split(slice, "\n")
		if !slices.Contains(lines, "DevicePolicy=closed") {
			t.Errorf("%s: tasks open whatever node they find:\n%s", class, slice)
		}
		for _, l := range lines {
			if strings.HasPrefix(l, "DeviceAllow=") && !slices.Contains(open, l) {
				t.Errorf("%s: %s", class, l)
			}
		}
		for _, l := range open {
			if !slices.Contains(lines, l) {
				t.Errorf("%s: no terminals for tasks: %s is missing", class, l)
			}
		}
	}
}
