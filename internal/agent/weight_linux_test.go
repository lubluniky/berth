package agent

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWeightMove(t *testing.T) {
	dir := t.TempDir()
	p := new(Podman)
	seat := newSeat(dir, []int{0, 1})
	p.seats.Store("box", seat)
	weight := filepath.Join(dir, "cpu.weight")
	write := func(file, value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, file), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(file, want string) {
		t.Helper()
		if b, err := os.ReadFile(filepath.Join(dir, file)); err != nil || string(b) != want {
			t.Errorf("%s = %q, want %s, err %v", file, b, want, err)
		}
	}
	for _, f := range []string{"cpu.weight", "cpu.max", "cpuset.cpus"} {
		write(f, "")
	}
	if err := p.SetWeight("box", 150); err != nil {
		t.Fatal(err)
	}
	write("cpuset.cpus.effective", "1")
	if err := p.SetCores("box", []int{1}); err != nil {
		t.Fatal(err)
	}
	check("cpu.weight", "150")
	// A move with the same intended weight need not write the scope.
	// Simulate a reset so a redundant write would be visible.
	write("cpu.weight", "100")
	if err := p.SetCores("box", []int{1}); err != nil {
		t.Fatal(err)
	}
	check("cpu.weight", "100")
	p.reweigh("box")
	check("cpu.weight", "150")
	// A successful write that doesn't stick, as on daemon-reload.
	loseWeight := func() {
		t.Helper()
		if err := os.Remove(weight); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/dev/null", weight); err != nil {
			t.Fatal(err)
		}
	}
	repair := func(want string) {
		t.Helper()
		if err := os.Remove(weight); err != nil {
			t.Fatal(err)
		}
		write("cpu.weight", "100")
		p.reweigh("box")
		check("cpu.weight", want)
	}
	loseWeight()
	if err := p.SetWeight("box", 120); err == nil {
		t.Error("confirmed a lost weight")
	}
	write("cpu.max", asideQuota)
	write("cpuset.cpus.effective", "0")
	if err := p.SetCores("box", []int{0}); err != nil {
		t.Errorf("weight failure broke the move: %v", err)
	}
	check("cpuset.cpus", "0")
	check("cpu.max", noQuota)
	repair("150")
	loseWeight()
	// If a weight reset also races with parking, the next heartbeat
	// must repair the new intended weight rather than the old one.
	write("cpuset.cpus.effective", seat.all)
	if err := p.SetCores("box", nil); err != nil {
		t.Fatal(err)
	}
	check("cpuset.cpus", seat.all)
	repair("1")
	write("cpuset.cpus.effective", "0")
	if err := p.SetCores("box", []int{0}); err != nil {
		t.Fatal(err)
	}
	check("cpu.weight", "100")
	if err := p.SetCores("box", []int{1}); err == nil {
		t.Error("confirmed a lost CPU")
	}
	write("cpuset.cpus.effective", seat.all)
	if err := p.SetCores("box", nil); err != nil {
		t.Fatal(err)
	}
	check("cpuset.cpus", seat.all)
	check("cpu.weight", "1")
	check("cpu.max", asideQuota)
	write("cpuset.cpus.effective", "0")
	if err := p.SetCores("box", []int{0}); err != nil {
		t.Fatal(err)
	}
	check("cpu.weight", "100")
}
