package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDeviceLaunch(t *testing.T) {
	for _, verb := range []string{"run", "exec", "inspect", "rm"} {
		args := podmanCmd(context.Background(), verb).Args
		i := slices.Index(args, "--conmon")
		if verb == "run" || verb == "exec" {
			if i < 0 || i+2 >= len(args) || args[i+1] != ConmonPath || args[i+2] != verb {
				t.Fatalf("no private devices: %v", args)
			}
		} else if i >= 0 {
			t.Fatalf("unexpected wrapper: %v", args)
		}
	}
}

func TestDeviceUIDs(t *testing.T) {
	end := uint32(uidFirst + (maxProjects+2000)*uidRange)
	for _, u := range []uint32{0, 1000, uidFirst - 1, end, ^uint32(0)} {
		if taskUID(u) {
			t.Errorf("foreign uid %d", u)
		}
	}
	for _, u := range []uint32{uidFirst, uidFirst + 1000, uidFirst + maxProjects*uidRange, end - 1} {
		if !taskUID(u) {
			t.Errorf("task uid %d", u)
		}
	}
}

type deviceTestHost struct {
	*fakeHost
	fault error
}

func (h *deviceTestHost) Devices() error { return h.fault }

func TestDeviceAdmission(t *testing.T) {
	a, h, _ := setup(t, newRT())
	host := &deviceTestHost{fakeHost: h}
	a.Host = host
	b, f := a.Reserve("desk", req("a", 1, 1024))
	if f != nil {
		t.Fatal(f)
	}
	ready(t, a, b.ID)
	host.fault = errors.New("/dev/full: wrong device")
	if _, f := a.Reserve("desk", req("b", 1, 1024)); f == nil {
		t.Fatal("accepted a task")
	}
	a.Tick()
	s := a.Status()
	if s.Machine.State != "pressured" || !strings.Contains(s.Machine.Error, "/dev/full") || s.Machine.Free.CPU != 0 {
		t.Fatalf("status: %+v", s.Machine)
	}
	ready(t, a, b.ID)
}

func TestDeviceWrongType(t *testing.T) {
	dir := t.TempDir()
	for _, d := range hostDevices {
		p := filepath.Join(dir, d.name)
		if err := os.WriteFile(p, nil, 0666); err != nil {
			t.Fatal(err)
		}
		if err := d.check(p); err == nil {
			t.Errorf("%s accepted a regular file", p)
		}
	}
	if err := checkDevices(dir); err == nil {
		t.Fatal("accepted regular files")
	}
}

// On a disposable Linux VM run this as root. All mutations are confined
// to synthetic nodes in the test directory, never the system's devices.
func TestDeviceFixtures(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root and mknod")
	}
	dir := t.TempDir()
	for _, d := range hostDevices {
		p := filepath.Join(dir, d.name)
		if err := syscall.Mknod(p, syscall.S_IFCHR|0666, int(d.number)); err != nil {
			if errors.Is(err, syscall.EPERM) {
				t.Skip("requires mknod")
			}
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0666); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(p, 1234, 1234); err != nil {
			t.Fatal(err)
		}
		if err := d.check(p); err == nil {
			t.Fatalf("%s accepted foreign owner", p)
		}
		var st syscall.Stat_t
		if err := syscall.Stat(p, &st); err != nil || st.Uid != 1234 {
			t.Fatalf("foreign owner changed: %v", err)
		}
		if err := os.Chown(p, 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0644); err != nil {
			t.Fatal(err)
		}
		if err := d.check(p); err == nil {
			t.Fatalf("%s accepted wrong mode", p)
		}
		if err := os.Chmod(p, 0666); err != nil {
			t.Fatal(err)
		}
		wrong := d
		wrong.number++
		if err := wrong.check(p); err == nil {
			t.Fatalf("%s accepted wrong number", p)
		}
	}
	p := filepath.Join(dir, "null")
	if err := os.Chmod(p, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(p, uidFirst, uidFirst); err != nil {
		t.Fatal(err)
	}
	if err := checkDevices(dir); err != nil {
		t.Fatal(err)
	}
	g := &deviceGuard{}
	g.watch(p)
	if err := os.Chown(p, uidFirst+1000, uidFirst+1000); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for {
		var st syscall.Stat_t
		if err := syscall.Stat(p, &st); err != nil {
			t.Fatal(err)
		}
		if st.Uid == 0 && st.Gid == 0 && st.Mode&07777 == 0666 {
			t.Logf("inotify repair in %s", time.Since(start))
			break
		}
		if time.Since(start) > time.Second {
			t.Fatal("no inotify repair")
		}
		time.Sleep(time.Millisecond)
	}
}
