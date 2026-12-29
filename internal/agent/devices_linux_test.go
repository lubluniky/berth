package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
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
		if d.name != "null" { // TestNullOwner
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

func TestRestoresInTheLog(t *testing.T) {
	var c perMinute
	now, said, all := time.Now(), 0, 0
	for i := range 1000 { // ten a second
		if n := c.add(now.Add(time.Duration(i) * 100 * time.Millisecond)); n > 0 {
			said, all = said+1, all+n
		}
	}
	if said != 2 || all != 601 { // the first at once, the other 600 a minute later
		t.Errorf("%d lines about %d", said, all)
	}
	if n := c.add(now.Add(time.Hour)); n != 400 {
		t.Errorf("%d and not the 399 before and this one", n)
	}
}

// Somebody on the server changed whose /dev/null is, as nginx does when it opens its logs again: that
// alone is undone. Whatever else differs stays as it is, and the server takes no tasks. Root, as above.
func TestNullOwner(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root and mknod")
	}
	null := hostDevices[0]
	look := func(p string) (st syscall.Stat_t) {
		t.Helper()
		if err := syscall.Lstat(p, &st); err != nil {
			t.Fatal(err)
		}
		return st
	}
	for _, c := range []struct {
		name     string
		kind     uint32
		number   int
		uid, gid int
		mode     uint32
		ok       bool
	}{
		{"nginx", syscall.S_IFCHR, 0x103, 33, 0, 0666, true},
		{"owner and group", syscall.S_IFCHR, 0x103, 33, 33, 0666, true},
		{"group", syscall.S_IFCHR, 0x103, 0, 33, 0666, true},
		{"mode too", syscall.S_IFCHR, 0x103, 33, 0, 0644, false},
		{"setuid too", syscall.S_IFCHR, 0x103, 33, 0, 04666, false},
		{"mode alone", syscall.S_IFCHR, 0x103, 0, 0, 0600, false},
		{"another device", syscall.S_IFCHR, 0x105, 33, 0, 0666, false},
		{"block device", syscall.S_IFBLK, 0x103, 33, 0, 0666, false},
		{"file", syscall.S_IFREG, 0, 33, 0, 0666, false},
		{"pipe", syscall.S_IFIFO, 0, 33, 0, 0666, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "null")
			if err := syscall.Mknod(p, c.kind|0600, c.number); errors.Is(err, syscall.EPERM) {
				t.Skip("requires mknod")
			} else if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(syscall.Chown(p, c.uid, c.gid), syscall.Chmod(p, c.mode)); err != nil {
				t.Fatal(err)
			}
			before := look(p)
			err, after := null.check(p), look(p)
			if c.ok {
				if err != nil || after.Uid != 0 || after.Gid != 0 || after.Mode != syscall.S_IFCHR|0666 {
					t.Fatalf("not given back: %v, %d:%d %#o", err, after.Uid, after.Gid, after.Mode)
				}
				return
			}
			// Also by whoever comes past the first look: what is there may change in between.
			if err == nil || restoreNull(p) != nil {
				t.Error("accepted")
			}
			if after = look(p); after.Uid != before.Uid || after.Gid != before.Gid || after.Mode != before.Mode {
				t.Errorf("changed: %d:%d %#o", after.Uid, after.Gid, after.Mode)
			}
		})
	}
	t.Run("link", func(t *testing.T) {
		dir := t.TempDir()
		real, p := filepath.Join(dir, "real"), filepath.Join(dir, "null")
		if err := syscall.Mknod(real, syscall.S_IFCHR|0600, 0x103); errors.Is(err, syscall.EPERM) {
			t.Skip("requires mknod")
		} else if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(os.Chown(real, 33, 0), os.Chmod(real, 0666), os.Symlink(real, p), os.Lchown(p, 33, 0)); err != nil {
			t.Fatal(err)
		}
		if null.check(p) == nil || restoreNull(p) != nil {
			t.Error("accepted")
		}
		if a, b := look(real), look(p); a.Uid != 33 || b.Uid != 33 {
			t.Errorf("went along the link: %d, the link %d", a.Uid, b.Uid)
		}
	})
	t.Run("a line about a task", func(t *testing.T) {
		var b bytes.Buffer
		log.SetOutput(&b)
		defer log.SetOutput(os.Stderr)
		restores, restoresFromTasks = perMinute{}, perMinute{}
		p := filepath.Join(t.TempDir(), "null")
		if err := syscall.Mknod(p, syscall.S_IFCHR|0600, 0x103); errors.Is(err, syscall.EPERM) {
			t.Skip("requires mknod")
		} else if err != nil {
			t.Fatal(err)
		}
		for _, uid := range []int{33, uidFirst} { // the task a moment after the service
			if err := errors.Join(os.Chmod(p, 0666), os.Chown(p, uid, uid), null.check(p)); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(b.String(), fmt.Sprintf(" from %d:%d ", uid, uid)) {
				t.Errorf("no line about %d: %s", uid, b.String())
			}
		}
	})
	t.Run("at once", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "null")
		if err := syscall.Mknod(p, syscall.S_IFCHR|0600, 0x103); errors.Is(err, syscall.EPERM) {
			t.Skip("requires mknod")
		} else if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0666); err != nil {
			t.Fatal(err)
		}
		g := &deviceGuard{}
		g.watch(p)
		for range 3 { // night after night
			if err := os.Chown(p, 33, -1); err != nil {
				t.Fatal(err)
			}
			for end := time.Now().Add(5 * time.Second); look(p).Uid != 0; time.Sleep(time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("not given back")
				}
			}
		}
	})
}
