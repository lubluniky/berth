package agent

import (
	"fmt"
	"os"
	"runtime"
	"syscall"
)

// Keep a stable executable for Podman's exit command. The installed berth and
// the agent PID can both change while a container is alive, including rollback.
const ConmonPath = RunDir + "/conmon"
const privateDev = RunDir + "/private-dev"

func installConmon() error {
	if err := os.MkdirAll(privateDev, 0700); err != nil {
		return err
	}
	bin, err := os.ReadFile("/proc/self/exe")
	if err != nil {
		return err
	}
	_, err = WriteFileAtomic(ConmonPath, bin, 0755)
	return err
}

// Conmon replaces itself, preserving PID, sync pipes, arguments and environment.
// conmon 2.1.10 opens /dev/null for absent streams. crun 1.14.1 changes
// their owner before entering the user namespace (maybe_chown_std_streams).
// The same node may also be bind-mounted in the container.
func Conmon() error {
	const real = "/usr/bin/conmon"
	args := append([]string{real}, os.Args[1:]...)
	if len(args) == 2 && args[1] == "--version" {
		return syscall.Exec(real, args, os.Environ())
	}
	runtime.LockOSThread()
	if err := syscall.Unshare(syscall.CLONE_NEWNS); err != nil {
		return fmt.Errorf("private mounts: %w", err)
	}
	if err := syscall.Mount("", "/", "", syscall.MS_REC|syscall.MS_SLAVE, ""); err != nil {
		return fmt.Errorf("mount propagation: %w", err)
	}
	// Nothing is written to the host, even on SIGKILL. A fresh tmpfs also
	// avoids inheriting nodev from /run. Bind mounts pin just the nodes.
	if err := syscall.Mount("tmpfs", privateDev, "tmpfs", syscall.MS_NOSUID|syscall.MS_NOEXEC, "mode=0700,size=64k"); err != nil {
		return fmt.Errorf("device staging: %w", err)
	}
	oldMask := syscall.Umask(0)
	for _, d := range hostDevices {
		if d.name == "ptmx" { // provided by the container's own devpts
			continue
		}
		src := privateDev + "/" + d.name
		if err := syscall.Mknod(src, syscall.S_IFCHR|0666, int(d.number)); err != nil {
			return fmt.Errorf("create %s: %w", src, err)
		}
		if err := syscall.Mount(src, "/dev/"+d.name, "", syscall.MS_BIND, ""); err != nil {
			return fmt.Errorf("private /dev/%s: %w", d.name, err)
		}
	}
	syscall.Umask(oldMask)
	if err := syscall.Unmount(privateDev, syscall.MNT_DETACH); err != nil {
		return err
	}
	return syscall.Exec(real, args, os.Environ())
}
