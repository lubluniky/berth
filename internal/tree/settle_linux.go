package tree

import (
	"os"
	"syscall"
)

// settle waits until what was written to the files is on the disk, and takes them out of the
// memory of the server.
func settle(l []*os.File) {
	const wait, write = 1 | 4, 2 // SYNC_FILE_RANGE_WAIT_BEFORE and _AFTER, _WRITE
	for _, f := range l {
		_ = syscall.SyncFileRange(int(f.Fd()), 0, 0, write)
	}
	for _, f := range l {
		_ = syscall.SyncFileRange(int(f.Fd()), 0, 0, wait|write)
		forget(f)
	}
}

// forget takes a file that was read out of the memory of the server.
func forget(f *os.File) {
	const dontNeed = 4 // POSIX_FADV_DONTNEED
	_, _, _ = syscall.Syscall6(syscall.SYS_FADVISE64, f.Fd(), 0, 0, dontNeed, 0, 0)
}
