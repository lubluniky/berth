package agent

import (
	"errors"
	"io"
	"os"
	"syscall"
)

type kmsg struct {
	f   *os.File
	raw syscall.RawConn
	fd  int
	buf [8 << 10]byte // a record is never longer
}

func openKernelLog() (kernelLog, error) {
	f, err := os.OpenFile("/dev/kmsg", os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	k := &kmsg{f: f}
	_, err = f.Seek(0, io.SeekEnd)
	if err == nil {
		k.raw, err = f.SyscallConn()
	}
	if err == nil {
		err = k.raw.Control(func(fd uintptr) { k.fd = int(fd) })
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return k, nil
}

func (k *kmsg) next() []byte {
	for {
		n, err := syscall.Read(k.fd, k.buf[:])
		switch {
		case errors.Is(err, syscall.EINTR), errors.Is(err, syscall.EPIPE): // EPIPE: the log ran over, go on with what is left
		case err != nil || n <= 0:
			return nil
		default:
			return k.buf[:n]
		}
	}
}

// follow sleeps in the runtime's poller: a quiet log costs nothing.
func (k *kmsg) follow(f func()) { _ = k.raw.Read(func(uintptr) bool { f(); return false }) }

func (k *kmsg) close() { k.f.Close() }
