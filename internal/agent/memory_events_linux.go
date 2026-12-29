package agent

import (
	"encoding/binary"
	"os"
	"syscall"
)

// All boxes share an inotify instance. Only the reader sends on the
// buffered channels. A wakeup is enough since the counters are cumulative.
type memoryEvents struct {
	file  *os.File
	fd    int
	boxes map[int]chan struct{}
}

func (a *Agent) listenLocked(path string) (<-chan struct{}, func(), error) {
	m := a.notifications
	if m == nil {
		fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
		if err != nil {
			return nil, nil, err
		}
		m = &memoryEvents{file: os.NewFile(uintptr(fd), "memory.events"), fd: fd, boxes: make(map[int]chan struct{})}
	}
	wd, err := syscall.InotifyAddWatch(m.fd, path, syscall.IN_MODIFY)
	if err != nil {
		if len(m.boxes) == 0 {
			m.file.Close()
		}
		return nil, nil, err
	}
	wake := make(chan struct{}, 1)
	m.boxes[wd] = wake
	if a.notifications == nil {
		a.notifications = m
		go a.readEvents(m)
	}
	stop := func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.notifications != m {
			return
		}
		delete(m.boxes, wd)
		_, _ = syscall.InotifyRmWatch(m.fd, uint32(wd))
		if len(m.boxes) == 0 {
			a.notifications = nil
			m.file.Close()
		}
	}
	return wake, stop, nil
}

func (a *Agent) readEvents(m *memoryEvents) {
	buf := make([]byte, 4096)
	notify := func(ch chan struct{}) {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	for {
		n, err := m.file.Read(buf)
		a.mu.Lock()
		if a.notifications != m {
			a.mu.Unlock()
			return
		}
		if err != nil {
			a.notifications = nil
			m.file.Close()
			for _, ch := range m.boxes {
				if ch != nil {
					close(ch)
				}
			}
			a.mu.Unlock()
			return
		}
		for i := 0; i+syscall.SizeofInotifyEvent <= n; {
			wd := int(int32(binary.NativeEndian.Uint32(buf[i:])))
			mask := binary.NativeEndian.Uint32(buf[i+4:])
			i += syscall.SizeofInotifyEvent + int(binary.NativeEndian.Uint32(buf[i+12:]))
			if mask&syscall.IN_Q_OVERFLOW != 0 {
				for _, ch := range m.boxes {
					notify(ch)
				}
			} else if ch := m.boxes[wd]; ch != nil {
				if mask&syscall.IN_IGNORED != 0 {
					close(ch)
					m.boxes[wd] = nil
				} else {
					notify(ch)
				}
			}
		}
		a.mu.Unlock()
	}
}
