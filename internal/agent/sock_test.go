package agent

import (
	"net"
	"os"
	"testing"
)

// Unix socket paths are short on macOS, so t.TempDir does not do.
func tempSock(t *testing.T) (string, error) {
	d, err := os.MkdirTemp("/tmp", "berth")
	if err != nil {
		return "", err
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d + "/s", nil
}

func listenUnix(t *testing.T, p string) net.Listener {
	l, err := net.Listen("unix", p)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
