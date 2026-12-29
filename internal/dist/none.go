//go:build !bundle

package dist

import (
	"errors"
	"os"
	"runtime"
)

// Linux returns this very program when it is already the right build.
func Linux(arch string) ([]byte, error) {
	if runtime.GOOS == "linux" && runtime.GOARCH == arch {
		p, err := os.Executable()
		if err != nil {
			return nil, err
		}
		return os.ReadFile(p)
	}
	return nil, errors.New("this berth was built without the server part: use ./build.sh")
}
