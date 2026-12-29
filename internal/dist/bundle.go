//go:build bundle

// Package dist carries the server builds of berth inside the CLI, so that one file is
// enough to set up a server.
package dist

import (
	"bytes"
	"compress/gzip"
	"embed"
	"fmt"
	"io"
)

//go:embed bin/*.gz
var files embed.FS

func Linux(arch string) ([]byte, error) {
	b, err := files.ReadFile("bin/berth-linux-" + arch + ".gz")
	if err != nil {
		return nil, fmt.Errorf("this berth has no server build for %s", arch)
	}
	r, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(r)
}
