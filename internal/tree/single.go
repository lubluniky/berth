package tree

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"time"
)

// ScanAll looks for secrets in a whole text the way Snapshot does in a file.
func ScanAll(r io.Reader) (what string, found bool, err error) {
	s := &scanner{}
	_, err = io.Copy(s, r)
	return s.what, s.found, err
}

// Single packs one file that exists only in memory, readable by its owner alone.
func Single(name string, b []byte) ([]byte, error) {
	var out bytes.Buffer
	gz, _ := gzip.NewWriterLevel(&out, gzip.BestSpeed)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o600, Size: int64(len(b)), ModTime: time.Now().Truncate(time.Second), Format: tar.FormatPAX}); err != nil {
		return nil, err
	}
	if _, err := tw.Write(b); err != nil {
		return nil, err
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}
