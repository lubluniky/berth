// Package tree packs, checks and unpacks file trees.
package tree

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// archiveRoom is what an archive may hold beside the files themselves.
const archiveRoom = 1 << 30

type UnpackOptions struct {
	Symlinks bool // create symlinks; off when the archive comes from a task
	// LocalLinks leaves out symlinks that point outside the tree.
	LocalLinks bool
	// Accept, if set, names the only paths that may be written.
	Accept   func(name string) bool
	MaxBytes int64 // 0: no limit
	MaxFiles int
	Skipped  func(name, why string)
	Written  func(name string, size int64)
	// content, if set, writes a file instead of a plain copy.
	content func(name string, h *tar.Header, r io.Reader, f *os.File) error
}

// Unpack extracts a tar.gz into dir. os.Root keeps every path, including paths that go
// through symlinks made earlier in the same archive, inside dir.
func Unpack(r io.Reader, dir string, o UnpackOptions) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if o.MaxBytes > 0 { // headers and empty blocks take room too, and must end as well
		r = io.LimitReader(r, o.MaxBytes+archiveRoom)
	}
	gz, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("archive: %w", err)
	}
	src := io.Reader(gz)
	if o.MaxBytes > 0 {
		src = io.LimitReader(gz, o.MaxBytes+archiveRoom)
	}
	tr := tar.NewReader(src)
	var bytes int64
	var files int
	skip := func(n, why string) {
		if o.Skipped != nil {
			o.Skipped(n, why)
		}
	}
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			// Drain so that the sender never sees a broken pipe, but not forever.
			if n, err := io.Copy(io.Discard, io.LimitReader(gz, 1<<20)); err != nil || n == 1<<20 {
				return fmt.Errorf("archive: unexpected data after its end (%v)", err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("archive: %w", err)
		}
		name := path.Clean(h.Name)
		if name == "." {
			continue
		}
		if !filepath.IsLocal(name) || strings.ContainsRune(name, 0) {
			return fmt.Errorf("archive: unsafe path %q", h.Name)
		}
		if files++; o.MaxFiles > 0 && files > o.MaxFiles {
			return fmt.Errorf("archive: more than %d files", o.MaxFiles)
		}
		// What is left out counts too: a sparse file takes no disk and years to read.
		if h.Typeflag == tar.TypeReg {
			if bytes += h.Size; o.MaxBytes > 0 && (bytes > o.MaxBytes || bytes < 0) {
				return fmt.Errorf("archive: larger than %d MB", o.MaxBytes>>20)
			}
		}
		if o.Accept != nil && !o.Accept(name) {
			skip(name, "not asked for, or inside .git")
			continue
		}
		if o.Accept != nil && h.Typeflag == tar.TypeReg && strings.EqualFold(path.Base(name), "HEAD") {
			// This file makes any directory a repository, and git runs what the settings of
			// a repository say. A directory of that name does no harm.
			skip(name, "git could take its directory for a repository")
			continue
		}
		mode := fs.FileMode(h.Mode) & 0o777
		if d := path.Dir(name); d != "." {
			if err := mkdirAll(root, d, o.Symlinks); err != nil {
				return err
			}
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := mkdirAll(root, name, o.Symlinks); err != nil {
				return err
			}
		case tar.TypeReg:
			if fi, err := root.Lstat(name); err == nil && (!fi.IsDir() || o.Symlinks) {
				// Replace, never write through an existing link. In a box a directory may
				// have become a file since the last push.
				if err := root.RemoveAll(name); err != nil {
					return err
				}
			}
			f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode|0o600)
			if err != nil {
				return err
			}
			if o.content != nil {
				err = o.content(name, h, tr, f)
			} else {
				_, err = io.Copy(f, tr)
			}
			if e := f.Close(); err == nil {
				err = e
			}
			if err != nil {
				_ = root.Remove(name) // half a file under its real name would mislead
				return err
			}
			if !h.ModTime.IsZero() {
				_ = root.Chtimes(name, h.ModTime, h.ModTime)
			}
			if o.Written != nil {
				o.Written(name, h.Size)
			}
		case tar.TypeSymlink:
			if !o.Symlinks {
				skip(name, "symlink")
				continue
			}
			if o.LocalLinks && (path.IsAbs(h.Linkname) || !filepath.IsLocal(path.Join(path.Dir(name), h.Linkname))) {
				skip(name, "symlink that points outside the tree")
				continue
			}
			if err := root.RemoveAll(name); err != nil {
				return err
			}
			if err := root.Symlink(h.Linkname, name); err != nil {
				return err
			}
		default:
			skip(name, "not a regular file")
		}
	}
}

// mkdirAll makes a directory; with replace, a file in its way is removed first.
func mkdirAll(root *os.Root, dir string, replace bool) error {
	err := root.MkdirAll(dir, 0o755)
	if err == nil || !replace {
		return err
	}
	for i, c := range dir + "/" {
		if c != '/' {
			continue
		}
		if fi, e := root.Lstat(dir[:i]); e == nil && !fi.IsDir() {
			if fi.Mode()&fs.ModeSymlink != 0 {
				if t, e := root.Stat(dir[:i]); e == nil && t.IsDir() {
					continue
				}
			}
			if e := root.Remove(dir[:i]); e != nil {
				return e
			}
		}
	}
	return root.MkdirAll(dir, 0o755)
}

// Matches tells whether name is one of the asked paths or globs, or lies below one.
// Nothing ever goes into a .git directory: git would run what lies there.
func Matches(globs []string, name string) bool {
	parts := strings.Split(name, "/")
	for _, p := range parts {
		if strings.EqualFold(p, ".git") {
			return false
		}
	}
	for _, g := range globs {
		g = path.Clean(g)
		n := strings.Count(g, "/") + 1
		if g == "." || n <= len(parts) {
			if ok, _ := path.Match(g, strings.Join(parts[:min(n, len(parts))], "/")); ok || g == "." {
				return true
			}
		}
	}
	return false
}

// Pack writes the named paths under dir as tar.gz. A path may be a glob. Links are
// stored as links; the receiver drops them. Nothing outside dir is read, even through a
// link.
func Pack(w io.Writer, dir string, globs []string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	fsys := root.FS()
	gz, _ := gzip.NewWriterLevel(w, gzip.BestSpeed)
	tw := tar.NewWriter(gz)
	found := 0
	seen := map[string]bool{}
	for _, g := range globs {
		if !filepath.IsLocal(g) {
			return fmt.Errorf("path %q must be inside the work directory", g)
		}
		m, err := fs.Glob(fsys, path.Clean(g))
		if err != nil {
			return err
		}
		for _, p := range m {
			if fi, err := root.Lstat(p); err == nil && fi.Mode()&fs.ModeSymlink != 0 && !seen[p] {
				seen[p] = true // WalkDir would follow it
				found++
				if err := addFile(tw, root, p); err != nil {
					return err
				}
				continue
			}
			err := fs.WalkDir(fsys, p, func(p string, d fs.DirEntry, err error) error {
				if err != nil || seen[p] {
					return err
				}
				seen[p] = true
				found++
				if err := addFile(tw, root, p); err != nil || !d.IsDir() || !strings.EqualFold(d.Name(), ".git") {
					return err
				}
				return fs.SkipDir // the receiver would drop what is inside
			})
			if err != nil {
				return err
			}
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}
	if found == 0 {
		return fmt.Errorf("nothing matches %s", strings.Join(globs, " "))
	}
	return nil
}

func addFile(tw *tar.Writer, root *os.Root, p string) error {
	fi, err := root.Lstat(p)
	if err != nil {
		return err
	}
	link := ""
	if fi.Mode()&fs.ModeSymlink != 0 {
		if link, err = root.Readlink(p); err != nil {
			return err
		}
	} else if !fi.Mode().IsRegular() && !fi.IsDir() {
		return nil // sockets, pipes, devices
	}
	h := header(fi, p, link)
	if !fi.Mode().IsRegular() {
		return tw.WriteHeader(h)
	}
	f, err := root.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := tw.WriteHeader(h); err != nil {
		return err
	}
	// The file may change while it is read: keep the promised length.
	n, err := io.Copy(tw, io.LimitReader(f, h.Size))
	if err == nil && n < h.Size {
		_, err = io.CopyN(tw, zeros{}, h.Size-n)
	}
	return err
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) { clear(p); return len(p), nil }

// header carries no user name, uid or other trace of the sending machine.
func header(fi fs.FileInfo, rel, link string) *tar.Header {
	h := &tar.Header{Name: filepath.ToSlash(rel), Mode: int64(fi.Mode().Perm()), ModTime: fi.ModTime().Truncate(time.Second), Format: tar.FormatPAX}
	switch {
	case link != "":
		h.Typeflag, h.Linkname = tar.TypeSymlink, link
	case fi.IsDir():
		h.Typeflag = tar.TypeDir
		h.Name += "/"
	default:
		h.Typeflag, h.Size = tar.TypeReg, fi.Size()
	}
	return h
}

// Without copies an archive of Snapshot and leaves out the named files.
func Without(w io.Writer, r io.Reader, skip map[string]bool) error {
	return rewrite(w, r, func(h *tar.Header) (bool, bool) { return !skip[h.Name], true })
}
