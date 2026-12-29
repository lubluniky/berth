package client

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

// source fills the tree with small files that do not pack, 4 MB of them.
func (s *sendTest) source() {
	s.smallFiles(400, 10<<10)
}

func (s *sendTest) smallFiles(n, base int) {
	s.t.Helper()
	for d := range (n + 19) / 20 {
		if err := os.MkdirAll(filepath.Join(s.repo, fmt.Sprintf("src/%02d", d)), 0o755); err != nil {
			s.t.Fatal(err)
		}
	}
	for i := range n {
		p := filepath.Join(s.repo, fmt.Sprintf("src/%02d/f%03d.ts", i/20, i))
		f, err := os.OpenFile(p, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		if err != nil {
			s.t.Fatal(err)
		}
		_, err = f.WriteString(big(byte(i), base+i))
		if err == nil {
			err = f.Chmod(0o644)
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			s.t.Fatal(err)
		}
	}
}

func TestSmallFilesTravelOnce(t *testing.T) {
	s := newSendTest(t)
	s.smallFiles(400, 4<<10)
	if n := s.into("s-000001", false); n < 1400<<10 {
		t.Errorf("the first tree is %d bytes", n)
	}
	if n := s.into("s-000002", false); n > 64<<10 {
		t.Errorf("%d bytes for an unchanged tree", n)
	}
	for _, i := range []int{3, 150, 399} {
		s.write(fmt.Sprintf("src/%02d/f%03d.ts", i/20, i), big(byte(i)+7, 4<<10), 0o644)
	}
	if n := s.into("s-000003", false); n > 280<<10 {
		t.Errorf("%d bytes for three changed files", n)
	}
	// Another checkout: the same content with other times.
	for i := range 400 {
		p := filepath.Join(s.repo, fmt.Sprintf("src/%02d/f%03d.ts", i/20, i))
		fi, _ := os.Stat(p)
		_ = os.Chtimes(p, fi.ModTime().Add(-1e12), fi.ModTime().Add(-1e12))
	}
	if n := s.into("s-000004", false); n > 64<<10 {
		t.Errorf("%d bytes for a tree that only has other times", n)
	}
	if l, _ := os.ReadDir(storeDir); len(l) > 150 {
		t.Errorf("%d files in the store for 400 small ones", len(l))
	}
}

// All that a tree can hold comes out of the store as it would come with the whole tree.
func TestStrangeTrees(t *testing.T) {
	s := newSendTest(t)
	s.smallFiles(30, 10<<10)
	s.write("big.bin", big(9, 900<<10), 0o644)
	s.write("empty", "", 0o644)
	s.write("empty.sh", "", 0o755)
	s.write("run.sh", "#!/bin/sh\n", 0o755)
	s.write("private", "x", 0o600)
	s.write("read only", "y", 0o444)
	s.write("a\nb\tc", "newline", 0o644)
	s.write("-rf", "dash", 0o644)
	s.write("имя с пробелом/ё.txt", "привет", 0o644)
	s.write("q'\"$(id)`id`*?", "quotes", 0o644)
	s.write(strings.Repeat("long/", 40)+"name", "deep", 0o644)
	s.write("was/file", "1", 0o644)
	s.write("gone", "2", 0o644)
	s.write("old name", "3", 0o644)
	for l, to := range map[string]string{"link": "run.sh", "broken": "no/such/file", "dirlink": "src/01", "out": "/etc/hosts"} {
		if err := os.Symlink(to, filepath.Join(s.repo, l)); err != nil {
			t.Fatal(err)
		}
	}
	s.into("s-000001", false)
	if n := s.into("s-000002", false); n > 64<<10 {
		t.Errorf("%d bytes for an unchanged tree", n)
	}
	// Changes of every kind, into a new box, one that is emptied and one that is not.
	_ = os.Remove(filepath.Join(s.repo, "gone"))
	_ = os.Rename(filepath.Join(s.repo, "old name"), filepath.Join(s.repo, "new name"))
	_ = os.RemoveAll(filepath.Join(s.repo, "was"))
	s.write("was", "now a file", 0o644)
	_ = os.Remove(filepath.Join(s.repo, "run.sh"))
	s.write("run.sh/inside", "now a directory", 0o644)
	_ = os.Remove(filepath.Join(s.repo, "link"))
	s.write("link", "now a file", 0o755)
	_ = os.Chmod(filepath.Join(s.repo, "private"), 0o755)
	s.write("empty", "no more", 0o644)
	s.into("s-000003", false)
	s.into("s-000001", true)
	s.keeps = map[string]bool{"gone": true, "old name": true}
	s.into("s-000002", false)
}

// What a box was made without stays out of it, whoever pushes.
func TestPushRemembersWhatWasLeftOut(t *testing.T) {
	bothAgents(t, func(t *testing.T, s *sendTest) {
		s.write("main.go", "package main\n", 0o644)
		s.write("conf/local.txt", "mine", 0o644)
		up := &RunOptions{Cwd: s.repo, Image: "base", Quiet: true, Keep: true, Exclude: []string{"conf/local.txt"}}
		if err := up.prepare(&Config{}); err != nil {
			t.Fatal(err)
		}
		defer up.snapshot.Close()
		s.b.choice = up.choice()
		up.rememberBox("s-000001")
		if err := up.send(context.Background(), s.c, "s-000001", false); err != nil {
			t.Fatal(err)
		}
		if !s.b.old {
			t.Setenv("HOME", t.TempDir()) // another Mac
		}
		s.write("main.go", "package other\n", 0o644)
		if err := Push(context.Background(), &Config{}, s.c, "s-000001", &RunOptions{Cwd: s.repo, Image: "base", Quiet: true}, false); err != nil {
			t.Fatal(err)
		}
		if b, _ := os.ReadFile(filepath.Join(s.b.work("s-000001"), "main.go")); !bytes.Contains(b, []byte("other")) {
			t.Error("nothing was pushed")
		}
		if _, err := os.Lstat(filepath.Join(s.b.work("s-000001"), "conf")); err == nil {
			t.Error("a file that was left out is on the server")
		}
	})
}

func TestOnlyKeptBoxesRemember(t *testing.T) {
	o := &RunOptions{Exclude: []string{"x"}}
	if o.choice() != nil {
		t.Error("a task that ends by itself tells the server what it left out")
	}
	if o.Keep = true; o.choice() == nil || o.choice().Exclude[0] != "x" {
		t.Error("a kept box does not")
	}
}

// A box that runs a command takes the new tree without getting all of it again.
func TestPushBesideACommand(t *testing.T) {
	s := newSendTest(t)
	s.smallFiles(30, 10<<10)
	s.write("big.bin", big(9, 900<<10), 0o644)
	s.into("s-000001", false)
	s.b.busy = true
	s.write("src/00/f003.ts", big(77, 9<<10), 0o644)
	if n := s.into("s-000001", false); n > 300<<10 {
		t.Errorf("%d bytes for one changed file", n)
	}
}

func (s *sendTest) push(exclude ...string) error {
	return Push(context.Background(), &Config{}, s.c, "s-000001", &RunOptions{Cwd: s.repo, Image: "base", Quiet: true, Exclude: exclude}, false)
}

func (s *sendTest) there(p string) bool {
	_, err := os.Lstat(filepath.Join(s.b.work("s-000001"), p))
	return err == nil
}

// When nobody knows what a box was made without, nothing is sent until somebody says so.
func TestPushDoesNotGuess(t *testing.T) {
	bothAgents(t, func(t *testing.T, s *sendTest) {
		s.write("main.go", "package main\n", 0o644)
		s.write("local.txt", "mine", 0o644)
		err := s.push()
		if err == nil || !strings.Contains(err.Error(), "--exclude") || s.there("main.go") {
			t.Fatalf("sent without knowing: %v", err)
		}
		if err := s.push("local.txt"); err != nil {
			t.Fatal(err)
		}
		if err := s.push(); err != nil { // now it is known
			t.Fatal(err)
		}
		if s.there("local.txt") || !s.there("main.go") {
			t.Error("a wrong tree")
		}
	})
}

func TestNothingWasLeftOut(t *testing.T) {
	bothAgents(t, func(t *testing.T, s *sendTest) {
		s.write("main.go", "package main\n", 0o644)
		if err := s.push(""); err != nil || !s.there("main.go") {
			t.Fatal(err)
		}
		if err := s.push(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPushRemembersItsOwnExclude(t *testing.T) {
	bothAgents(t, func(t *testing.T, s *sendTest) {
		s.write("main.go", "package main\n", 0o644)
		s.write("a.txt", "a", 0o644)
		s.write("b.txt", "b", 0o644)
		s.b.choice = &api.Choice{Exclude: []string{"a.txt", "a.txt"}}
		(&RunOptions{Keep: true, Exclude: s.b.choice.Exclude}).rememberBox("s-000001")
		for _, ex := range [][]string{{"b.txt"}, nil} {
			if err := s.push(ex...); err != nil {
				t.Fatal(err)
			}
			if s.there("a.txt") || s.there("b.txt") || !s.there("main.go") {
				t.Errorf("a wrong tree after --exclude %q", ex)
			}
		}
	})
}

// A box that must not see the cache of the project gets its tree out of it all the same.
func TestTreeWithoutCache(t *testing.T) {
	s := newSendTest(t)
	s.smallFiles(80, 8<<10)
	s.write("big.bin", big(9, 512<<10), 0o644)
	s.write("empty", "", 0o600)
	s.write("run.sh", "#!/bin/sh\n", 0o755)
	s.write("twice/a", big(5, 100<<10), 0o644)
	s.write("twice/b", big(5, 100<<10), 0o644)
	if err := os.Symlink("run.sh", filepath.Join(s.repo, "link")); err != nil {
		t.Fatal(err)
	}
	s.b.trees = true
	s.b.alone = true
	goes := func() int { s.b.mu.Lock(); defer s.b.mu.Unlock(); return len(s.b.pushed) }
	if n := s.into("s-000001", false); n < 1<<20 || n > 2<<20 || goes() != 1 {
		t.Errorf("%d bytes in %d goes when the server knows nothing", n, goes())
	}
	if _, err := os.Lstat(storeDir); err == nil {
		t.Error("a box of its own has filled the cache of the project")
	}
	s.b.alone = false
	s.into("s-000002", false)
	s.b.alone = true
	if n := s.into("s-000003", false); n > 64<<10 {
		t.Errorf("%d bytes for a tree that the server has", n)
	}
	s.write("src/03/f061.ts", big(77, 9<<10), 0o644)
	if n := s.into("s-000003", true); n > 300<<10 {
		t.Errorf("%d bytes for one changed file", n)
	}
	s.b.trees = false // an older agent looks into the box
	if n := s.into("s-000004", false); n < 1<<20 {
		t.Errorf("%d bytes to an older agent", n)
	}
	// Any task of the project can write to the store.
	s.b.trees = true
	l, _ := os.ReadDir(storeDir)
	if len(l) < 5 {
		t.Fatalf("only %d files in store", len(l))
	}
	for i, spoil := range []func(p string) error{
		func(p string) error { return os.WriteFile(p, []byte("something else"), 0o644) },
		func(p string) error {
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			b[len(b)-1] ^= 1
			return os.WriteFile(p, b, 0o644)
		},
		func(p string) error { return os.Truncate(p, 10) },
		func(p string) error { _ = os.Remove(p); return os.Symlink("/etc/hosts", p) },
		func(p string) error { _ = os.Remove(p); return syscall.Mkfifo(p, 0o644) },
	} {
		p := filepath.Join(storeDir, l[i*len(l)/5].Name())
		if err := spoil(p); err != nil {
			t.Fatal(err)
		}
		s.into(fmt.Sprintf("s-00001%d", i), false) // compares the trees
		_ = os.Remove(p)
	}
}
