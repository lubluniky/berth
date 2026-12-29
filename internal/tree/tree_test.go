package tree

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func repo(t *testing.T, files map[string]string, commit bool) string {
	t.Helper()
	d := t.TempDir()
	run := func(a ...string) {
		t.Helper()
		if out, err := exec.Command("git", append([]string{"-C", d, "-c", "user.name=t", "-c", "user.email=t@t"}, a...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %s", a, out)
		}
	}
	run("init", "-q")
	for p, c := range files {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(d, p)), 0o755)
		if err := os.WriteFile(filepath.Join(d, p), []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if commit {
		run("add", "-A")
		run("commit", "-qm", "x")
	}
	return d
}

func snap(t *testing.T, d string, o Options) (map[string]string, error) {
	t.Helper()
	var b bytes.Buffer
	if _, err := Snapshot(&b, d, o); err != nil {
		return nil, err
	}
	out := t.TempDir()
	if err := Unpack(&b, out, UnpackOptions{Symlinks: true}); err != nil {
		t.Fatal(err)
	}
	m := map[string]string{}
	_ = filepath.WalkDir(out, func(p string, e os.DirEntry, _ error) error {
		if !e.IsDir() {
			rel, _ := filepath.Rel(out, p)
			c, _ := os.ReadFile(p)
			m[rel] = string(c)
		}
		return nil
	})
	return m, nil
}

func TestUncommittedWorkTravels(t *testing.T) {
	d := repo(t, map[string]string{"a.txt": "old", "gone.txt": "x", ".gitignore": "ignored\n"}, true)
	_ = os.WriteFile(d+"/a.txt", []byte("new"), 0o644)
	_ = os.WriteFile(d+"/b c.txt", []byte("untracked"), 0o644)
	_ = os.WriteFile(d+"/ignored", []byte("secret"), 0o644)
	_ = os.Remove(d + "/gone.txt")
	m, err := snap(t, d, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if m["a.txt"] != "new" || m["b c.txt"] != "untracked" {
		t.Fatalf("%v", m)
	}
	for _, p := range []string{"ignored", "gone.txt", ".git/HEAD"} {
		if _, ok := m[p]; ok {
			t.Errorf("%s was sent", p)
		}
	}
}

func TestSecretsAreRefused(t *testing.T) {
	tok := "ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"
	for name, c := range map[string]struct{ path, body string }{
		"env":           {".env", "A=1"},
		"nested env":    {"apps/web/.env.local", "A=1"},
		"ssh key":       {"id_ed25519", "x"},
		"pem":           {"certs/server.pem", "x"},
		"aws dir":       {".aws/config", "x"},
		"token in code": {"src/a.ts", "const t = '" + tok + "'"},
		"deep in file":  {"big.txt", strings.Repeat("x", 1<<20-10) + " " + tok},
		"private key":   {"notes.md", "-----BEGIN OPENSSH " + "PRIVATE KEY-----\nabc"},
		"npmrc":         {".npmrc", "//registry.npmjs.org/:_auth" + "Token=0123456789abcdef0123"},
	} {
		_, err := snap(t, repo(t, map[string]string{c.path: c.body, "ok.txt": "fine"}, true), Options{})
		var s *SecretError
		if !errors.As(err, &s) || len(s.Findings) == 0 || s.Findings[0].Path != c.path {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestHarmlessLookalikesPass(t *testing.T) {
	_, err := snap(t, repo(t, map[string]string{".env.example": "TOKEN=", "a.ts": "ghp_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", "b.ts": "AKIAIOSFODNN7EXAMPLE",
		"id_ed25519.pub": "ssh-ed25519 AAAA", "c.md": "put -----BEGIN PRIVATE KEY in the file"}, true), Options{})
	if err != nil {
		t.Fatal(err)
	}
}

func TestAllowNeedsACommittedFixture(t *testing.T) {
	key := "-----BEGIN RSA " + "PRIVATE KEY-----\nabc"
	d := repo(t, map[string]string{"test/fake.pem": key}, true)
	o := Options{Allow: []string{"test/fake.pem"}}
	if _, err := snap(t, d, o); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(d+"/test/fake.pem", []byte(key+"changed"), 0o644)
	if _, err := snap(t, d, o); err == nil {
		t.Fatal("a changed file was sent")
	}
	d = repo(t, map[string]string{"test/fake.pem": key}, false)
	if _, err := snap(t, d, o); err != nil && strings.Contains(err.Error(), "ls-tree") {
		// no commit at all: refusing is right
	} else if err == nil {
		t.Fatal("an untracked file was sent")
	}
	tok := "ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"
	d = repo(t, map[string]string{"x.ts": tok}, true)
	if _, err := snap(t, d, Options{Allow: []string{"x.ts"}}); err == nil {
		t.Fatal("a live token was sent")
	}
	if m, err := snap(t, d, Options{Exclude: []string{"x.ts"}}); err != nil || len(m) != 0 {
		t.Fatal(m, err)
	}
}

func TestMarkerAndHome(t *testing.T) {
	d := repo(t, map[string]string{"a": "b"}, true)
	if _, err := FindRepo(d); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", d)
	if _, err := FindRepo(d); err == nil {
		t.Fatal("the home directory was accepted")
	}
	t.Setenv("HOME", "/nonexistent")
	_ = os.WriteFile(d+"/"+Marker, nil, 0o644)
	if _, err := FindRepo(d); err == nil {
		t.Fatal("the marker was ignored")
	}
}

func evil(t *testing.T, hs ...tar.Header) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	tw := tar.NewWriter(gz)
	for _, h := range hs {
		if h.Typeflag == tar.TypeReg {
			h.Size = 4
		}
		h.Mode = 0o4777
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = tw.Write([]byte("evil"))
		}
	}
	tw.Close()
	gz.Close()
	return &b
}

func TestUnpackStaysInside(t *testing.T) {
	outside := t.TempDir()
	cases := map[string]*bytes.Buffer{
		"dotdot":       evil(t, tar.Header{Name: "../x", Typeflag: tar.TypeReg}),
		"absolute":     evil(t, tar.Header{Name: outside + "/x", Typeflag: tar.TypeReg}),
		"through link": evil(t, tar.Header{Name: "l", Typeflag: tar.TypeSymlink, Linkname: outside}, tar.Header{Name: "l/x", Typeflag: tar.TypeReg}),
		"onto link":    evil(t, tar.Header{Name: "l", Typeflag: tar.TypeSymlink, Linkname: outside + "/x"}, tar.Header{Name: "l", Typeflag: tar.TypeReg}),
	}
	for name, b := range cases {
		dir := t.TempDir()
		_ = Unpack(b, dir, UnpackOptions{Symlinks: true})
		if e, _ := os.ReadDir(outside); len(e) != 0 {
			t.Fatalf("%s: wrote outside", name)
		}
	}
	dir := t.TempDir()
	if err := Unpack(evil(t, tar.Header{Name: "l", Typeflag: tar.TypeSymlink, Linkname: "/etc"}, tar.Header{Name: "f", Typeflag: tar.TypeReg}), dir, UnpackOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(dir + "/l"); err == nil {
		t.Fatal("a link from a task was made")
	}
	if fi, err := os.Stat(dir + "/f"); err != nil || fi.Mode()&os.ModeSetuid != 0 {
		t.Fatal(fi, err)
	}
}

func TestEnv(t *testing.T) {
	for k, v := range map[string]string{"GITHUB_TOKEN": "x", "DB_PASSWORD": "x", "X": "sk-ant-" + strings.Repeat("aB3", 20)} {
		if _, bad := EnvFinding(k, v); !bad {
			t.Errorf("%s passed", k)
		}
	}
	if _, bad := EnvFinding("NODE_ENV", "test"); bad {
		t.Error("NODE_ENV refused")
	}
}

func TestPackStaysInside(t *testing.T) {
	outside, dir := t.TempDir(), t.TempDir()
	_ = os.WriteFile(outside+"/secret", []byte("x"), 0o644)
	_ = os.Symlink(outside, dir+"/out")
	_ = os.WriteFile(dir+"/ok", []byte("x"), 0o644)
	if err := Pack(&bytes.Buffer{}, dir, []string{"out/*"}); err == nil {
		t.Fatal("followed a link out of the directory")
	}
	if err := Pack(&bytes.Buffer{}, dir, []string{"out/secret"}); err == nil {
		t.Fatal("followed a link out of the directory")
	}
	if err := Pack(&bytes.Buffer{}, dir, []string{"o*"}); err != nil {
		t.Fatal(err)
	}
}

func TestFilesAndDirectoriesSwap(t *testing.T) {
	dir := t.TempDir()
	reg := func(n string) tar.Header { return tar.Header{Name: n, Typeflag: tar.TypeReg} }
	for _, h := range []tar.Header{reg("a"), reg("a/b/c"), reg("a/b"), reg("a"), {Name: "a", Typeflag: tar.TypeSymlink, Linkname: "z"}, reg("a/b")} {
		if err := Unpack(evil(t, h), dir, UnpackOptions{Symlinks: true}); err != nil {
			t.Fatalf("%s: %v", h.Name, err)
		}
	}
}

func TestOnlyAskedPathsAreWritten(t *testing.T) {
	for _, c := range []struct {
		globs []string
		name  string
		want  bool
	}{{[]string{"dist"}, "dist/a/b.js", true}, {[]string{"dist/*.js"}, "dist/a.js", true}, {[]string{"dist/*.js"}, "dist/a.sh", false},
		{[]string{"dist/a"}, "dist", false}, {[]string{"."}, "x/y", true}, {[]string{"."}, ".git/hooks/pre-commit", false}, {[]string{"./out/"}, "out/x", true}, {[]string{"out"}, ".envrc", false}} {
		if Matches(c.globs, c.name) != c.want {
			t.Errorf("%v %s: want %v", c.globs, c.name, c.want)
		}
	}
	dir := t.TempDir()
	if err := Unpack(evil(t, tar.Header{Name: "x", Typeflag: tar.TypeReg}), dir, UnpackOptions{Accept: func(string) bool { return false }}); err != nil {
		t.Fatal(err)
	}
	if e, _ := os.ReadDir(dir); len(e) != 0 {
		t.Fatal("wrote a file that nobody asked for")
	}
	if err := Unpack(evil(t, tar.Header{Name: "l", Typeflag: tar.TypeSymlink, Linkname: "../../x"}), dir, UnpackOptions{Symlinks: true, LocalLinks: true}); err != nil {
		t.Fatal(err)
	}
	if e, _ := os.ReadDir(dir); len(e) != 0 {
		t.Fatal("made a link that points outside")
	}
}

func TestMoreSecrets(t *testing.T) {
	x := func(n int) string { return strings.Repeat("aB3dE6gH9", 20)[:n] }
	tok := "ghp_" + x(36)
	for name, c := range map[string][2]string{
		"after many fillers": {"a.txt", strings.Repeat("ghp_"+strings.Repeat("x", 36)+"\n", 100) + tok},
		"prod.env":           {"prod.env", "A=1"}, "env_": {".env_prod", "A=1"}, "env-": {".env-local", "A=1"}, "tfvars": {"x.tfvars", "a"}, "state backup": {"terraform.tfstate.backup", "a"},
		"database": {"c.yml", "url: postgres://" + "app:" + "k3yb0ard-cat" + "@db.prod-host.net/app"}, "npmrc": {".npmrc", "_auth" + "=" + x(24)}, "yarn": {".yarnrc.yml", "npmAuthToken" + ": " + x(24)},
		"stripe": {"a.ts", "whsec_" + x(32)}, "slack": {"b.ts", "https://hooks.slack" + ".com/services/T0ABCDEFG/B0ABCDEFG/" + x(24)}, "pypi": {"p", "pypi-" + "AgE" + x(60)}, "docker": {"d", "dckr_" + "pat_" + x(27)},
		"router": {"r", "sk-or-" + "v1-" + strings.Repeat("0123456789abcdef", 4)}, "gh": {".config/gh/hosts.yml", "x"}, "sk key": {"id_ed25519_sk", "x"},
	} {
		if _, err := snap(t, repo(t, map[string]string{c[0]: c[1]}, true), Options{}); err == nil {
			t.Errorf("%s passed", name)
		}
	}
	for name, body := range map[string]string{"local": "postgres://postgres:postgres@localhost:5432/x", "compose": "postgres://app:hunter22@db:5432/x", "template": "https://user:${TOKEN}@host.com/x",
		"example": "https://user:hunter22@example.com/", "time": "see https://a.b/c:1234/x@y.z", "docs": "mysql://root:password@db.host.com"} {
		if _, err := snap(t, repo(t, map[string]string{"a.md": body}, true), Options{}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, k := range []string{"DB_PASS", "PGPASS", "NPM_AUTH", "SIGNING_KEY", "AWS_ACCESS_KEY"} {
		if _, bad := EnvFinding(k, "x"); !bad {
			t.Errorf("%s passed", k)
		}
	}
	for _, k := range []string{"COMPASS", "AUTHOR", "BYPASS_CACHE"} {
		if _, bad := EnvFinding(k, "x"); bad {
			t.Errorf("%s refused", k)
		}
	}
}

func TestMarkerInASubdirectory(t *testing.T) {
	d := repo(t, map[string]string{"a": "b", "private/deep/x": "y", "private/" + Marker: "", "pub/z": "z"}, true)
	m, err := snap(t, d, Options{})
	if err != nil || len(m) != 2 || m["pub/z"] != "z" {
		t.Fatal(m, err)
	}
	t.Setenv("HOME", "/nonexistent")
	if _, err := FindRepo(d + "/private/deep"); err == nil {
		t.Fatal("a marked directory was accepted")
	}
}

func TestAllowInSubmodule(t *testing.T) {
	key := "-----BEGIN RSA " + "PRIVATE KEY-----\nabc"
	sub, d := repo(t, map[string]string{"fake.pem": key}, true), repo(t, map[string]string{"a": "b"}, true)
	for _, a := range [][]string{{"-c", "protocol.file.allow=always", "submodule", "add", "-q", sub, "sub"}, {"-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "s"}} {
		if out, err := exec.Command("git", append([]string{"-C", d}, a...)...).CombinedOutput(); err != nil {
			t.Fatalf("%s", out)
		}
	}
	if m, err := snap(t, d, Options{Allow: []string{"sub/fake.pem"}}); err != nil || m["sub/fake.pem"] != key {
		t.Fatal(m, err)
	}
}

func TestOuterIgnoreReachesNestedRepository(t *testing.T) {
	d := repo(t, map[string]string{".gitignore": "*.sqlite\n/lib/private/\n", "a.txt": "a"}, true)
	n := repo(t, map[string]string{"kept.sqlite": "tracked", "b.txt": "b"}, true)
	for p, c := range map[string]string{"data.sqlite": "no", "private/x.txt": "no", "new.txt": "yes"} {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(n, p)), 0o755)
		_ = os.WriteFile(filepath.Join(n, p), []byte(c), 0o644)
	}
	if err := os.Rename(n, filepath.Join(d, "lib")); err != nil {
		t.Fatal(err)
	}
	m, err := snap(t, d, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]bool{"a.txt": true, "lib/b.txt": true, "lib/new.txt": true, "lib/kept.sqlite": true, "lib/data.sqlite": false, "lib/private/x.txt": false} {
		if _, got := m[p]; got != want {
			t.Errorf("%s: sent %v, want %v", p, got, want)
		}
	}
}

func TestMoreSecretForms(t *testing.T) {
	mix := func(n int) string { return strings.Repeat("a1B2c3D4e5F6g7H8", n/16+1)[:n] }
	hex := func(n int) string { return strings.Repeat("0123456789abcdef", n/16+1)[:n] }
	wide := func(s string) string {
		var b strings.Builder
		for _, c := range []byte(s) {
			b.WriteByte(c)
			b.WriteByte(0)
		}
		return b.String()
	}
	for name, c := range map[string]string{
		"groq": "gsk_" + mix(52), "xai": "xai-" + mix(80), "linear": "lin_api_" + mix(40), "notion": "ntn_" + mix(46),
		"supabase": "sbp_" + hex(40), "shopify": "shpat_" + hex(32), "sentry": "sntryu_" + hex(64),
		"azure": "AccountKey=" + mix(86) + "==", "utf-16": wide("token = ghp_" + mix(36) + "\n"),
		"utf-16 in Russian": strings.Repeat("\x3f\x04\x40\x04", 100) + wide("ghp_"+mix(36)) + strings.Repeat("\x3f\x04\x40\x04", 100),
		"utf-16 big-endian": strings.Repeat("\x04\x3f\x04\x40", 100) + "\x00" + wide("ghp_"+mix(36)) + "\x20" + strings.Repeat("\x04\x3f", 100),
	} {
		s := &scanner{}
		_, _ = s.Write([]byte("key: " + c + "\n"))
		if !s.found {
			t.Errorf("%s: not found", name)
		}
	}
	for _, p := range []string{"prod.env", ".env-production", "env.local", ".dev.vars", "a/terraform.tfstate.backup", "admin.kubeconfig", "k3s.yaml", "aws/credentials", "secrets.toml", ".vault-token"} {
		if _, ok := NameFinding(p); !ok {
			t.Errorf("%s: name not refused", p)
		}
	}
}

func TestCollectedFilesAreNoRepository(t *testing.T) {
	src := t.TempDir()
	for _, p := range []string{"dist/repo/HEAD", "dist/repo/config", "dist/repo/objects/x", "dist/repo2/head", "dist/head/x.txt", "dist/a/HEAD/y.txt", "dist/HEAD.md"} {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(src, p)), 0o755)
		if err := os.WriteFile(filepath.Join(src, p), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var b bytes.Buffer
	if err := Pack(&b, src, []string{"dist"}); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	if err := Unpack(&b, dst, UnpackOptions{Accept: func(n string) bool { return Matches([]string{"dist"}, n) }}); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]bool{"dist/repo/HEAD": false, "dist/repo2/head": false, "dist/repo/config": true, "dist/head/x.txt": true, "dist/a/HEAD/y.txt": true, "dist/HEAD.md": true} {
		if _, err := os.Lstat(filepath.Join(dst, p)); (err == nil) != want {
			t.Errorf("%s: there %v, want %v", p, err == nil, want)
		}
	}
}

func TestCollectionEnds(t *testing.T) {
	no := UnpackOptions{MaxBytes: 1 << 20, Accept: func(string) bool { return false }}
	for _, n := range []int64{2 << 20, 1 << 62} { // a sparse file inside .git
		var b bytes.Buffer
		gz := gzip.NewWriter(&b)
		_ = tar.NewWriter(gz).WriteHeader(&tar.Header{Name: ".git/a", Typeflag: tar.TypeReg, Size: n, Format: tar.FormatGNU})
		_ = gz.Close()
		if err := Unpack(&b, t.TempDir(), no); err == nil || !strings.Contains(err.Error(), "larger than") {
			t.Errorf("%d: %v", n, err)
		}
	}
	// What git keeps is not even packed.
	dir := t.TempDir()
	_ = os.MkdirAll(dir+"/a/.git/objects", 0o755)
	_ = os.WriteFile(dir+"/a/.git/objects/x", []byte("x"), 0o644)
	_ = os.WriteFile(dir+"/a/ok", []byte("x"), 0o644)
	var b bytes.Buffer
	if err := Pack(&b, dir, []string{"."}); err != nil {
		t.Fatal(err)
	}
	gz, _ := gzip.NewReader(&b)
	tr, got := tar.NewReader(gz), ""
	for h, err := tr.Next(); err == nil; h, err = tr.Next() {
		got += h.Name + " "
	}
	if strings.Contains(got, "objects") || !strings.Contains(got, ".git") || !strings.Contains(got, "a/ok") {
		t.Fatal(got)
	}
}
