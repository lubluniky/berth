package tree

import (
	"bytes"
	"path"
	"regexp"
	"strings"
)

// Finding is one reason not to send a file.
type Finding struct {
	Path string
	What string
	// Live marks a token in a format that only real services issue. Such a file can
	// be left out, but never sent.
	Live bool
}

var secretNames = map[string]bool{
	".env": true, ".envrc": true, ".netrc": true, "_netrc": true, ".pypirc": true, ".pgpass": true, ".htpasswd": true,
	".git-credentials": true, "id_rsa": true, "id_dsa": true, "id_ecdsa": true, "id_ed25519": true,
	"id_ecdsa_sk": true, "id_ed25519_sk": true,
	"credentials.json": true, "auth.json": true, "service-account.json": true, "kubeconfig": true, "secrets.yaml": true,
	"secrets.yml": true, "secrets.json": true, "secrets.toml": true, ".dev.vars": true, "env.local": true, "env.production": true,
	".vault-token": true, "application_default_credentials.json": true, "k3s.yaml": true, "wallet.dat": true, ".my.cnf": true, "cookies.sqlite": true, "login.keychain-db": true,
}

var secretExts = map[string]bool{
	".key": true, ".pem": true, ".p12": true, ".pfx": true, ".jks": true, ".keystore": true, ".ppk": true,
	".kdbx": true, ".mobileprovision": true, ".tfstate": true, ".tfvars": true, ".ovpn": true, ".p8": true, ".env": true, ".kubeconfig": true,
}

var secretDirs = map[string]bool{".ssh": true, ".aws": true, ".gnupg": true, ".kube": true, ".docker": true, ".azure": true, ".password-store": true}

// NameFinding judges a file by its path alone.
func NameFinding(p string) (string, bool) {
	name := strings.ToLower(path.Base(p))
	if secretNames[name] {
		return "file name usually holds secrets", true
	}
	switch path.Ext(name) {
	case ".example", ".sample", ".template", ".dist", ".defaults":
		if strings.Contains(name, ".env") || strings.Contains(name, ".tfvars") {
			return "", false
		}
	}
	if strings.HasPrefix(name, ".env.") || strings.HasPrefix(name, ".env_") || strings.HasPrefix(name, ".env-") || strings.Contains(name, ".tfstate.") {
		return "file name usually holds secrets", true
	}
	if low := "/" + strings.ToLower(p); strings.Contains(low, "/.config/gh/") || strings.Contains(low, "/.config/gcloud/") || strings.HasSuffix(low, "/aws/credentials") {
		return "directory usually holds credentials", true
	}
	if secretExts[path.Ext(name)] {
		return "key or certificate file", true
	}
	for _, d := range strings.Split(path.Dir(p), "/") {
		if secretDirs[strings.ToLower(d)] {
			return "directory usually holds credentials", true
		}
	}
	return "", false
}

type pattern struct {
	what string
	live bool
	hint []string // cheap literal check before the regexp
	re   *regexp.Regexp
	real func(m [][]byte) bool // rejects matches that are clearly not secrets
}

var patterns = []pattern{
	{"GitHub token", true, []string{"ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_"}, regexp.MustCompile(`\b(gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{60,})`), nil},
	{"GitLab token", true, []string{"glpat-"}, regexp.MustCompile(`\bglpat-[A-Za-z0-9_-]{20,}`), nil},
	{"AWS key", true, []string{"AKIA", "ASIA"}, regexp.MustCompile(`\b(AKIA|ASIA)[0-9A-Z]{16}\b`), nil},
	{"Anthropic key", true, []string{"sk-ant-"}, regexp.MustCompile(`\bsk-ant-[A-Za-z0-9_-]{40,}`), nil},
	{"OpenAI key", true, []string{"sk-"}, regexp.MustCompile(`\bsk-((proj|svcacct|admin)-[A-Za-z0-9_-]{40,}|[A-Za-z0-9]{48}\b)`), nil},
	{"Slack token", true, []string{"xox"}, regexp.MustCompile(`\bxox[baprse]-[0-9]{8,}-[A-Za-z0-9-]{20,}`), nil},
	{"npm token", true, []string{"npm_"}, regexp.MustCompile(`\bnpm_[A-Za-z0-9]{36}\b`), nil},
	{"Stripe live key", true, []string{"_live_"}, regexp.MustCompile(`\b[sr]k_live_[0-9A-Za-z]{20,}`), nil},
	{"SendGrid key", true, []string{"SG."}, regexp.MustCompile(`\bSG\.[A-Za-z0-9_-]{22}\.[A-Za-z0-9_-]{43}`), nil},
	{"Hugging Face token", true, []string{"hf_"}, regexp.MustCompile(`\bhf_[A-Za-z0-9]{34,}\b`), nil},
	{"Tailscale key", true, []string{"tskey-"}, regexp.MustCompile(`\btskey-[a-z]+-[A-Za-z0-9]+-[A-Za-z0-9]{20,}`), nil},
	{"DigitalOcean token", true, []string{"dop_v1_"}, regexp.MustCompile(`\bdop_v1_[a-f0-9]{64}`), nil},
	{"age secret key", true, []string{"AGE-SECRET-KEY-1"}, regexp.MustCompile(`AGE-SECRET-KEY-1[A-Z0-9]{50,}`), nil},
	{"Telegram bot token", true, []string{":AA"}, regexp.MustCompile(`\b[0-9]{8,10}:AA[A-Za-z0-9_-]{33}\b`), nil},
	{"Stripe webhook secret", true, []string{"whsec_"}, regexp.MustCompile(`\bwhsec_[A-Za-z0-9+/]{32,}`), nil},
	{"OpenRouter key", true, []string{"sk-or-v1-"}, regexp.MustCompile(`\bsk-or-v1-[0-9a-f]{64}`), nil},
	{"PyPI token", true, []string{"pypi-AgE"}, regexp.MustCompile(`\bpypi-AgE[A-Za-z0-9_-]{50,}`), nil},
	{"Docker token", true, []string{"dckr_pat_"}, regexp.MustCompile(`\bdckr_pat_[A-Za-z0-9_-]{27}`), nil},
	{"Slack webhook", true, []string{"hooks.slack.com/"}, regexp.MustCompile(`hooks\.slack\.com/services/T[A-Z0-9]{8,}/B[A-Z0-9]{8,}/[A-Za-z0-9]{24}`), nil},
	{"Discord webhook", true, []string{"/api/webhooks/"}, regexp.MustCompile(`discord(app)?\.com/api/webhooks/[0-9]{17,20}/[A-Za-z0-9_-]{60,}`), nil},
	{"Groq key", true, []string{"gsk_"}, regexp.MustCompile(`\bgsk_[A-Za-z0-9]{50,}\b`), nil},
	{"xAI key", true, []string{"xai-"}, regexp.MustCompile(`\bxai-[A-Za-z0-9]{70,}\b`), nil},
	{"Linear key", true, []string{"lin_"}, regexp.MustCompile(`\blin_(api|oauth)_[A-Za-z0-9]{40,}\b`), nil},
	{"Notion token", true, []string{"ntn_"}, regexp.MustCompile(`\bntn_[A-Za-z0-9]{40,}\b`), nil},
	{"Supabase token", true, []string{"sbp_", "sb_secret_"}, regexp.MustCompile(`\b(sbp_[a-f0-9]{40}\b|sb_secret_[A-Za-z0-9_-]{25,})`), nil},
	{"Shopify token", true, []string{"shpat_", "shpss_", "shpca_", "shppa_"}, regexp.MustCompile(`\bshp(at|ss|ca|pa)_[a-fA-F0-9]{32}\b`), nil},
	{"Sentry token", true, []string{"sntry"}, regexp.MustCompile(`\b(sntrys_[A-Za-z0-9+/=_-]{60,}|sntryu_[a-f0-9]{64})`), nil},
	{"Azure storage key", false, []string{"AccountKey="}, regexp.MustCompile(`AccountKey=[A-Za-z0-9+/]{80,}={0,2}`), nil},
	{"address with a password", false, []string{"://"}, regexp.MustCompile(`\b[a-z][a-z0-9+]{1,20}://([^\s:/@"'<>]{0,100}):([^\s/@"'<>]{4,200})@([A-Za-z0-9.-]+)`), realAddress},
	{"private key", false, []string{"PRIVATE KEY"}, regexp.MustCompile(`-----BEGIN ([A-Z0-9]+ )*PRIVATE KEY( BLOCK)?-----\\?[rn\s]`), nil},
	{"registry password", false, []string{"_auth", "_password"}, regexp.MustCompile(`(?m)(:_authToken|:_password|:_auth|^_auth|^_authToken|^_password)\s*=\s*["']?[A-Za-z0-9+/=_-]{16,}`), nil},
	{"registry password", false, []string{"npmAuth"}, regexp.MustCompile(`\bnpmAuth(Token|Ident):\s*["']?[A-Za-z0-9+/=_:-]{16,}`), nil},
	{"Google API key", false, []string{"AIza"}, regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`), nil},
}

const scanOverlap = 512

// ScanContent looks for secrets in one block of bytes.
func ScanContent(b []byte) (what string, live, found bool) {
	for _, p := range patterns {
		hit := false
		for _, h := range p.hint {
			if bytes.Contains(b, []byte(h)) {
				hit = true
				break
			}
		}
		if !hit {
			continue
		}
		for rest := b; ; {
			at := p.re.FindSubmatchIndex(rest)
			if at == nil {
				break
			}
			m := rest[at[0]:at[1]]
			if bytes.Contains(m, []byte("EXAMPLE")) || isFiller(m) || p.real != nil && !p.real(groups(rest, at)) {
				rest = rest[at[1]:]
				continue
			}
			if !found || p.live {
				what, live, found = p.what, p.live, true
			}
			if live {
				return
			}
			break
		}
	}
	return
}

func groups(b []byte, at []int) (g [][]byte) {
	for i := 0; i < len(at); i += 2 {
		if at[i] < 0 {
			g = append(g, nil)
			continue
		}
		g = append(g, b[at[i]:at[i+1]])
	}
	return
}

// realAddress leaves out the local databases and placeholders that every project has.
func realAddress(g [][]byte) bool {
	user, pass, host := strings.ToLower(string(g[1])), strings.ToLower(string(g[2])), strings.ToLower(strings.TrimSuffix(string(g[3]), "."))
	if !strings.Contains(host, ".") || strings.HasPrefix(host, "127.") || host == "0.0.0.0" || pass == user || strings.ContainsAny(pass, "$*{}[]()%\\") {
		return false
	}
	for _, s := range []string{".local", ".localhost", ".test", ".example", ".invalid", ".docker.internal"} {
		if strings.HasSuffix(host, s) {
			return false
		}
	}
	if i := strings.LastIndex(host[:strings.LastIndex(host, ".")], "."); strings.HasPrefix(host[i+1:], "example.") {
		return false
	}
	for _, w := range []string{"pass", "secret", "postgres", "changeme", "example", "admin", "root", "guest", "xxxx", "your", "token"} {
		if strings.HasPrefix(pass, w) {
			return false
		}
	}
	return true
}

// isFiller recognises placeholders such as ghp_xxxxxxxx.
func isFiller(m []byte) bool {
	run, best := 1, 1
	for i := 1; i < len(m); i++ {
		if m[i] == m[i-1] {
			if run++; run > best {
				best = run
			}
		} else {
			run = 1
		}
	}
	return best >= 12
}

// scanner is an io.Writer that scans what passes through it, across block borders.
type scanner struct {
	tail  []byte
	what  string
	live  bool
	found bool
}

// narrow reads b as little-endian UTF-16 and keeps what is ASCII. Started one byte later
// it reads big-endian text.
func narrow(b []byte) []byte {
	out := make([]byte, 0, len(b)/2)
	for i := 0; i+1 < len(b); i += 2 {
		if b[i+1] == 0 {
			out = append(out, b[i])
		} else {
			out = append(out, ' ')
		}
	}
	return out
}

func (s *scanner) Write(p []byte) (int, error) {
	if s.live {
		return len(p), nil
	}
	b := append(s.tail, p...)
	texts := [][]byte{b}
	if bytes.Count(b, []byte{0}) >= 16 {
		texts = append(texts, narrow(b), narrow(b[1:]))
	}
	for _, t := range texts {
		if w, l, ok := ScanContent(t); ok && (!s.found || l) {
			s.what, s.live, s.found = w, l, true
		}
	}
	s.tail = append([]byte(nil), b[max(0, len(b)-scanOverlap):]...)
	return len(p), nil
}

var secretEnv = regexp.MustCompile(`(?i)(token|secret|passw|api_?key|private_?key|credential|auth_?key|access_?key|signing_?key|cookie|(^|_)(pass|pwd|auth)(_|$)|(pg|db|sql)_?pass)`)

// EnvFinding refuses variables that look like credentials.
func EnvFinding(k, v string) (string, bool) {
	if what, _, ok := ScanContent([]byte(v + "\n")); ok {
		return what, true
	}
	if secretEnv.MatchString(k) && v != "" {
		return "variable name looks like a credential", true
	}
	return "", false
}
