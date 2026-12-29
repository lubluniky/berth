package api

import "regexp"

var stdinName = regexp.MustCompile(`\A\.berth-stdin-[0-9a-f]{16}\z`)

var stdinLine = regexp.MustCompile(`\Aexec <'(/work/\.berth-stdin-[0-9a-f]{16})' && rm -f '/work/\.berth-stdin-[0-9a-f]{16}' \|\| exit 125\n`)

// ShownCommand is the command as its owner wrote it, without the line that a client puts in
// front of it to open its input (berth exec --stdin).
func ShownCommand(s string) string { return s[len(stdinLine.FindString(s)):] }

// StdinFile is where the input of a command lies until it starts, or "".
func StdinFile(s string) string {
	if m := stdinLine.FindStringSubmatch(s); m != nil {
		return m[1]
	}
	return ""
}

// IsStdin says whether a file in /work is the input of a command. While others run before it,
// it lies there beside a tree that it is no part of.
func IsStdin(name string) bool { return stdinName.MatchString(name) }
