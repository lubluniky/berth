package client

import (
	"io"
	"os"
	"strings"
)

func isTerminal(f *os.File) bool {
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

func stdout() io.Writer { return guard(os.Stdout) }
func stderr() io.Writer { return guard(os.Stderr) }

// guard keeps untrusted output from talking to the terminal itself: colours pass, but
// not commands that set the clipboard, the title or ask the terminal to type.
func guard(f *os.File) io.Writer {
	if isTerminal(f) {
		return &Filter{W: f, Colors: true}
	}
	return f
}

// plain replaces everything a terminal could take for a command, except line ends.
func plain(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 && r != '\n' || r == 0x7f || r >= 0x80 && r < 0xa0 {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(s, "?"))
}

// Filter drops terminal control sequences, whatever way they are written: as ESC, as a
// raw C1 byte or as a C1 character in UTF-8. With Colors it lets SGR (colour) through and
// a carriage return, which progress bars use; without, a carriage return ends the line.
type Filter struct {
	W      io.Writer
	Colors bool
	state  int
	seq    []byte
	more   int  // continuation bytes the current character still needs
	c2     bool // the lead byte 0xC2 is held back: a C1 character may follow
	cr     bool // a carriage return is held back
}

const (
	text = iota
	esc
	csi
	str    // OSC, DCS, APC, PM, SOS: up to BEL or ST
	strEsc // ESC seen inside such a string
)

func (t *Filter) Write(p []byte) (int, error) {
	out := make([]byte, 0, len(p)+2)
	for _, c := range p {
		switch t.state {
		case text:
			out = t.text(out, c)
		case esc:
			switch {
			case c == '[':
				t.state, t.seq = csi, append(t.seq[:0], 0x1b, '[')
			case c == ']', c == 'P', c == '_', c == '^', c == 'X':
				t.state = str
			case c == 0x1b, c >= 0x20 && c <= 0x2f: // intermediates continue the sequence
			default:
				t.state = text
			}
		case csi:
			switch {
			case c == 0x1b:
				t.state = esc
			case c >= '0' && c <= '9', c == ';', c == ':':
				if len(t.seq) >= 2 && len(t.seq) < 64 {
					t.seq = append(t.seq, c)
				}
			case c >= 0x40 && c <= 0x7e:
				if t.Colors && c == 'm' && len(t.seq) >= 2 && len(t.seq) < 64 {
					out = append(append(out, t.seq...), 'm')
				}
				t.state = text
			case c >= 0x20 && c < 0x40:
				t.seq = t.seq[:0] // private or intermediate: not a plain colour
			default:
				t.state = text
			}
		case str:
			switch c {
			case 0x07, 0x9c:
				t.state = text
			case 0x1b:
				t.state = strEsc
			}
		case strEsc:
			if c == '\\' {
				t.state = text
			} else if c != 0x1b {
				t.state = str
			}
		}
	}
	if _, err := t.W.Write(out); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (t *Filter) text(out []byte, c byte) []byte {
	if t.c2 {
		t.c2 = false
		if c >= 0xa0 && c <= 0xbf {
			return append(out, 0xc2, c)
		}
		if c >= 0x80 && c < 0xa0 {
			t.c1(c)
			return out
		}
	} else if t.more > 0 {
		if c >= 0x80 && c <= 0xbf {
			t.more--
			return append(out, c)
		}
		t.more = 0
	}
	if t.cr {
		t.cr = false
		if c != '\n' {
			out = append(out, '\n')
		}
	}
	switch {
	case c == 0x1b:
		t.state = esc
	case c == '\r':
		if t.Colors {
			return append(out, c)
		}
		t.cr = true
	case c < 0x20 && c != '\n' && c != '\t', c == 0x7f:
	case c < 0x80:
		return append(out, c)
	case c < 0xa0:
		t.c1(c)
	case c == 0xc2:
		t.c2 = true
	case c >= 0xc3 && c <= 0xf4:
		t.more = 1
		if c >= 0xe0 {
			t.more++
		}
		if c >= 0xf0 {
			t.more++
		}
		return append(out, c)
	}
	return out
}

// c1 handles the one-byte forms of ESC sequences.
func (t *Filter) c1(c byte) {
	switch c {
	case 0x9b:
		t.state, t.seq = csi, t.seq[:0]
	case 0x90, 0x98, 0x9d, 0x9e, 0x9f:
		t.state = str
	}
}
