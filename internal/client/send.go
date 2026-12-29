package client

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/tree"
)

// Most of a tree is the same in every task. A server keeps the pieces of all trees under their
// sha256, and only those that are missing travel: see tree.Piece, tree.Store and sendTrees.
//
// When it does not do that, because it is older or has no room for it, the box has the package
// cache of its project at /cache, with a store of its own. The helper in the box does all of it
// in one go. A still older agent has no such helper. There a script in the box does the same
// for large files only, and the small ones travel every time. Both use the same store.
//
// Any task of the project can write to that cache, so what comes from it is checked in
// its final place. If anything is wrong, the whole tree is sent as before; it replaces
// whatever the first try has left.
var storeDir = "/cache/.berth/files"

const (
	// A kernel takes 128 KB as one argument.
	maxScript = 90 << 10
	// Below this the extra questions take longer than the files.
	minLarge = 1 << 20
	// More pieces than this make too long a question.
	maxPieces = 200_000
)

// send brings the checked tree into a box.
func (o *RunOptions) send(ctx context.Context, c *Conn, id string, clean bool) error {
	start := time.Now()
	fi, err := o.snapshot.Stat()
	if err != nil {
		return err
	}
	if cmp.Or(o.cacheKey, o.treesKey) != "" && os.Getenv("BERTH_SEND_ALL") == "" {
		sent, err := o.sendTrees(ctx, c, id, clean)
		if api.CodeOf(err) == "unsupported" {
			before := sent
			sent, err = o.sendPieces(ctx, c, id, clean)
			if api.CodeOf(err) == "unsupported" && o.cacheKey != "" {
				err = errNotWorth
				if known := o.storable(); known != nil {
					sent, err = o.sendMissing(ctx, c, id, known, clean)
				}
			}
			sent += before
		}
		if err == nil {
			if !o.Quiet {
				note("sent %s instead of %s in %s", human(sent), human(fi.Size()), time.Since(start).Round(100*time.Millisecond))
			}
			return nil
		}
		if ctx.Err() != nil || errors.Is(err, ErrLink) || api.CodeOf(err) == "not-found" {
			return err
		}
		if err != errNotWorth {
			note("sending the whole tree: %v", err)
		}
	}
	if err := pushFile(ctx, c, id, "tree", "", io.NewSectionReader(o.snapshot, 0, fi.Size()), clean); err != nil {
		return err
	}
	if !o.Quiet {
		note("sent %s in %s", human(fi.Size()), time.Since(start).Round(100*time.Millisecond))
	}
	return nil
}

// errNotWorth says that there is too little, or too much, to ask about.
var errNotWorth = errors.New("not worth asking")

// sendPieces asks which pieces the server has and sends the rest. It returns how many bytes
// travelled.
func (o *RunOptions) sendPieces(ctx context.Context, c *Conn, id string, clean bool) (int64, error) {
	var ask strings.Builder
	size := int64(0)
	for _, p := range o.pieces {
		size += p.Size
		ask.WriteString(p.Sum + "\n")
	}
	if size < minLarge || len(o.pieces) > maxPieces {
		return 0, errNotWorth
	}
	var got api.Pieces
	actx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	res, err := c.do(actx, "POST", "/v1/box/"+id+"/pieces"+o.trees("?"), strings.NewReader(ask.String()))
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&got); err != nil {
		return 0, err
	}
	if len(got.Have) != len(o.pieces) {
		return 0, fmt.Errorf("%s answered for %d of %d pieces", c.Server.Name, len(got.Have), len(o.pieces))
	}
	have := map[string]bool{}
	for i, p := range o.pieces {
		have[p.Sum] = got.Have[i] == '1'
	}
	return o.sendPart(ctx, c, id, "pieces", o.trees("&"), clean, func(w io.Writer, r io.Reader) error { return tree.Thin(w, r, o.pieces, have) })
}

// sendPart sends what thin leaves of the tree. more goes to the end of the address.
func (o *RunOptions) sendPart(ctx context.Context, c *Conn, id, where, more string, clean bool, thin func(w io.Writer, r io.Reader) error) (int64, error) {
	fi, err := o.snapshot.Stat()
	if err != nil {
		return 0, err
	}
	part, err := tempFile()
	if err != nil {
		return 0, err
	}
	defer part.Close()
	if err := thin(part, io.NewSectionReader(o.snapshot, 0, fi.Size())); err != nil {
		return 0, err
	}
	size, err := part.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	b := newBusy(io.NewSectionReader(part, 0, size), func() {
		if !o.Quiet {
			note("waiting for %s to lay out the tree: they take turns there", c.Server.Name)
		}
	})
	defer b.stop()
	return size, pushFile(ctx, c, id, where, more, b, clean)
}

// trees names the store of the project for a box that has a cache of its own. An older agent
// does not look at it: it finds nothing in the box, and everything travels.
func (o *RunOptions) trees(sep string) string {
	if o.cacheKey != "" || o.treesKey == "" {
		return ""
	}
	return sep + "store=" + o.treesKey
}

// storable picks the files that a script looks for on an older server, the largest first.
func (o *RunOptions) storable() []tree.File {
	l := slices.Clone(o.large)
	slices.SortFunc(l, func(a, b tree.File) int {
		return cmp.Or(cmp.Compare(b.Size, a.Size), cmp.Compare(a.Path, b.Path))
	})
	size, script := int64(0), 0
	for i, f := range l {
		if script += len(placeLine("take", f)); script > maxScript {
			l = l[:i]
			break
		}
		size += f.Size
	}
	if size < minLarge {
		return nil
	}
	return l
}

func (o *RunOptions) sendMissing(ctx context.Context, c *Conn, id string, large []tree.File, clean bool) (int64, error) {
	out, err := helperOutput(ctx, c, id, askScript(large))
	if err != nil {
		return 0, err
	}
	have, skip := map[string]bool{}, map[string]bool{}
	for _, h := range strings.Fields(out) {
		have[h] = true
	}
	for _, f := range large {
		if have[f.Sum] {
			skip[f.Path] = true
		}
	}
	size, err := o.sendPart(ctx, c, id, "tree", "", clean, func(w io.Writer, r io.Reader) error { return tree.Without(w, r, skip) })
	if err != nil {
		return 0, err
	}
	if _, err := helperOutput(ctx, c, id, placeScript(large, have)); err != nil {
		return 0, err
	}
	return size, nil
}

// askScript prints the sums that the store has. Those it names are in use again, which
// keeps them from being cleaned up.
func askScript(l []tree.File) string {
	var b strings.Builder
	b.WriteString("command -v sha256sum >/dev/null || { echo 'the image has no sha256sum'; exit 3; }\n" +
		// Another task of the project may have put a link there, and it could lead into the tree.
		"[ ! -L " + storeDir + " ] && [ ! -L " + path.Dir(storeDir) + " ] || { echo 'the store is a link'; exit 3; }\n" +
		"mkdir -p " + storeDir + " && cd " + storeDir + " || exit 3\n" +
		"touch -d @1 .probe-$$ && rm -f .probe-$$ || { echo 'nothing can be kept on the server'; exit 3; }\nfor h in")
	seen := map[string]bool{}
	for _, f := range l {
		if !seen[f.Sum] {
			seen[f.Sum] = true
			b.WriteString(" " + f.Sum)
		}
	}
	b.WriteString("; do if [ -f $h ] && touch $h; then echo $h; fi; done\n")
	return b.String()
}

func placeLine(verb string, f tree.File) string {
	// The mode is the one that unpacking gives.
	return fmt.Sprintf("%s %s %o %d %s\n", verb, f.Sum, (f.Mode|0o600)&^0o022, f.Unix, quote("./"+f.Path))
}

// placeScript puts the files that were on the server into the tree, and those that have
// just come into the store. Several tasks may do so at once: a file gets its name when it
// is complete. A store that cannot be written costs time later, not the task.
func placeScript(l []tree.File, have map[string]bool) string {
	var b strings.Builder
	b.WriteString("d=" + storeDir + `; bad=0; new=0
take() {
  if mkdir -p "${4%/*}" && rm -rf "$4" && cp "$d/$1" "$4"; then
    if [ "$(sha256sum < "$4")" = "$1  -" ]; then
      chmod "$2" "$4" && touch -d "@$3" "$4" && return
    else
      rm -f "$d/$1"
    fi
  fi
  echo "$4 did not come whole from the server"; bad=1
}
keep() {
  [ -f "$d/$1" ] && return
  new=1; t="$d/.new-$1-$$"
  { cp "$4" "$t" && mv "$t" "$d/$1"; } 2>/dev/null || rm -f "$t"
}
`)
	for _, f := range l {
		if have[f.Sum] {
			b.WriteString(placeLine("take", f))
		} else {
			b.WriteString(placeLine("keep", f))
		}
	}
	// Three days without use, or more than 1 GB newer than it (an eighth of a small
	// cache, which package managers need too): gone. The dots are halves
	// that a killed task has left.
	b.WriteString(`if [ $new = 1 ]; then
  find "$d" -type f \( -mtime +2 -o -name '.*' -mmin +60 \) -exec rm -f {} + 2>/dev/null
  max=$(df -Pk "$d" | awk 'NR == 2 { m = $2 * 128; print m < 1073741824 ? m : 1073741824 }')
  ls -lt "$d" 2>/dev/null | awk -v max="${max:-1073741824}" '{ s += $5; if (s > max + 0) print $NF }' | while read -r f; do rm -f "$d/$f"; done
fi
exit $bad
`)
	return b.String()
}

// tempFile is a file that no crash can leave behind: it loses its name at once.
func tempFile() (*os.File, error) {
	dir, err := cacheDir()
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, "tree-*.tgz")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
