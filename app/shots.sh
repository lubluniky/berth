#!/bin/bash
# Takes the pictures of the README again: the real window of build/Berth.app over the made-up fleet `demo`.
#   ./build.sh && ./shots.sh [folder]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# In the open repository the pictures live in docs/img, in the private one still under public/.
OUT="$HERE/../docs/img"
[ ! -d "$HERE/../public" ] || OUT="$HERE/../public/docs/img"
OUT="${1:-$OUT}"
APP="$HERE/build/Berth.app/Contents/MacOS/Berth"
WIDTH=1100
[ -x "$APP" ] || { echo "shots: run ./build.sh first" >&2; exit 1; }
mkdir -p "$OUT"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# shot <name> <theme> <height> [options of the app]
shot() {
  local file="$TMP/app-$1-$2.png" theme="$2" high="$3"
  shift 3
  BERTH_BIN="$HERE/testdata/berth" BERTH_FAKE_MODE=demo BERTH_FAKE_LOG='' BERTH_FAKE_MODE_FILE='' BERTH_FAKE_STATE='' BERTH_SETTINGS='' \
    "$APP" --shot "$file" --after 4 --lang en --theme "$theme" --width "$WIDTH" --height "$high" "$@"
  # Two pixels for a point.
  [ "$(sips -g pixelWidth "$file" | sed -n 's/.*pixelWidth: //p')" = "$((WIDTH * 2))" ] || { echo "shots: $file has a wrong size" >&2; return 1; }
}

jobs=()
for theme in dark light; do
  shot overview "$theme" 1136 & jobs+=($!)
  shot map "$theme" 860 --view map --pick bear-k3m9xa & jobs+=($!)
done
for job in "${jobs[@]}"; do wait "$job" || { echo "shots: not every picture was taken, $OUT is untouched" >&2; exit 1; }; done
# macOS writes an eXIf block into every picture. A public picture carries pixels and nothing else.
python3 - "$TMP"/app-*.png <<'PY'
import struct, sys
for path in sys.argv[1:]:
    data = open(path, "rb").read()
    out, at = data[:8], 8
    while at < len(data):
        end = at + 12 + struct.unpack(">I", data[at:at + 4])[0]
        if data[at + 4:at + 8] not in (b"eXIf", b"tEXt", b"zTXt", b"iTXt", b"tIME"):
            out += data[at:end]
        at = end
    open(path, "wb").write(out)
PY
mv "$TMP"/app-*.png "$OUT/"
ls -l "$OUT"/app-*.png
