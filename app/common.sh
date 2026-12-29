# Shared by build.sh and update-blood.sh. Not a program.
set -euo pipefail

# Where toolchains live. Never the system, never the shell profile.
BLOOD_ROOT="${BERTH_BLOOD_ROOT:-$HOME/Library/Caches/berth-blood}"
APPS="${BERTH_APPS_DIR:-$HOME/Applications}"
KEEP="${BERTH_KEEP_DIR:-$HOME/Library/Application Support/Berth}"
# The only place with the identifier of the app: Info.plist gets it from here, the app asks its bundle.
BUNDLE_ID="io.github.lubluniky.berth"

say() { printf '%s\n' "$*"; }
die() { printf 'berth app: %s\n' "$*" >&2; exit 1; }

# pin <file> <key>
pin() { sed -n "s/^$2=//p" "$1" | head -n 1; }

# BERTH_WAIT_FOR is a command whose last line starts with "ok" when this Mac has room for a build.
# Without it a build starts at once.
wait_for_mac() {
  [ -n "${BERTH_WAIT_FOR:-}" ] || return 0
  local i said
  for i in $(seq 1 20); do
    said="$(bash -c "$BERTH_WAIT_FOR" 2>&1 | tail -n 1 || true)"
    case "$said" in ok*) return 0 ;; esac
    say "The Mac is busy, waiting ($i of 20): $said"
    sleep 30
  done
  die "the Mac stayed busy for 10 minutes, nothing was built"
}

# need_blood <version> <archive sha256 or empty> <pin file>: leaves the compiler's folder in BLOOD_DIR.
need_blood() {
  local version="$1" sha="$2" pins="$3" got tmp
  [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "not a version: $version"
  BLOOD_DIR="$BLOOD_ROOT/toolchains/v$version"
  if [ ! -x "$BLOOD_DIR/blood" ]; then
    tmp="$(mktemp -d)"
    curl -fsSL --proto '=https' -m 60 -o "$tmp/install.sh" \
      "https://raw.githubusercontent.com/anomalyco/blood/$(pin "$pins" BLOOD_INSTALLER_TAG)/tools/install/install.sh" \
      || { rm -rf "$tmp"; die "can't download the installer"; }
    if [ "$(shasum -a 256 "$tmp/install.sh" | cut -d ' ' -f 1)" != "$(pin "$pins" BLOOD_INSTALLER_SHA256)" ]; then
      rm -rf "$tmp"
      die "the installer is not the one that was read, nothing was run"
    fi
    # The installer checks the archive against the release's SHA256SUMS.txt before unpacking.
    sh "$tmp/install.sh" --version "$version" --root "$BLOOD_ROOT" --no-default \
      || { rm -rf "$tmp"; die "Blood $version was not installed"; }
    rm -rf "$tmp"
  fi
  got="$(cat "$BLOOD_DIR/.archive-sha256")"
  [ -z "$sha" ] || [ "$got" = "$sha" ] || die "Blood $version came from another archive: $got"
}

# Every word the window says stands in lang.blood, and lang_tests.blood says it in both languages.
check_words() {
  local src="$1" stray phrase ok=0
  # The first byte of a Cyrillic letter, whatever the locale is.
  stray="$(LC_ALL=C grep -ln $'[\xd0\xd1]' "$src"/*.blood | grep -v -e '/lang\.blood$' -e '_tests\.blood$' || true)"
  [ -z "$stray" ] || { say "Russian words outside of lang.blood: $stray"; ok=1; }
  for phrase in $(sed -n 's/^pub fn Lang\.\([a-z_]*\)(.*/\1/p' "$src/lang.blood"); do
    grep -q "l\.$phrase(" "$src/lang_tests.blood" || { say "lang_tests.blood never says Lang.$phrase"; ok=1; }
  done
  return $ok
}

# make_app <source dir> <version>: tests, builds and tries out <source dir>/build/Berth.app.
make_app() {
  local src="$1" version="$2" app
  app="$src/build/Berth.app"
  export BLOOD_TOOLCHAIN="$version"
  local blood="$BLOOD_DIR/blood"
  # On a clean machine the libraries of package.lock aren't there yet. Their hashes are checked.
  check_words "$src/src" || return 1
  (cd "$src" && "$blood" pkg fetch && "$blood" check src/ && "$blood" test) || return 1
  rm -rf "$src/build"
  mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources"
  (cd "$src" && "$blood" build berthapp.main --release -o "$app/Contents/MacOS/Berth") || return 1
  sed -e "s/@BLOOD@/$version/" -e "s/@BUNDLE_ID@/$BUNDLE_ID/" "$src/bundle/Info.plist" > "$app/Contents/Info.plist"
  plutil -lint -s "$app/Contents/Info.plist" || return 1
  cp "$src/bundle/Berth.icns" "$src/blood.toolchain" "$src/package.lock" "$app/Contents/Resources/"
  cp -R "$src/bundle/fonts" "$app/Contents/Resources/fonts"
  # Parts of Blood are inside the app, so its license and notices are too.
  mkdir "$app/Contents/Resources/licenses"
  cp "$BLOOD_DIR/LICENSE" "$app/Contents/Resources/licenses/Blood-LICENSE.txt" || return 1
  cp "$BLOOD_DIR/THIRD-PARTY-NOTICES.md" "$app/Contents/Resources/licenses/Blood-THIRD-PARTY-NOTICES.md" || return 1
  codesign --force --sign - --identifier "$BUNDLE_ID" "$app" 2>/dev/null || return 1
  try_app "$app" "$src" || return 1
}

# The bundle starts, talks to a made-up berth and draws a picture. No window appears.
try_app() {
  local app="$1" src="$2" shot
  codesign --verify --strict "$app" || return 1
  shot="$src/build/try.png"
  BERTH_BIN="$src/testdata/berth" BERTH_FAKE_MODE=calm BERTH_FAKE_LOG= BERTH_FAKE_MODE_FILE= BERTH_FAKE_STATE= \
    "$app/Contents/MacOS/Berth" --shot "$shot" --after 3 --theme dark --lang en || return 1
  [ "$(stat -f %z "$shot" 2>/dev/null || echo 0)" -gt 50000 ] || { say "The app drew nothing"; return 1; }
}

is_ours() { [ "$(plutil -extract CFBundleIdentifier raw "$1/Contents/Info.plist" 2>/dev/null)" = "$BUNDLE_ID" ]; }

# install_app <new.app>: the current build becomes the previous one, in two renames.
install_app() {
  local new="$1" target="$APPS/Berth.app" old="$KEEP/previous/Berth.app" staged="$APPS/.Berth.app.new"
  [ ! -e "$target" ] || is_ours "$target" || die "$target is another program, not touching it"
  mkdir -p "$APPS" "$KEEP/previous"
  rm -rf "$staged"
  ditto "$new" "$staged"
  codesign --verify --strict "$staged" || { rm -rf "$staged"; die "the copy is damaged, the installed app is untouched"; }
  if [ -e "$target" ]; then
    rm -rf "$old"
    mv "$target" "$old"
  fi
  mv "$staged" "$target" || { [ ! -e "$old" ] || mv "$old" "$target"; die "not installed, the old app is back"; }
  say "Installed $target"
  tell_running
}

tell_running() {
  if pgrep -f "$APPS/Berth.app/Contents/MacOS/Berth" >/dev/null; then
    say "Berth is running: quit and open it again to see the new build"
  fi
}
