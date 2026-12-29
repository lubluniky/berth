#!/bin/bash
# update-blood.sh <version>   builds the app with another Blood and only then replaces the installed one
# update-blood.sh --rollback  swaps the installed app with the previous build
. "$(cd "$(dirname "$0")" && pwd)/common.sh"
HERE="$(cd "$(dirname "$0")" && pwd)"

# take_pins <dir>: makes this folder build with the Blood recorded in <dir>.
take_pins() {
  cp "$1/blood.toolchain" "$HERE/blood.toolchain"
  cp "$1/package.lock" "$HERE/package.lock"
  set_version "$HERE/package.blood" "$(pin "$HERE/blood.toolchain" BLOOD_VERSION)"
}
set_version() { sed -i '' "s/^\( *toolchain: \)\"[^\"]*\"/\1\"$2\"/" "$1"; }

rollback() {
  local target="$APPS/Berth.app" old="$KEEP/previous/Berth.app" aside="$KEEP/previous/Berth.app.swap"
  [ -e "$old" ] || die "there is no previous build"
  is_ours "$old" && codesign --verify --strict "$old" || die "the previous build is damaged, nothing changed"
  if [ -e "$target" ]; then
    is_ours "$target" || die "$target is another program, not touching it"
    rm -rf "$aside"
    mv "$target" "$aside"
  fi
  mv "$old" "$target" || { [ ! -e "$aside" ] || mv "$aside" "$target"; die "nothing changed"; }
  [ ! -e "$aside" ] || mv "$aside" "$old"
  take_pins "$target/Contents/Resources"
  say "Berth is back to the build with Blood $(pin "$HERE/blood.toolchain" BLOOD_VERSION). Run --rollback again to undo"
  tell_running
}

update() {
  local version="$1" work
  [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "usage: update-blood.sh <version> | --rollback"
  wait_for_mac
  local known=""
  [ "$version" != "$(pin "$HERE/blood.toolchain" BLOOD_VERSION)" ] || known="$(pin "$HERE/blood.toolchain" BLOOD_ARCHIVE_SHA256)"
  need_blood "$version" "$known" "$HERE/blood.toolchain"

  # Everything is tried on a copy: until it works, neither this folder nor the app changes.
  WORK="$(mktemp -d)"
  trap 'rm -rf "$WORK"' EXIT
  work="$WORK/app"
  mkdir "$work"
  (cd "$HERE" && tar -cf - --exclude ./build --exclude __pycache__ .) | tar -xf - -C "$work"
  set_version "$work/package.blood" "$version"
  sed -i '' -e "s/^BLOOD_VERSION=.*/BLOOD_VERSION=$version/" \
    -e "s/^BLOOD_ARCHIVE_SHA256=.*/BLOOD_ARCHIVE_SHA256=$(cat "$BLOOD_DIR/.archive-sha256")/" "$work/blood.toolchain"
  # ui, objc and the rest come from the same release as the compiler.
  if [ "$version" != "$(pin "$HERE/blood.toolchain" BLOOD_VERSION)" ]; then
    (cd "$work" && BLOOD_TOOLCHAIN="$version" "$BLOOD_DIR/blood" pkg update) || die "libraries of Blood $version are not there. The installed app is untouched"
  fi
  make_app "$work" "$version" || die "Blood $version doesn't build a working app. The installed app is untouched"
  install_app "$work/build/Berth.app"
  take_pins "$work"
  say "Berth is built with Blood $version. Commit blood.toolchain, package.blood and package.lock. To go back: $0 --rollback"
}

case "${1:-}" in
  --rollback) rollback ;;
  *) update "${1:-}" ;;
esac
