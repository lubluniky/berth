#!/bin/bash
# Builds build/Berth.app with the pinned Blood. With --install also puts it into ~/Applications.
. "$(cd "$(dirname "$0")" && pwd)/common.sh"
HERE="$(cd "$(dirname "$0")" && pwd)"
case "${1:-}" in ""|--install) ;; *) die "usage: build.sh [--install]" ;; esac

wait_for_mac
VERSION="$(pin "$HERE/blood.toolchain" BLOOD_VERSION)"
need_blood "$VERSION" "$(pin "$HERE/blood.toolchain" BLOOD_ARCHIVE_SHA256)" "$HERE/blood.toolchain"
make_app "$HERE" "$VERSION" || die "not built"
say "Built $HERE/build/Berth.app with Blood $VERSION"
[ "${1:-}" != "--install" ] || install_app "$HERE/build/Berth.app"
