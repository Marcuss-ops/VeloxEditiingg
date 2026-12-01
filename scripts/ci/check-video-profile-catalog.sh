#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
HEADER="../RemoteCodex/native/video-engine-cpp/include/velox/core/canonical_video_profile_data_generated.hpp"

cd "$REPO_ROOT/shared"
go run ./contract/cmd/video-profile-gen -output "$HEADER" -check

cxx="${CXX:-c++}"
if ! command -v "$cxx" >/dev/null 2>&1; then
    printf 'check-video-profile-catalog: C++ compiler %q is required\n' "$cxx" >&2
    exit 2
fi
tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
cat >"$tmpdir/profile_check.cpp" <<'CPP'
#include "velox/core/canonical_video_profile_data_generated.hpp"

int main() {
    using velox::core::profile_catalog::kFmp4StreamV1;
    using velox::core::profile_catalog::kProgressiveV1;
    return kProgressiveV1.width > 0 && kFmp4StreamV1.time_base_den > 0 ? 0 : 1;
}
CPP
"$cxx" -std=c++20 -Wall -Wextra -Werror \
    -I"$REPO_ROOT/RemoteCodex/native/video-engine-cpp/include" \
    "$tmpdir/profile_check.cpp" -o "$tmpdir/profile_check"
"$tmpdir/profile_check"

printf 'canonical video profile projection freshness: OK\n'
