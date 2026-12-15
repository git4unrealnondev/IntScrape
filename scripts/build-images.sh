#!/usr/bin/env bash
# Build the IntScrape daemon image and the webui image in one step.
#
# Defaults assume the webui repo sits next to this one
# (<repo>/../webui-Rusthydrus); override with INTSCRAPE_CONTEXT /
# WEBUI_CONTEXT. Host cargo/target/sccache caches under
# ~/.cache/intscrape/ are mounted into the builds so rebuilds only compile
# what changed. Image tags can be overridden (API_IMAGE / WEBUI_IMAGE),
# e.g. to test-build without replacing the live tags.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
INTSCRAPE_CONTEXT="${INTSCRAPE_CONTEXT:-$(cd "$SCRIPT_DIR/.." && pwd)}"
WEBUI_CONTEXT="${WEBUI_CONTEXT:-$INTSCRAPE_CONTEXT/../webui-Rusthydrus}"
API_IMAGE="${API_IMAGE:-localhost/intscrape:latest}"
WEBUI_IMAGE="${WEBUI_IMAGE:-localhost/webui:latest}"

CACHE_ROOT="${INTSCRAPE_CACHE_ROOT:-$HOME/.cache/intscrape}"
CARGO_CACHE="${CARGO_CACHE:-$CACHE_ROOT/cargo}"
TARGET_CACHE="${TARGET_CACHE:-$CACHE_ROOT/target}"
SCCACHE_CACHE="${SCCACHE_CACHE:-$CACHE_ROOT/sccache}"
WEBUI_TARGET_CACHE="${WEBUI_TARGET_CACHE:-$CACHE_ROOT/webui-target}"
JOBS="${CARGO_BUILD_JOBS:-$(nproc)}"

mkdir -p "$CARGO_CACHE" "$TARGET_CACHE" "$SCCACHE_CACHE" "$WEBUI_TARGET_CACHE"

BUILD_REVISION="unknown"
if git -C "$INTSCRAPE_CONTEXT" rev-parse --git-dir >/dev/null 2>&1; then
    git -C "$INTSCRAPE_CONTEXT" pull
    BUILD_REVISION="$(git -C "$INTSCRAPE_CONTEXT" rev-parse HEAD)"
fi

if git -C "$WEBUI_CONTEXT" rev-parse --git-dir >/dev/null 2>&1; then
    git -C "$WEBUI_CONTEXT" pull
fi

echo "Building $API_IMAGE from $INTSCRAPE_CONTEXT ($BUILD_REVISION, jobs=$JOBS)..."
podman build \
  --volume "$CARGO_CACHE:/cargo:Z" \
  --volume "$TARGET_CACHE:/src/target:Z" \
  --volume "$SCCACHE_CACHE:/cache/sccache:Z" \
  --build-arg "BUILD_REVISION=$BUILD_REVISION" \
  --build-arg "CARGO_BUILD_JOBS=$JOBS" \
  --tag "$API_IMAGE" \
  "$INTSCRAPE_CONTEXT"

if [ -d "$WEBUI_CONTEXT" ]; then
    echo "Building $WEBUI_IMAGE from $WEBUI_CONTEXT (jobs=$JOBS)..."
    # The webui manifest path-depends on ../IntScrape ({generated/client,
    # libs/shared_types}); mounting this checkout at /IntScrape satisfies
    # those paths inside the builder without widening the build context.
    podman build \
      --volume "$WEBUI_TARGET_CACHE:/work/target:Z" \
      --volume "$INTSCRAPE_CONTEXT:/IntScrape:ro,Z" \
      --build-arg "CARGO_BUILD_JOBS=$JOBS" \
      --tag "$WEBUI_IMAGE" \
      "$WEBUI_CONTEXT"
else
    echo "Skipping webui image: $WEBUI_CONTEXT not found."
fi

echo "Done: $API_IMAGE${WEBUI_IMAGE:+ and $WEBUI_IMAGE}"
