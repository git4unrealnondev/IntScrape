# syntax=docker/dockerfile:1

# Pinned base image + frozen Arch snapshot: without these, every rebuild
# re-pulls a floating archlinux:base and `pacman -Syu` re-upgrades the whole
# OS (slow, and a random upstream package change can break the build).
# Bump both together (digest from `podman images --digests`, snapshot a
# recent complete day from https://archive.archlinux.org/repos/).
ARG BASE_IMAGE=archlinux:base@sha256:41533ff3bb032b592d715e3b9cb77853bb2135778af096eb618cec6e80eac08c
ARG ARCH_SNAPSHOT=2026/12/14

FROM ${BASE_IMAGE} AS chef

WORKDIR /src

# Pin the Rust toolchain so image builds are reproducible instead of floating
# with the rolling `rust` pacman package. Bump this to track new releases.
#
# IMPORTANT: this must stay in sync with the cargo version that generated the
# committed Cargo.lock (locally: `cargo --version`). A newer cargo can resolve
# dependencies differently and then refuses `--locked` builds with
# "cannot update the lock file ... because --locked was passed". When bumping,
# regenerate the lock with the new toolchain (`cargo +<new> check`) in the same
# change.
#
# The `minimal` profile skips optional components, but rustfmt must be pulled
# in explicitly: the `export_ipc` proc macro shells out to `rustfmt` to format
# the generated client code, so building without it fails with
# "'rustfmt' is not installed for the toolchain ...".
ARG RUST_VERSION=1.97.1

# Install the native dependencies required by the workspace from the frozen
# Arch snapshot (`pacman -Sy` against the snapshot repo, no full upgrade),
# then — in its own layer below, so toolchain bumps don't redo the OS
# packages — the pinned Rust toolchain. cargo-chef and sccache come from
# elsewhere: chef as a prebuilt binary (compiling it from source via
# `cargo install` was minutes of every cold build) and sccache from pacman
# (the build script mounts a host cache at /cache/sccache so rebuilds on
# this machine skip recompiling unchanged crates entirely).
ARG ARCH_SNAPSHOT
RUN <<'EOF'
printf 'Server = https://archive.archlinux.org/repos/%s/$repo/os/$arch\n' "${ARCH_SNAPSHOT}" > /etc/pacman.d/mirrorlist
pacman -Sy --noconfirm \
    base-devel \
    ca-certificates \
    clang \
    cmake \
    curl \
    ffmpeg \
    git \
    libbluray \
    openssl \
    pkgconf \
    sccache \
    sqlite \
    && pacman -Scc --noconfirm
EOF

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
        | sh -s -- -y --profile minimal --default-toolchain "${RUST_VERSION}" \
            --component rustfmt

COPY --from=lukemathwalker/cargo-chef:latest /usr/local/cargo/bin/cargo-chef /root/.cargo/bin/cargo-chef

ENV PATH="/root/.cargo/bin:${PATH}" \
    RUSTC_WRAPPER=sccache \
    SCCACHE_DIR=/cache/sccache

FROM chef AS planner
COPY . .

RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /src/recipe.json recipe.json

# Build dependencies only - this is the caching Docker layer! Source edits in
# the COPY below do not recompile it as long as Cargo.lock/manifests are
# unchanged.
ARG CARGO_BUILD_JOBS=
RUN <<'EOF'
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-$(nproc)}"
cargo chef cook --release --recipe-path recipe.json
EOF
COPY . .
ARG BUILD_REVISION=unknown

# Build the whole workspace: every dependency was already compiled by
# cargo-chef into the shared target directory, so only workspace crates compile
# here. INTSCRAPE_SKIP_PLUGIN_BUILD=1 makes build.rs a no-op (the workspace
# build already emits the plugin .so files into target/release), which avoids a
# second full dependency-graph build that a build-script-invoked cargo would
# otherwise need in its separate target directory.
#
# --locked pins the build to the committed Cargo.lock. If the build context
# ships a stale or missing lock (e.g. a server checkout with local lock
# changes), fall back to letting cargo resolve from the manifests so the image
# can still be built, and say so loudly.
RUN <<'EOF'
set -eu
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-$(nproc)}"

echo "Building revision ${BUILD_REVISION}"
rm -rf compiled_plugins bin

if ! INTSCRAPE_SKIP_PLUGIN_BUILD=1 cargo build --release --locked --workspace; then
    echo "warning: Cargo.lock did not match the manifests in this build context; building without --locked" >&2
    INTSCRAPE_SKIP_PLUGIN_BUILD=1 cargo build --release --workspace
fi

mkdir -p bin compiled_plugins
cp target/release/intscrape bin/intscrape
for plugin_dir in plugins/*/; do
    crate_name="$(basename "$plugin_dir" | tr '-' '_')"
    if [ -f "target/release/lib${crate_name}.so" ]; then
        cp "target/release/lib${crate_name}.so" compiled_plugins/
    else
        echo "warning: expected target/release/lib${crate_name}.so" >&2
    fi
done
test -n "$(find compiled_plugins -maxdepth 1 -type f -name '*.so' -print -quit)"

# Scratch-runtime closure: copy every shared library the binary + plugins
# actually link (transitively, via ldd) plus the glibc loader and the CA
# bundle, so the final image needs no OS userspace or package manager.
mkdir -p /runtime-root
{
    ldd bin/intscrape compiled_plugins/*.so 2>/dev/null | awk '/=> \//{print $3} /^\//{print $1}'
    echo /lib64/ld-linux-x86-64.so.2
} | sort -u | while read -r lib; do
    mkdir -p "/runtime-root$(dirname "$lib")"
    cp -L "$lib" "/runtime-root$lib"
done
mkdir -p /runtime-root/etc/ssl/certs /runtime-root/tmp
cp /etc/ssl/certs/ca-certificates.crt /runtime-root/etc/ssl/certs/ca-certificates.crt
# Account databases: some libraries (Arti in tor-serve) resolve uids/gids
# through them and fail hard when absent.
cp /etc/passwd /etc/group /runtime-root/etc/
cp /etc/nsswitch.conf /runtime-root/etc/ 2>/dev/null || true
EOF

FROM scratch
WORKDIR /app

ARG BUILD_REVISION=unknown
LABEL org.opencontainers.image.revision=$BUILD_REVISION

COPY --from=builder /runtime-root/ /
COPY --from=builder /src/bin/intscrape /app/intscrape
COPY --from=builder /src/compiled_plugins /app/compiled_plugins

ENTRYPOINT ["/app/intscrape"]