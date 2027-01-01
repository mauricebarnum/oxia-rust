# Global Scope ARGs
ARG CARGO_HOME=/root/.cargo
ARG RUSTUP_HOME=/root/.rustup
ARG HOME=/root
ARG RUST_VERSION=1.101.0-slim@sha256:80ef3a39857119e38e07dec5b547e64e0834a0454a94786fd3b4addf82d18f97
ARG RUST_VERSION_MSRV=1.100.0
ARG RUST_VERSION_EXTERNAL_TYPES=nightly-2026-03-20
ARG RUST_HOST_TRIPLE=aarch64-unknown-linux-gnu
ARG GO_VERSION=1.27.5@sha256:3e9fdd830830e9c6005d172aefd8a14aa1fd193c9975c6cb244b7810173f6d1a

# ===== 1. Toolchain & Tool Preparers =====
FROM rust:${RUST_VERSION} AS rust-stable-toolchain
RUN rustup component add clippy

FROM golang:${GO_VERSION} AS go-official

FROM rust-stable-toolchain AS cargo-bin-tools
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl
RUN curl -L --proto '=https' --tlsv1.2 -sSf https://raw.githubusercontent.com/cargo-bins/cargo-binstall/main/install-from-binstall-release.sh | bash && \
    cargo binstall -y cargo-deny cargo-nextest sccache

FROM rust-stable-toolchain AS rust-external-types-toolchain
ARG RUST_VERSION_EXTERNAL_TYPES
RUN rustup toolchain install "${RUST_VERSION_EXTERNAL_TYPES}" --profile minimal && \
    cargo +"${RUST_VERSION_EXTERNAL_TYPES}" install cargo-check-external-types

FROM rust-stable-toolchain AS rust-msrv-toolchain
ARG RUST_VERSION_MSRV
ARG RUST_HOST_TRIPLE
RUN rustup toolchain install "${RUST_VERSION_MSRV}" --profile minimal && \
    { test -d "/usr/local/rustup/toolchains/${RUST_VERSION_MSRV}-${RUST_HOST_TRIPLE}" || \
    { echo "ERROR: no toolchain dir for ${RUST_VERSION_MSRV}-${RUST_HOST_TRIPLE}; check RUST_HOST_TRIPLE"; exit 1; }; }

# Nightly + miri. This stage is a leaf: only build-miri and final-filesystem
# consume it. NIGHTLY_STAMP is a cache key supplied by CI (e.g. the nightly
# release date). A new value re-runs this RUN, and every stage below it.
#
# The miri sysroot cache shipped in the final image is validated by cargo-miri
# (rustc-build-sysroot) against a hash that includes the mtime of every file in
# the rust-src tree (directories are currently skipped, but we normalize them
# too in case that changes). rustup stamps those mtimes at extraction time with
# nanosecond precision, but some image exporters (e.g. build-push-action to a
# registry) truncate mtimes to whole seconds, which invalidates the hash and
# forces a sysroot rebuild at test time. So we normalize every rust-src entry's
# mtime to a fixed whole-second timestamp derived from NIGHTLY_STAMP before the
# sysroot is built: truncation then becomes a no-op and the hash matches in the
# published image. The timestamp must be deterministic (not wall-clock) so the
# layer stays byte-identical for a given stamp, and it is applied here — in the
# stage the final image copies the toolchain from — not in build-miri.
#
# The toolchain directory is derived from `rustc --print sysroot` (exactly what
# rustc-build-sysroot's rustc_sysroot_src() does: sysroot + the
# lib/rustlib/src/rust/library suffix, canonicalized), so it survives rustup
# layout or RUSTUP_HOME changes. The literal nightly-${RUST_HOST_TRIPLE} path
# is still asserted below because the downstream COPY --from stages need it as
# a literal.
FROM rust-stable-toolchain AS rust-nightly-miri-toolchain
ARG RUST_HOST_TRIPLE
ARG NIGHTLY_STAMP
RUN if [ -z "${NIGHTLY_STAMP}" ]; then \
    echo "WARNING: NIGHTLY_STAMP not set; this layer will be reused from cache indefinitely"; \
    else \
    echo "nightly stamp: ${NIGHTLY_STAMP}"; \
    fi && \
    rustup toolchain install --profile minimal --allow-downgrade nightly && \
    rustup component add --toolchain nightly miri rust-src && \
    rustc_src_dir="$(rustc +nightly --print sysroot)/lib/rustlib/src/rust/library" && \
    rustc_src_dir="$(readlink -f "${rustc_src_dir}" || echo "${rustc_src_dir}")" && \
    test -d "${rustc_src_dir}" || { echo "ERROR: no rust-src library dir at ${rustc_src_dir}"; exit 1; } && \
    sysroot_mtime="$(date -u -d "${NIGHTLY_STAMP:-1970-01-01T00:00:00Z}" +%s 2>/dev/null || true)" && \
    sysroot_mtime="${sysroot_mtime:-0}" && \
    echo "normalizing rust-src mtimes in ${rustc_src_dir} to epoch ${sysroot_mtime}" && \
    find "${rustc_src_dir}" -exec touch -d "@${sysroot_mtime}" {} + && \
    cargo +nightly miri setup --print-sysroot && \
    { test -d "/usr/local/rustup/toolchains/nightly-${RUST_HOST_TRIPLE}" || \
    { echo "ERROR: no toolchain dir for nightly-${RUST_HOST_TRIPLE}; check RUST_HOST_TRIPLE"; exit 1; }; } && \
    rustc +nightly -vV > /etc/rust-nightly-version

# ===== 2. OS Base Stage =====
FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd AS os-base
ARG CARGO_HOME
ARG RUSTUP_HOME
ARG RUST_VERSION_EXTERNAL_TYPES
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    apt-get update && apt-get install -y \
    build-essential ca-certificates curl git git-restore-mtime gnupg jq libssl-dev \
    pkg-config protobuf-compiler python3 python3-git python3-pip unzip zstd \
    && curl -fsSL https://deb.nodesource.com/setup_24.x | bash - \
    && apt-get install -y nodejs

# ===== 3. Go Builder =====
FROM os-base AS go-builder
COPY --from=go-official /usr/local/go /usr/local/go
ENV PATH=/usr/local/go/bin:$PATH

COPY ext/oxia/cmd /src/cmd
RUN --mount=type=cache,target=/tmp/gocache \
    GOPROXY=off GOCACHE=/tmp/gocache \
    go -C /src/cmd build -mod=vendor -o /tmp/oxia

# ===== 4. Tooling and Code Base Context Staging =====
FROM os-base AS tooling-base
ARG REPO_NAME=oxia-rust
ARG CARGO_HOME
ARG RUSTUP_HOME
ARG HOME
ARG RUSTFLAGS
ARG RUST_VERSION_EXTERNAL_TYPES

ENV CARGO_HOME=${CARGO_HOME} \
    RUSTUP_HOME=${RUSTUP_HOME} \
    CARGO_TARGET_DIR=${HOME}/deps/target \
    RUSTFLAGS="${RUSTFLAGS}" \
    RUSTC_WRAPPER="sccache" \
    SCCACHE_DIR="${HOME}/.cache/sccache" \
    PATH=${CARGO_HOME}/bin:${RUSTUP_HOME}/bin:$PATH

COPY --from=rust-nightly-miri-toolchain /usr/local/rustup ${RUSTUP_HOME}
COPY --from=rust-external-types-toolchain /usr/local/rustup ${RUSTUP_HOME}
COPY --from=rust-nightly-miri-toolchain /usr/local/cargo ${CARGO_HOME}
COPY --from=rust-external-types-toolchain /usr/local/cargo ${CARGO_HOME}
COPY --from=cargo-bin-tools /usr/local/cargo ${CARGO_HOME}
COPY --from=go-builder /tmp/oxia ${CARGO_HOME}/bin/oxia

WORKDIR /__w/${REPO_NAME}/${REPO_NAME}

FROM tooling-base AS cargo-fetch
COPY Cargo.toml Cargo.lock ./
COPY client/Cargo.toml client/Cargo.toml
COPY cmd/Cargo.toml cmd/Cargo.toml
COPY common/Cargo.toml common/Cargo.toml
COPY common/build.rs common/build.rs
COPY oxia-bin-util/Cargo.toml oxia-bin-util/Cargo.toml
COPY oxia-bin-util/build.rs oxia-bin-util/build.rs
RUN mkdir -p client/src client/benches cmd/src common/src oxia-bin-util/src && \
    touch client/src/lib.rs \
    client/benches/shard_lookup.rs \
    client/benches/channel_pool.rs \
    cmd/src/main.rs \
    common/src/lib.rs \
    oxia-bin-util/src/lib.rs && \
    cargo fetch --locked

FROM cargo-fetch AS source-context
COPY . .

# ===== 5a. Parallel Builder: CI Profile =====
FROM source-context AS build-ci
# Added sharing=locked to serialize access to the same cache mount safely if built concurrently
RUN --mount=type=cache,target=/root/.cache/sccache,sharing=locked \
    cargo build --profile ci --all-targets --features metrics --frozen && \
    cargo clippy --profile ci --no-deps --all-targets --features metrics --frozen -- -D warnings

# ===== 5b. Parallel Builder: CI-Debug Profile =====
FROM source-context AS build-ci-debug
# Added sharing=locked to prevent compiler-cache race mutations
RUN --mount=type=cache,target=/root/.cache/sccache,sharing=locked \
    cargo build --profile ci-debug --all-targets --features metrics --frozen && \
    cargo clippy --profile ci-debug --no-deps --all-targets --features metrics --frozen -- -D warnings

# ===== 5c. Parallel Builder: Miri Targets (nightly attaches here) =====
FROM source-context AS build-miri
ARG RUST_HOST_TRIPLE
ARG HOME
# Match the final image so cargo-miri resolves the same sysroot location.
ENV XDG_CACHE_HOME=${HOME}/.cache
COPY --from=rust-nightly-miri-toolchain \
    /usr/local/rustup/toolchains/nightly-${RUST_HOST_TRIPLE} \
    ${RUSTUP_HOME}/toolchains/nightly-${RUST_HOST_TRIPLE}

# Build the miri sysroot explicitly and online, from a neutral directory so
# workspace .cargo/config.toml (e.g. vendored sources) does not apply. The
# nightly stage no longer pre-populates CARGO_HOME with std's dependencies,
# so the --frozen build below cannot be relied on to fetch them.
RUN cd /tmp && env -u RUSTC_WRAPPER cargo +nightly miri setup --print-sysroot

RUN env -u RUSTC_WRAPPER \
    MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check -Zmiri-disable-isolation" \
    cargo +nightly miri nextest run --package mauricebarnum-oxia-client --features metrics --frozen --no-run

# Keep Miri dependency and sysroot warmup, but do not ship local workspace
# artifacts. They are path-sensitive and must be rebuilt in the validation
# checkout that runs cargo-miri. Let Cargo remove every artifact associated
# with workspace packages, including build-script outputs and fingerprints.
FROM build-miri AS build-miri-final-artifacts
RUN cargo +nightly clean \
    --target-dir "${CARGO_TARGET_DIR}/miri" \
    --target "$(rustc +nightly -vV | sed -n 's/^host: //p')" \
    --workspace

FROM source-context AS final-cargo-home
RUN rm -f "${CARGO_HOME}/bin/cargo-binstall"

#
# ===== 6. Final Filesystem Assembly (The Fan-In) =====
FROM scratch AS final-filesystem
ARG CARGO_HOME
ARG RUSTUP_HOME
ARG RUST_HOST_TRIPLE
ARG RUST_VERSION_MSRV

COPY --from=os-base / /
COPY --from=final-cargo-home ${CARGO_HOME} ${CARGO_HOME}
COPY --from=source-context ${RUSTUP_HOME} ${RUSTUP_HOME}
# MSRV toolchain is copied from its own leaf stage so changing RUST_VERSION_MSRV
# does not invalidate cargo-fetch, build-ci, build-ci-debug, or build-miri.
COPY --from=rust-msrv-toolchain \
    /usr/local/rustup/toolchains/${RUST_VERSION_MSRV}-${RUST_HOST_TRIPLE} \
    ${RUSTUP_HOME}/toolchains/${RUST_VERSION_MSRV}-${RUST_HOST_TRIPLE}
# Nightly toolchain goes in after the stable rustup dir; record which nightly it is.
COPY --from=rust-nightly-miri-toolchain \
    /usr/local/rustup/toolchains/nightly-${RUST_HOST_TRIPLE} \
    ${RUSTUP_HOME}/toolchains/nightly-${RUST_HOST_TRIPLE}
COPY --from=rust-nightly-miri-toolchain /etc/rust-nightly-version /etc/rust-nightly-version
COPY build/cargo-config.toml ${CARGO_HOME}/config.toml

# FIX: Isolated graph paths. Instead of importing the shared parent directory,
# pull isolated explicit leaf-node profile subdirectories to eliminate graph collisions.
COPY --from=build-ci       /root/deps/target/ci/       /root/deps/target/ci/
COPY --from=build-ci-debug /root/deps/target/ci-debug/ /root/deps/target/ci-debug/
COPY --from=build-miri-final-artifacts /root/deps/target/miri/ /root/deps/target/miri/
COPY --from=build-miri-final-artifacts /root/.cache/miri/      /root/.cache/miri/

# Collapse the assembled filesystem into one published layer. The fan-in stage
# above retains granular BuildKit cache inputs, while changes to any input may
# intentionally rebuild this complete final layer.
FROM scratch AS final
ARG CARGO_HOME
ARG RUSTUP_HOME
ARG HOME
ARG RUSTFLAGS
ARG RUST_VERSION_EXTERNAL_TYPES
ARG RUST_VERSION_MSRV

COPY --from=final-filesystem / /

ENV CARGO_HOME=${CARGO_HOME} \
    RUSTUP_HOME=${RUSTUP_HOME} \
    RUSTFLAGS="${RUSTFLAGS}" \
    RUSTC_WRAPPER="sccache" \
    CARGO_TARGET_DIR=${HOME}/deps/target \
    RUST_VERSION_EXTERNAL_TYPES="${RUST_VERSION_EXTERNAL_TYPES}" \
    RUST_VERSION_MSRV="${RUST_VERSION_MSRV}" \
    XDG_CACHE_HOME="${HOME}/.cache" \
    PATH=${CARGO_HOME}/bin:${RUSTUP_HOME}/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
