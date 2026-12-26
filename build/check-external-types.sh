#!/bin/bash
# Copyright 2025-2026 Maurice S. Barnum
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Work around the MSRV mismatch between this workspace (rust-version = 1.100.0)
# and cargo-check-external-types 0.5.0, which requires rustdoc JSON format
# version 57 (nightly-2026-03-20 / rustc 1.96.0-nightly; format version 58+
# landed in 1.98.0-nightly before 1.100.0). Because cargo-check-external-types
# does not expose a flag to pass --ignore-rust-version to its internal
# `cargo rustdoc` call, we invoke the binary directly with CARGO pointing back
# to this shim so `rustdoc` runs with --ignore-rust-version under the pinned
# nightly toolchain.
#
# See: https://github.com/awslabs/cargo-check-external-types

TOOLCHAIN="${RUST_VERSION_EXTERNAL_TYPES:-nightly-2026-03-20}"

if [ "${_CHECK_EXTERNAL_TYPES_CARGO_SHIM:-}" = "1" ]; then
    unset _CHECK_EXTERNAL_TYPES_CARGO_SHIM
    unset CARGO
    if [ "${1:-}" = "rustdoc" ]; then
        shift
        exec rustup run "$TOOLCHAIN" cargo rustdoc --ignore-rust-version ${1+"$@"}
    fi
    exec rustup run "$TOOLCHAIN" cargo ${1+"$@"}
fi

SCRIPT_PATH="$(cd -- "$(dirname -- "$0")" && pwd)/$(basename -- "$0")"
export _CHECK_EXTERNAL_TYPES_CARGO_SHIM=1
export CARGO="$SCRIPT_PATH"

exec cargo-check-external-types check-external-types ${1+"$@"}
