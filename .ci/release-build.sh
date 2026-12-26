#!/usr/bin/env bash
# The files of a cidh release, made by the release run (`.ci/release.toml`: one program, the repository; the tests ran on the commit).
# Every binary of the repository, as directory:package:binary:
#   cfrg-serve:cfrg-serve:cfrg-serve      the webhook receiver and release upload of the cfrg bridge
#   relay:cidh-relay:cidh-relay           the forge's webhook relay (runner wake-up, Flux poke); built without the `plain` feature
#   events:cidh-events:cidh-events        forge events become Jobs
#   downsync:cidh-downsync:cidh-downsync  the release and downstream hooks of the forge bridge
# Each file is one static x86_64 Linux binary (musl, linked by the toolchain's own rust-lld), named <binary>-v<version>-x86_64-unknown-linux-musl,
# where <version> is the workspace's: every package inherits it. Each package is built on its own, so its features are its own (one
# build of several packages would unify their features). The version and the output directory come from the release run; promotion
# adds SHA256SUMS.
set -euo pipefail
: "${CIDR_RELEASE_DIR:?run by the release run}"
: "${CIDR_RELEASE_VERSION:?run by the release run}"
programs=(cfrg-serve:cfrg-serve:cfrg-serve relay:cidh-relay:cidh-relay events:cidh-events:cidh-events downsync:cidh-downsync:cidh-downsync)
target=x86_64-unknown-linux-musl
root=$(git rev-parse --show-toplevel)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git -C "$root" archive HEAD | tar -x -C "$work"
export CARGO_TARGET_DIR="$work/target"
# No compiler cache, wrapper or incremental setting of the job's environment may touch the release's bytes: the same commit must
# give the same file on any machine (a rebuild by a reviewer compares the checksum).
export RUSTC_WRAPPER='' RUSTC_WORKSPACE_WRAPPER='' CARGO_BUILD_RUSTC_WRAPPER='' CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER=''
# The runner slot's cache profile sets CARGO_INCREMENTAL=1, which lays the code out differently: the release is never incremental.
export CARGO_INCREMENTAL=0

# The locked sources are fetched first, so that every directory the build reads from exists when the path prefixes are listed below
# (a cargo home that has never built this tree holds none of them yet, and its paths would stay in the binary).
(cd "$work" && cargo fetch --locked --target "$target")

sysroot=$(rustc --print sysroot)
host=$(rustc -vV | sed -n 's/^host: //p')
cargo_home=${CARGO_HOME:-$HOME/.cargo}
# Build paths end up in panic messages: map every local prefix to a neutral one, so the binary names no machine.
remap=(--remap-path-prefix="$work=/src" --remap-path-prefix="$sysroot=/rustc")
for src in "$cargo_home"/registry/src/*/ "$cargo_home"/git/checkouts/; do
  [ -d "$src" ] && remap+=(--remap-path-prefix="${src%/}=/cargo")
done
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER="$sysroot/lib/rustlib/$host/bin/rust-lld"
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS="-C linker-flavor=ld.lld -C target-feature=+crt-static -C strip=symbols ${remap[*]}"

# cidh links C code (aws-lc and ring, through rustls), so the musl target needs a C compiler for musl besides the toolchain's own linker.
# The compiler is part of the checksum, so it is fixed: the job's environment may name one (CC_x86_64_unknown_linux_musl, the only
# override); otherwise it is the one of nixpkgs at the revision the configuration repository's flake.lock holds for its `nixpkgs` input (verified by its narHash),
# never a musl-gcc that happens to be on PATH and never a moving name.
if [ -z "${CC_x86_64_unknown_linux_musl:-}" ]; then
  cc_out=$(nix build --no-link --print-out-paths 'github:NixOS/nixpkgs/a32edd7654519351e48e80372a928df336394670?narHash=sha256-RjR8AyvGlWuw16XRj7C1YDEw4E27ciuyPeB2nDMzgTU%3D#pkgsCross.musl64.stdenv.cc^out') \
    || { echo "no C compiler for x86_64-unknown-linux-musl: set CC_x86_64_unknown_linux_musl" >&2; exit 1; }
  CC_x86_64_unknown_linux_musl="$cc_out/bin/x86_64-unknown-linux-musl-gcc"
fi
export CC_x86_64_unknown_linux_musl

# The toolchain is part of what the checksum means: say which one made these files.
rustc -vV >&2
"$CC_x86_64_unknown_linux_musl" --version | head -n 1 >&2
cd "$work"
for program in "${programs[@]}"; do
  package=${program#*:}; package=${package%%:*}
  bin=${program##*:}
  # The package must say the release's version (cargo metadata follows workspace inheritance).
  version=$(cargo pkgid --locked -p "$package"); version=${version##*[@#]}
  [ "$version" = "$CIDR_RELEASE_VERSION" ] || { echo "$package is version '$version', not $CIDR_RELEASE_VERSION" >&2; exit 1; }
  cargo build --locked --release --target "$target" -p "$package"
  out="$CIDR_RELEASE_DIR/$bin-v${CIDR_RELEASE_VERSION}-$target"
  install -m 0755 "$CARGO_TARGET_DIR/$target/release/$bin" "$out"
  # A release binary must be static and carry no build path.
  file -b "$out" | grep -q 'static' || { echo "$out is not statically linked: $(file -b "$out")" >&2; exit 1; }
  if grep -a -q -E "$work|$cargo_home|$sysroot" "$out"; then echo "a build path is left in $out" >&2; exit 1; fi
  # It starts and ends by itself when asked for help with an empty environment (only PATH, which a program that runs git or another
  # tool needs to find it): a status of its own (a usage text, an error, a failed git call), never 124 (still running), 126 or 127
  # (not executable) or a signal (129 and up). A daemon given no secret file stops at once; nothing here may stay running or
  # reach a network.
  set +e
  timeout 20 env -i PATH="$PATH" SECRET_FILE=/nonexistent "$out" --help </dev/null >/dev/null 2>&1; rc=$?
  set -e
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 126 ] || [ "$rc" -eq 127 ] || [ "$rc" -ge 129 ]; then echo "$out does not start as expected (status $rc)" >&2; exit 1; fi
done
