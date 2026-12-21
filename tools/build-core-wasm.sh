#!/usr/bin/env bash
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
if [[ $# != 1 ]]; then
	printf 'usage: %s OUTPUT\n' "$0" >&2
	exit 2
fi
output=$1
clang=${CLANG:-clang-20}
validator=${WASM_VALIDATE:-wasm-validate}

if [[ $(basename -- "$output") != core.wasm ]]; then
	printf 'output basename must be core.wasm\n' >&2
	exit 2
fi

if ! "$clang" --version | head -n 1 | grep -F 'clang version 20.1.2' >/dev/null; then
	printf 'expected Clang 20.1.2\n' >&2
	exit 2
fi
if ! "$validator" --version | grep -F '1.0.34' >/dev/null; then
	printf 'expected wasm-validate 1.0.34\n' >&2
	exit 2
fi

sha256sum -c - <<EOF
92f6d619bf31d1125fd85f29b0a9d4b588678bec9f37f9d30167b9204a8032f1  $repo_root/core/reference.c
193c726e434cae694b15dfd0daa98300f5afe8ec850a59e54e6346571950758f  $repo_root/core/abi_layout.h
EOF

"$clang" --target=wasm32-unknown-unknown -ffreestanding -fno-builtin -nostdlib -O2 \
	-I "$repo_root/core" "$repo_root/core/reference.c" -o "$output" \
	-Wl,--no-entry -Wl,--export-memory -Wl,--initial-memory=2359296 -Wl,--max-memory=2359296 \
	-Wl,--export=abi_version -Wl,--export=region -Wl,--export=capacity \
	-Wl,--export=init -Wl,--export=step -Wl,--export=pending
"$validator" "$output"
actual=$(sha256sum "$output" | awk '{print $1}')
if [[ "$actual" != f0524c59d4def7aee9b145030d3386f074a304be7bbdf3d7f56b08b100c3610e ]]; then
	printf 'unexpected core Wasm digest: %s\n' "$actual" >&2
	exit 1
fi
