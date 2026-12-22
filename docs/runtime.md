# Runtime core

Plecto's canonical protocol implementation is the Wasm module `internal/coregen/core.wasm`. The C source in
`core/reference.c` builds that artifact with the pinned toolchain in `tools/build-core-wasm.sh`.

The public JavaScript package loads `core.wasm` directly. The Go host uses `core.go`, generated from that same Wasm
artifact with the pinned `ncruces/wasm2go` version. The Go and JavaScript packages provide host APIs for configuration,
transport I/O, timers, buffers and delivery ownership. They do not define separate protocol cores.

The native C runner supports reference replay tests. It is not the implementation loaded by either public binding.
Artifact provenance and hashes are recorded in [`internal/coregen/README.md`](../internal/coregen/README.md).
