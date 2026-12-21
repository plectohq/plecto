# Generated core

`core.go` was generated from `core.wasm` with
`github.com/ncruces/wasm2go@v0.5.0` at commit
`1f7d088a0e92200c3ee82060aa3bb9c87e58c874`.

The generator source and module checksums were verified in the isolated
compatibility probe. The generated package compiles with the repository's
Go 1.23 toolchain. The Wasm artifact SHA-256 is
`f0524c59d4def7aee9b145030d3386f074a304be7bbdf3d7f56b08b100c3610e`.
Build the artifact with the basename `core.wasm`; the Wasm `name` section
includes the output basename, so another filename produces a different digest.
The generated Go source SHA-256 is
`51ad63483a9a6e789a4cc542697224c3a7492272f46a95fb7995708162c78b0d`.

The generator module checksum is
`h1:4rGV3IsHPRdnVFYxdCCM4BS5GyOnbr6ySOUhZZzATO0=`. Its `go.mod` checksum is
`h1:hRP9QM9bslvwCsS8PTP364oviN6+l9L0VjSSZABYOn4=`. The generator requires
Go 1.26, but the checked-in generated source has only standard-library imports
and passes the repository's Go 1.23 compile check.
