# ZC-UCP v1.0 (Zero-Copy Universal Chunking Protocol)

Single Rust core library (`zcucp`) + C-ABI (`libzcucp`) implementing the ZC-UCP v1.0 specification.

## Specification

- [Design Document (Vietnamese)](docs/ta%CC%80i-lie%CC%A3%CC%82u-thie%CC%82%CC%81t-ke%CC%82%CC%81-zc-ucp-v1-0-chi-tie%CC%82%CC%81t.md)

## Workspace Structure

```text
.
├── Cargo.toml                 # Rust workspace root
├── core/                      # Core Rust crate (wire, chunker, state, transport, traits, ffi)
│   ├── Cargo.toml
│   ├── cbindgen.toml          # C header generation config (zcucp.h)
│   └── src/
├── bindings/
│   ├── go/                    # Thin Go wrapper (cgo / purego)
│   ├── python/                # Thin Python wrapper (PyO3 / ctypes memoryview)
│   └── java/                  # Thin Java wrapper (FFM / JNI)
├── conformance/               # Binary test vectors & fault-injection harness
├── docs/                      # Protocol specification & design docs
└── examples/
    ├── file_transfer/         # Large file transfer example
    └── db_batch_migrate/      # Database batch migration example
```

## Quick Start

```bash
cargo check
cargo test
```
