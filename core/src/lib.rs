//! ZC-UCP v1.0 (Zero-Copy Universal Chunking Protocol) core library.
//!
//! Architecture:
//! - [`wire`]: 24-byte little-endian fixed prefix, frame types, and flags.
//! - [`chunker`]: Zero-copy memory slicing, adaptive splitting, and payload checksums.
//! - [`state`]: Session and chunk state machines.
//! - [`transport`]: Credit-based backpressure and parallel lane transport.
//! - [`traits`]: Core `SourceAdapter`, `SinkAdapter`, and `CheckpointStore` traits.
//! - [`ffi`]: C-ABI (`libzcucp`) zero-copy entrypoints.

pub mod chunker;
pub mod ffi;
pub mod state;
pub mod traits;
pub mod transport;
pub mod wire;

pub use traits::{
    AckStatus, CheckpointStore, ChunkData, ChunkMeta, ChunkSlice, SinkAdapter, SourceAdapter,
    Totals, UcpError,
};
pub use wire::{FrameFlags, FramePrefix, FrameType, MAGIC, PROTOCOL_VERSION};
