use thiserror::Error;

/// Errors returned by ZC-UCP adapters, wire codec, and session state machine.
#[derive(Debug, Error)]
pub enum UcpError {
    #[error("invalid magic bytes: expected 0x5543, got {0:#06x}")]
    InvalidMagic(u16),

    #[error("unsupported protocol version: {0}")]
    UnsupportedVersion(u8),

    #[error("unknown frame type: {0:#04x}")]
    UnknownFrameType(u8),

    #[error("buffer too short: expected at least {expected} bytes, got {actual}")]
    BufferTooShort { expected: usize, actual: usize },

    #[error("checksum mismatch: expected {expected:#018x}, got {actual:#018x}")]
    ChecksumMismatch { expected: u64, actual: u64 },

    #[error("cannot split chunk further (min_chunk_bytes or single unit reached)")]
    CannotSplit,

    #[error("invalid state transition from {from} on {event}")]
    InvalidStateTransition { from: &'static str, event: &'static str },

    #[error("reconciliation failed: {0}")]
    ReconcileFailed(String),

    #[error("adapter error: {0}")]
    Adapter(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Zero-copy chunk slice yielded by [`SourceAdapter::next_chunk`].
#[derive(Debug)]
pub struct ChunkData<'a> {
    pub chunk_id: u64,
    pub byte_offset: i64,
    pub unit_count: u32,
    pub overlap_bytes: u32,
    pub cursor_start: Vec<u8>,
    pub cursor_end: Vec<u8>,
    pub payload: &'a [u8],
}

/// Zero-copy sub-slice produced by [`SourceAdapter::split_chunk`].
#[derive(Debug)]
pub struct ChunkSlice<'a> {
    pub unit_count: u32,
    pub cursor_start: Vec<u8>,
    pub cursor_end: Vec<u8>,
    pub payload: &'a [u8],
}

/// Metadata carried in `CHUNK_FRAME` control header.
#[derive(Debug, Clone)]
pub struct ChunkMeta {
    pub session_id: [u8; 16],
    pub chunk_id: u64,
    pub parent_chunk_id: u64,
    pub attempt: u16,
    pub byte_offset: i64,
    pub unit_count: u32,
    pub overlap_bytes: u32,
    pub cursor_start: Vec<u8>,
    pub cursor_end: Vec<u8>,
}

/// Status returned by [`SinkAdapter::write_chunk`] and carried in `CHUNK_ACK`.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckStatus {
    Accepted = 0,
    Duplicate = 1,
    Retry = 2,
    SplitRequired = 3,
    Quarantine = 4,
}

/// Session totals verified during `SESSION_COMMIT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Totals {
    pub total_chunks: u64,
    pub total_bytes: u64,
    pub total_units: u64,
    pub root_hash: [u8; 32],
    pub dlq_count: u32,
}

/// Source adapter responsible for snapshot locking, boundary-aware chunking, and splitting.
pub trait SourceAdapter: Send + Sync {
    /// Returns the immutable source snapshot reference (e.g., `cutoff_time`, `ETag`, `LSN`).
    fn snapshot_ref(&self) -> &[u8];

    /// Reads the next chunk starting from `cursor`, returning a zero-copy slice and new cursor.
    fn next_chunk(
        &mut self,
        cursor: &[u8],
        max_bytes: u32,
    ) -> Result<Option<ChunkData<'_>>, UcpError>;

    /// Splits a failed chunk in half on a valid record boundary without copying payload bytes.
    fn split_chunk<'a>(
        &self,
        payload: &'a [u8],
        cursor_start: &[u8],
        cursor_end: &[u8],
    ) -> Result<(ChunkSlice<'a>, ChunkSlice<'a>), UcpError>;
}

/// Sink adapter responsible for staging, idempotent writes, and atomic commit.
pub trait SinkAdapter: Send + Sync {
    /// Initializes the staging area (temp file, staging table, etc.).
    fn open_staging(
        &mut self,
        session_id: [u8; 16],
        expected_bytes: i64,
    ) -> Result<(), UcpError>;

    /// Idempotently writes a chunk into the staging area.
    fn write_chunk(
        &mut self,
        meta: &ChunkMeta,
        payload: &[u8],
    ) -> Result<AckStatus, UcpError>;

    /// Reconciles totals and `root_hash`, then atomically swaps staging to target.
    fn commit(
        &mut self,
        session_id: [u8; 16],
        expected: &Totals,
    ) -> Result<(), UcpError>;
}

/// Durable checkpoint store for committed cursors.
pub trait CheckpointStore: Send + Sync {
    fn save_cursor(&mut self, session_id: [u8; 16], cursor: &[u8]) -> Result<(), UcpError>;
    fn load_cursor(&self, session_id: [u8; 16]) -> Result<Option<Vec<u8>>, UcpError>;
}
