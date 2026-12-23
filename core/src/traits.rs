use thiserror::Error;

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

#[derive(Debug)]
pub struct ChunkSlice<'a> {
    pub unit_count: u32,
    pub cursor_start: Vec<u8>,
    pub cursor_end: Vec<u8>,
    pub payload: &'a [u8],
}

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

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckStatus {
    Accepted = 0,
    Duplicate = 1,
    Retry = 2,
    SplitRequired = 3,
    Quarantine = 4,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Totals {
    pub total_chunks: u64,
    pub total_bytes: u64,
    pub total_units: u64,
    pub root_hash: [u8; 32],
    pub dlq_count: u32,
}

pub trait SourceAdapter: Send + Sync {
    fn snapshot_ref(&self) -> &[u8];

    fn next_chunk(
        &mut self,
        cursor: &[u8],
        max_bytes: u32,
    ) -> Result<Option<ChunkData<'_>>, UcpError>;

    fn split_chunk<'a>(
        &self,
        payload: &'a [u8],
        cursor_start: &[u8],
        cursor_end: &[u8],
    ) -> Result<(ChunkSlice<'a>, ChunkSlice<'a>), UcpError>;
}

pub trait SinkAdapter: Send + Sync {
    fn open_staging(
        &mut self,
        session_id: [u8; 16],
        expected_bytes: i64,
    ) -> Result<(), UcpError>;

    fn write_chunk(
        &mut self,
        meta: &ChunkMeta,
        payload: &[u8],
    ) -> Result<AckStatus, UcpError>;

    fn commit(
        &mut self,
        session_id: [u8; 16],
        expected: &Totals,
    ) -> Result<(), UcpError>;
}

pub trait CheckpointStore: Send + Sync {
    fn save_cursor(&mut self, session_id: [u8; 16], cursor: &[u8]) -> Result<(), UcpError>;
    fn load_cursor(&self, session_id: [u8; 16]) -> Result<Option<Vec<u8>>, UcpError>;
}
