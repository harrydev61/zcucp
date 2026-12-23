use crate::traits::UcpError;

/// Session-level state machine (Section 7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    Init,
    Streaming,
    Reconciling,
    Committed,
    Paused,
    Aborted,
}

impl SessionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Init => "INIT",
            Self::Streaming => "STREAMING",
            Self::Reconciling => "RECONCILING",
            Self::Committed => "COMMITTED",
            Self::Paused => "PAUSED",
            Self::Aborted => "ABORTED",
        }
    }

    pub fn start_streaming(self) -> Result<Self, UcpError> {
        match self {
            Self::Init | Self::Paused => Ok(Self::Streaming),
            other => Err(UcpError::InvalidStateTransition {
                from: other.as_str(),
                event: "start_streaming",
            }),
        }
    }

    pub fn begin_reconcile(self) -> Result<Self, UcpError> {
        match self {
            Self::Streaming => Ok(Self::Reconciling),
            other => Err(UcpError::InvalidStateTransition {
                from: other.as_str(),
                event: "begin_reconcile",
            }),
        }
    }

    pub fn commit(self) -> Result<Self, UcpError> {
        match self {
            Self::Reconciling => Ok(Self::Committed),
            other => Err(UcpError::InvalidStateTransition {
                from: other.as_str(),
                event: "commit",
            }),
        }
    }

    pub fn abort(self) -> Result<Self, UcpError> {
        match self {
            Self::Committed => Err(UcpError::InvalidStateTransition {
                from: self.as_str(),
                event: "abort",
            }),
            _ => Ok(Self::Aborted),
        }
    }
}

/// Chunk-level state machine (Section 7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkState {
    Pending,
    InFlight,
    Accepted,
    Duplicate,
    Retry,
    SplitRequired,
    Quarantine,
}
