use crate::chunker::{compute_checksum, HashAlgo};
use crate::state::SessionState;
use crate::wire::{FrameFlags, FramePrefix, FrameType};
use std::slice;

/// Zero-copy byte slice passed across the C-ABI boundary (Section 8.3).
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct UcpByteView {
    pub ptr: *const u8,
    pub len: usize,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct UcpConfig {
    pub max_chunk_bytes: u32,
    pub min_chunk_bytes: u32,
    pub single_shot_threshold: u32,
    pub hash_algo: u8,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct UcpChunkMeta {
    pub session_id: [u8; 16],
    pub chunk_id: u64,
    pub parent_chunk_id: u64,
    pub attempt: u16,
    pub byte_offset: i64,
    pub unit_count: u32,
    pub overlap_bytes: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct UcpTotals {
    pub total_chunks: u64,
    pub total_bytes: u64,
    pub total_units: u64,
    pub root_hash: [u8; 32],
    pub dlq_count: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct UcpError {
    pub code: i32,
}

/// Opaque session handle exposed over C-ABI.
pub struct UcpSession {
    pub config: UcpConfig,
    pub state: SessionState,
    pub chunks_sent: u64,
    pub bytes_sent: u64,
}

#[no_mangle]
pub unsafe extern "C" fn ucp_sender_open(
    cfg: *const UcpConfig,
    err_out: *mut UcpError,
) -> *mut UcpSession {
    if cfg.is_null() {
        if !err_out.is_null() {
            (*err_out).code = -1;
        }
        return std::ptr::null_mut();
    }

    let session = Box::new(UcpSession {
        config: *cfg,
        state: SessionState::Init,
        chunks_sent: 0,
        bytes_sent: 0,
    });
    if !err_out.is_null() {
        (*err_out).code = 0;
    }
    Box::into_raw(session)
}

#[no_mangle]
pub unsafe extern "C" fn ucp_send_chunk(
    sess: *mut UcpSession,
    meta: *const UcpChunkMeta,
    payload: UcpByteView,
) -> i32 {
    if sess.is_null() || meta.is_null() || (payload.len > 0 && payload.ptr.is_null()) {
        return -1;
    }

    let session = &mut *sess;
    if session.state == SessionState::Init {
        if let Ok(next) = session.state.start_streaming() {
            session.state = next;
        }
    }

    let bytes = if payload.len == 0 {
        &[]
    } else {
        slice::from_raw_parts(payload.ptr, payload.len)
    };

    let algo = match session.config.hash_algo {
        1 => HashAlgo::Crc32c,
        2 => HashAlgo::Sha256,
        _ => HashAlgo::Xxh3_64,
    };
    let checksum = compute_checksum(bytes, algo);
    let _prefix = FramePrefix::new(
        FrameType::ChunkFrame,
        FrameFlags::default(),
        0,
        bytes.len() as u32,
        checksum,
    );

    session.chunks_sent += 1;
    session.bytes_sent += bytes.len() as u64;
    0
}

#[no_mangle]
pub unsafe extern "C" fn ucp_session_commit(
    sess: *mut UcpSession,
    totals: *const UcpTotals,
) -> i32 {
    if sess.is_null() || totals.is_null() {
        return -1;
    }
    let session = &mut *sess;
    if let Ok(reconciling) = session.state.begin_reconcile() {
        if let Ok(committed) = reconciling.commit() {
            session.state = committed;
            return 0;
        }
    }
    -2
}

#[no_mangle]
pub unsafe extern "C" fn ucp_session_close(sess: *mut UcpSession) {
    if !sess.is_null() {
        drop(Box::from_raw(sess));
    }
}
