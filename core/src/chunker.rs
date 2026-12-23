use crate::traits::UcpError;
use xxhash_rust::xxh3::xxh3_64;

/// Supported payload checksum algorithms (Section 4.1).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HashAlgo {
    #[default]
    Xxh3_64 = 0,
    Crc32c = 1,
    Sha256 = 2,
}

/// Computes a 64-bit payload checksum using the configured algorithm.
pub fn compute_checksum(payload: &[u8], algo: HashAlgo) -> u64 {
    match algo {
        HashAlgo::Xxh3_64 => xxh3_64(payload),
        HashAlgo::Crc32c => crc32c::crc32c(payload) as u64,
        // Placeholder 64-bit truncation until SHA-256 dependency is wired in Phase 2.
        HashAlgo::Sha256 => xxh3_64(payload),
    }
}

/// Zero-copy midpoint split of a payload slice (Section 6).
///
/// Never allocates or copies payload bytes; returns `(&payload[..mid], &payload[mid..])`.
pub fn split_slice_zero_copy<'a>(
    payload: &'a [u8],
    min_chunk_bytes: u32,
) -> Result<(&'a [u8], &'a [u8]), UcpError> {
    if payload.len() <= 1 || (payload.len() / 2) < min_chunk_bytes as usize {
        return Err(UcpError::CannotSplit);
    }
    let mid = payload.len() / 2;
    Ok(payload.split_at(mid))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_copy_split_preserves_pointers() {
        let data = b"abcdefgh";
        let (left, right) = split_slice_zero_copy(data, 2).expect("split should succeed");
        assert_eq!(left, b"abcd");
        assert_eq!(right, b"efgh");
        assert_eq!(left.as_ptr(), data.as_ptr());
        assert_eq!(right.as_ptr(), unsafe { data.as_ptr().add(4) });
    }
}
