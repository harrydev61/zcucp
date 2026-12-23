use crate::traits::UcpError;

/// Protocol magic bytes `'UC'` (`0x5543` in little-endian wire representation).
pub const MAGIC: u16 = 0x5543;

/// Current ZC-UCP protocol version (`0x01`).
pub const PROTOCOL_VERSION: u8 = 0x01;

/// Size of the fixed binary frame prefix in bytes.
pub const PREFIX_LEN: usize = 24;

/// Frame type identifiers (Section 3.2).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameType {
    ManifestOpen = 0x01,
    ManifestAck = 0x02,
    ChunkFrame = 0x03,
    ChunkAck = 0x04,
    SessionCommit = 0x05,
    CommitAck = 0x06,
    SessionAbort = 0x07,
}

impl TryFrom<u8> for FrameType {
    type Error = UcpError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x01 => Ok(Self::ManifestOpen),
            0x02 => Ok(Self::ManifestAck),
            0x03 => Ok(Self::ChunkFrame),
            0x04 => Ok(Self::ChunkAck),
            0x05 => Ok(Self::SessionCommit),
            0x06 => Ok(Self::CommitAck),
            0x07 => Ok(Self::SessionAbort),
            other => Err(UcpError::UnknownFrameType(other)),
        }
    }
}

/// Frame-level bitmask flags (Section 3.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FrameFlags(pub u32);

impl FrameFlags {
    pub const IS_SINGLE_SHOT: u32 = 1 << 0;
    pub const IS_COMPRESSED: u32 = 1 << 1;
    pub const IS_LAST_CHUNK: u32 = 1 << 2;
    pub const HAS_OVERLAP: u32 = 1 << 3;
    pub const IS_RETRY: u32 = 1 << 4;

    pub fn contains(self, flag: u32) -> bool {
        (self.0 & flag) != 0
    }
}

/// 24-byte fixed little-endian prefix preceding every ZC-UCP frame (Section 3.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FramePrefix {
    pub magic: u16,
    pub version: u8,
    pub frame_type: FrameType,
    pub flags: FrameFlags,
    pub header_length: u32,
    pub payload_length: u32,
    pub payload_checksum: u64,
}

impl FramePrefix {
    pub fn new(
        frame_type: FrameType,
        flags: FrameFlags,
        header_length: u32,
        payload_length: u32,
        payload_checksum: u64,
    ) -> Self {
        Self {
            magic: MAGIC,
            version: PROTOCOL_VERSION,
            frame_type,
            flags,
            header_length,
            payload_length,
            payload_checksum,
        }
    }

    /// Encodes the 24-byte prefix in little-endian byte order.
    pub fn encode(&self) -> [u8; PREFIX_LEN] {
        let mut buf = [0u8; PREFIX_LEN];
        buf[0..2].copy_from_slice(&self.magic.to_le_bytes());
        buf[2] = self.version;
        buf[3] = self.frame_type as u8;
        buf[4..8].copy_from_slice(&self.flags.0.to_le_bytes());
        buf[8..12].copy_from_slice(&self.header_length.to_le_bytes());
        buf[12..16].copy_from_slice(&self.payload_length.to_le_bytes());
        buf[16..24].copy_from_slice(&self.payload_checksum.to_le_bytes());
        buf
    }

    /// Decodes a 24-byte prefix from little-endian bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, UcpError> {
        if bytes.len() < PREFIX_LEN {
            return Err(UcpError::BufferTooShort {
                expected: PREFIX_LEN,
                actual: bytes.len(),
            });
        }

        let magic = u16::from_le_bytes([bytes[0], bytes[1]]);
        if magic != MAGIC {
            return Err(UcpError::InvalidMagic(magic));
        }

        let version = bytes[2];
        if version != PROTOCOL_VERSION {
            return Err(UcpError::UnsupportedVersion(version));
        }

        let frame_type = FrameType::try_from(bytes[3])?;
        let flags = FrameFlags(u32::from_le_bytes(bytes[4..8].try_into().unwrap()));
        let header_length = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        let payload_length = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        let payload_checksum = u64::from_le_bytes(bytes[16..24].try_into().unwrap());

        Ok(Self {
            magic,
            version,
            frame_type,
            flags,
            header_length,
            payload_length,
            payload_checksum,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_prefix() {
        let prefix = FramePrefix::new(
            FrameType::ChunkFrame,
            FrameFlags(FrameFlags::IS_LAST_CHUNK | FrameFlags::HAS_OVERLAP),
            64,
            1024,
            0xDEAD_BEEF_CAFE_BABE,
        );
        let encoded = prefix.encode();
        let decoded = FramePrefix::decode(&encoded).expect("decode should succeed");
        assert_eq!(prefix, decoded);
    }
}
