use zcucp::chunker::{compute_checksum, HashAlgo};
use zcucp::wire::{FrameFlags, FramePrefix, FrameType};

fn main() {
    let sample = b"ZC-UCP v1.0 file transfer example payload";
    let checksum = compute_checksum(sample, HashAlgo::Xxh3_64);
    let prefix = FramePrefix::new(
        FrameType::ChunkFrame,
        FrameFlags(FrameFlags::IS_SINGLE_SHOT | FrameFlags::IS_LAST_CHUNK),
        0,
        sample.len() as u32,
        checksum,
    );
    let encoded = prefix.encode();
    println!(
        "Encoded 24B prefix for file_transfer: {:02x?} (checksum={:#018x})",
        encoded, checksum
    );
}
