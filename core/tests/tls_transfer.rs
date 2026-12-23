#![cfg(feature = "tls")]

use std::net::TcpListener;
use std::thread;
use zcucp::chunker::{compute_checksum, HashAlgo};
use zcucp::transport::{
    build_tls_client_config, build_tls_server_config, Endpoint, TransportStream,
};
use zcucp::{FrameFlags, FramePrefix, FrameType};

#[test]
fn zcucps_tls13_loopback_frame_transfer() {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = certified.cert.pem();
    let key_pem = certified.key_pair.serialize_pem();

    let server_cfg = build_tls_server_config(cert_pem.as_bytes(), key_pem.as_bytes()).unwrap();
    let client_cfg = build_tls_client_config(cert_pem.as_bytes(), None).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();

    let server_handle = thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        let mut stream = TransportStream::accept_tls(tcp, server_cfg).unwrap();
        let (prefix, header, payload) = stream.read_frame().unwrap();
        (prefix, header, payload)
    });

    let uri = format!("zcucps://localhost:{port}");
    let endpoint = Endpoint::parse(&uri).unwrap();
    assert!(endpoint.is_encrypted());

    let mut client = match endpoint {
        Endpoint::Tcp { host, port, .. } => {
            TransportStream::connect_tls(&host, port, client_cfg).unwrap()
        }
        Endpoint::Unix { .. } => unreachable!(),
    };

    let sample_header = b"session-1";
    let sample_payload = b"ZC-UCP v1.0 encrypted zcucps:// payload";
    let checksum = compute_checksum(sample_payload, HashAlgo::Xxh3_64);
    let prefix = FramePrefix::new(
        FrameType::ChunkFrame,
        FrameFlags(FrameFlags::IS_SINGLE_SHOT | FrameFlags::IS_LAST_CHUNK),
        sample_header.len() as u32,
        sample_payload.len() as u32,
        checksum,
    );

    client
        .write_frame(&prefix, sample_header, sample_payload)
        .unwrap();

    let (recv_prefix, recv_header, recv_payload) = server_handle.join().unwrap();
    assert_eq!(recv_prefix, prefix);
    assert_eq!(recv_header, sample_header);
    assert_eq!(recv_payload, sample_payload);
    assert_eq!(
        compute_checksum(&recv_payload, HashAlgo::Xxh3_64),
        recv_prefix.payload_checksum
    );
}
