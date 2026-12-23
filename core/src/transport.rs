use crate::traits::UcpError;
use crate::wire::{FramePrefix, PREFIX_LEN};
use std::io::{IoSlice, Read, Write};
use std::net::TcpStream;

#[cfg(feature = "tls")]
use std::io::BufReader;
#[cfg(feature = "tls")]
use std::sync::Arc;

#[cfg(feature = "tls")]
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};

#[derive(Debug, Clone)]
pub struct CreditWindow {
    credits: u32,
}

impl CreditWindow {
    pub fn new(initial_credits: u32) -> Self {
        Self {
            credits: initial_credits,
        }
    }

    pub fn available(&self) -> u32 {
        self.credits
    }

    pub fn try_acquire(&mut self) -> bool {
        if self.credits == 0 {
            return false;
        }
        self.credits -= 1;
        true
    }

    pub fn update(&mut self, new_window: u32) {
        self.credits = new_window;
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SecurityMode {
    #[default]
    Plain = 0,
    TlsRequired = 1,
    KTlsPreferred = 2,
}

impl From<u8> for SecurityMode {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::TlsRequired,
            2 => Self::KTlsPreferred,
            _ => Self::Plain,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    Tcp {
        host: String,
        port: u16,
        encrypted: bool,
    },
    Unix {
        path: String,
    },
}

impl Endpoint {
    pub fn parse(uri: &str) -> Result<Self, UcpError> {
        if let Some(rest) = uri.strip_prefix("zcucp://") {
            return Self::parse_host_port(rest, false);
        }
        if let Some(rest) = uri.strip_prefix("zcucps://") {
            return Self::parse_host_port(rest, true);
        }
        if let Some(path) = uri.strip_prefix("unix://") {
            if path.is_empty() {
                return Err(UcpError::Adapter("empty unix socket path".into()));
            }
            return Ok(Self::Unix {
                path: path.to_string(),
            });
        }
        Err(UcpError::Adapter(format!("unsupported endpoint scheme: {uri}")))
    }

    fn parse_host_port(authority: &str, encrypted: bool) -> Result<Self, UcpError> {
        let authority = authority.trim_end_matches('/');
        let (host, port_str) = authority
            .rsplit_once(':')
            .ok_or_else(|| UcpError::Adapter(format!("missing port in endpoint: {authority}")))?;
        let host = host.trim_matches(|c| c == '[' || c == ']');
        if host.is_empty() {
            return Err(UcpError::Adapter("empty host in endpoint".into()));
        }
        let port: u16 = port_str
            .parse()
            .map_err(|_| UcpError::Adapter(format!("invalid port in endpoint: {port_str}")))?;
        Ok(Self::Tcp {
            host: host.to_string(),
            port,
            encrypted,
        })
    }

    pub fn is_encrypted(&self) -> bool {
        matches!(
            self,
            Self::Tcp {
                encrypted: true,
                ..
            }
        )
    }
}

#[cfg(feature = "tls")]
pub fn build_tls_client_config(
    ca_pem: &[u8],
    client_auth: Option<(&[u8], &[u8])>,
) -> Result<Arc<rustls::ClientConfig>, UcpError> {
    let mut root_store = rustls::RootCertStore::empty();
    let mut ca_reader = BufReader::new(ca_pem);
    for cert in rustls_pemfile::certs(&mut ca_reader) {
        let cert = cert.map_err(|e| UcpError::Adapter(format!("invalid CA cert PEM: {e}")))?;
        root_store
            .add(cert)
            .map_err(|e| UcpError::Adapter(format!("failed to add CA cert: {e}")))?;
    }

    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|e| UcpError::Adapter(format!("TLS 1.3 config error: {e}")))?
    .with_root_certificates(root_store);

    let mut config = match client_auth {
        Some((cert_pem, key_pem)) => {
            let certs = parse_certs(cert_pem)?;
            let key = parse_private_key(key_pem)?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| UcpError::Adapter(format!("invalid client auth cert: {e}")))?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![b"zcucp/1".to_vec()];
    Ok(Arc::new(config))
}

#[cfg(feature = "tls")]
pub fn build_tls_server_config(
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<Arc<rustls::ServerConfig>, UcpError> {
    let certs = parse_certs(cert_pem)?;
    let key = parse_private_key(key_pem)?;

    let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|e| UcpError::Adapter(format!("TLS 1.3 server config error: {e}")))?
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|e| UcpError::Adapter(format!("invalid server cert/key: {e}")))?;

    config.alpn_protocols = vec![b"zcucp/1".to_vec()];
    Ok(Arc::new(config))
}

#[cfg(feature = "tls")]
fn parse_certs(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, UcpError> {
    let mut reader = BufReader::new(pem);
    rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| UcpError::Adapter(format!("invalid certificate PEM: {e}")))
}

#[cfg(feature = "tls")]
fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, UcpError> {
    let mut reader = BufReader::new(pem);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|e| UcpError::Adapter(format!("invalid private key PEM: {e}")))?
        .ok_or_else(|| UcpError::Adapter("no private key found in PEM".into()))
}

pub enum TransportStream {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    TlsClient(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
    #[cfg(feature = "tls")]
    TlsServer(Box<rustls::StreamOwned<rustls::ServerConnection, TcpStream>>),
}

impl TransportStream {
    pub fn connect_plain(host: &str, port: u16) -> Result<Self, UcpError> {
        let stream = TcpStream::connect((host, port))?;
        Ok(Self::Plain(stream))
    }

    #[cfg(feature = "tls")]
    pub fn connect_tls(
        host: &str,
        port: u16,
        config: Arc<rustls::ClientConfig>,
    ) -> Result<Self, UcpError> {
        let tcp = TcpStream::connect((host, port))?;
        let server_name = ServerName::try_from(host.to_string())
            .map_err(|_| UcpError::Adapter(format!("invalid TLS server name: {host}")))?;
        let conn = rustls::ClientConnection::new(config, server_name)
            .map_err(|e| UcpError::Adapter(format!("TLS client init failed: {e}")))?;
        Ok(Self::TlsClient(Box::new(rustls::StreamOwned::new(conn, tcp))))
    }

    #[cfg(feature = "tls")]
    pub fn accept_tls(
        tcp: TcpStream,
        config: Arc<rustls::ServerConfig>,
    ) -> Result<Self, UcpError> {
        let conn = rustls::ServerConnection::new(config)
            .map_err(|e| UcpError::Adapter(format!("TLS server init failed: {e}")))?;
        Ok(Self::TlsServer(Box::new(rustls::StreamOwned::new(conn, tcp))))
    }

    pub fn write_frame(
        &mut self,
        prefix: &FramePrefix,
        header: &[u8],
        payload: &[u8],
    ) -> Result<(), UcpError> {
        let prefix_bytes = prefix.encode();
        let bufs = [
            IoSlice::new(&prefix_bytes),
            IoSlice::new(header),
            IoSlice::new(payload),
        ];
        write_all_vectored(self, &bufs)?;
        self.flush()?;
        Ok(())
    }

    pub fn read_frame(&mut self) -> Result<(FramePrefix, Vec<u8>, Vec<u8>), UcpError> {
        let mut prefix_buf = [0u8; PREFIX_LEN];
        self.read_exact(&mut prefix_buf)?;
        let prefix = FramePrefix::decode(&prefix_buf)?;

        let mut header = vec![0u8; prefix.header_length as usize];
        if !header.is_empty() {
            self.read_exact(&mut header)?;
        }

        let mut payload = vec![0u8; prefix.payload_length as usize];
        if !payload.is_empty() {
            self.read_exact(&mut payload)?;
        }

        Ok((prefix, header, payload))
    }
}

fn write_all_vectored<W: Write>(writer: &mut W, bufs: &[IoSlice<'_>]) -> std::io::Result<()> {
    let mut slice_idx = 0;
    let mut offset = 0;

    while slice_idx < bufs.len() {
        let current = &bufs[slice_idx][offset..];
        if current.is_empty() {
            slice_idx += 1;
            offset = 0;
            continue;
        }

        let mut io_slices = Vec::with_capacity(bufs.len() - slice_idx);
        io_slices.push(IoSlice::new(current));
        for s in &bufs[slice_idx + 1..] {
            if !s.is_empty() {
                io_slices.push(IoSlice::new(s));
            }
        }

        let n = writer.write_vectored(&io_slices)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write whole vectored buffer",
            ));
        }

        let mut remaining = n;
        while slice_idx < bufs.len() && remaining > 0 {
            let avail = bufs[slice_idx].len() - offset;
            if remaining >= avail {
                remaining -= avail;
                slice_idx += 1;
                offset = 0;
            } else {
                offset += remaining;
                remaining = 0;
            }
        }
    }

    Ok(())
}

impl Read for TransportStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Self::TlsClient(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Self::TlsServer(s) => s.read(buf),
        }
    }
}

impl Write for TransportStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Self::TlsClient(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Self::TlsServer(s) => s.write(buf),
        }
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.write_vectored(bufs),
            #[cfg(feature = "tls")]
            Self::TlsClient(s) => s.write_vectored(bufs),
            #[cfg(feature = "tls")]
            Self::TlsServer(s) => s.write_vectored(bufs),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            #[cfg(feature = "tls")]
            Self::TlsClient(s) => s.flush(),
            #[cfg(feature = "tls")]
            Self::TlsServer(s) => s.flush(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_endpoints() {
        let plain = Endpoint::parse("zcucp://127.0.0.1:9000").unwrap();
        assert_eq!(
            plain,
            Endpoint::Tcp {
                host: "127.0.0.1".into(),
                port: 9000,
                encrypted: false
            }
        );
        assert!(!plain.is_encrypted());

        let tls = Endpoint::parse("zcucps://sink.internal:9443").unwrap();
        assert_eq!(
            tls,
            Endpoint::Tcp {
                host: "sink.internal".into(),
                port: 9443,
                encrypted: true
            }
        );
        assert!(tls.is_encrypted());

        let unix = Endpoint::parse("unix:///tmp/zcucp.sock").unwrap();
        assert_eq!(
            unix,
            Endpoint::Unix {
                path: "/tmp/zcucp.sock".into()
            }
        );

        assert!(Endpoint::parse("http://localhost:8080").is_err());
        assert!(Endpoint::parse("zcucps://localhost").is_err());
    }
}
