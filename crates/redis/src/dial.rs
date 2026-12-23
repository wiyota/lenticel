//! Opens connections to the server.

use std::io;
use std::sync::Arc;

use bytes::Bytes;
use lenticel_core::PlotError;
use percent_encoding::percent_decode_str;
use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, ReadHalf, WriteHalf, split};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use url::Url;

use crate::wire::{Values, malformed, write};

const DEFAULT_PORT: u16 = 6379;

pub(crate) trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<S: AsyncRead + AsyncWrite + Send + Unpin> Stream for S {}

pub(crate) type AnyStream = Box<dyn Stream>;
pub(crate) type Replies = Values<ReadHalf<AnyStream>>;
pub(crate) type Connection = (Replies, WriteHalf<AnyStream>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Security {
    Plain,
    Tls,
}

/// Where the server is and how to get in.
#[derive(Clone)]
pub(crate) struct Server {
    host: String,
    port: u16,
    security: Security,
    /// The words of `AUTH`; empty if the server wants no password.
    log_in: Vec<Vec<u8>>,
    database: Bytes,
    tls: Arc<ClientConfig>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("host", &self.host)
            .field("port", &self.port)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Reads `redis://user:password@host:port/database`, or `rediss://` for TLS.
    pub(crate) fn new(address: &str, tls: ClientConfig) -> Result<Self, PlotError> {
        let unusable = |reason: &str| PlotError::Backend(format!("address of Redis: {reason}"));
        let url = Url::parse(address).map_err(|error| unusable(&error.to_string()))?;
        let security = match url.scheme() {
            "redis" => Security::Plain,
            "rediss" => Security::Tls,
            _ => return Err(unusable("it starts with redis:// or rediss://")),
        };
        let host = url.host_str().ok_or_else(|| unusable("it names no host"))?;
        let database = url.path().trim_start_matches('/');
        if !database.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(unusable("a database is a number"));
        }
        let database = if database.is_empty() { "0" } else { database };
        Ok(Self {
            host: host.trim_matches(['[', ']']).to_owned(),
            port: url.port().unwrap_or(DEFAULT_PORT),
            security,
            log_in: log_in(&url),
            database: Bytes::copy_from_slice(database.as_bytes()),
            tls: Arc::new(tls),
        })
    }

    pub(crate) fn with_tls(mut self, tls: ClientConfig) -> Self {
        self.tls = Arc::new(tls);
        self
    }

    pub(crate) const fn database(&self) -> &Bytes {
        &self.database
    }

    /// Connects, logs in and selects the database.
    pub(crate) async fn dial(&self) -> io::Result<Connection> {
        let (from, mut to) = split(self.reach().await?);
        let mut replies = Values::new(from);
        let log_in: Vec<_> = self.log_in.iter().map(Vec::as_slice).collect();
        let select = vec![&b"SELECT"[..], &self.database];
        let mut greeting = Vec::new();
        let mut expected = 0..0_u8;
        for command in [log_in, select] {
            if !command.is_empty() {
                write(&mut greeting, command);
                expected.end = expected.end.saturating_add(1);
            }
        }
        to.write_all(&greeting).await?;
        for _ in expected {
            let reply = replies.expect().await?;
            if reply.starts_with(b"-") {
                return Err(malformed(String::from_utf8_lossy(&reply).trim_end()));
            }
        }
        Ok((replies, to))
    }

    async fn reach(&self) -> io::Result<AnyStream> {
        let stream = TcpStream::connect((self.host.as_str(), self.port)).await?;
        stream.set_nodelay(true)?;
        if self.security == Security::Plain {
            return Ok(Box::new(stream));
        }
        let name = ServerName::try_from(self.host.clone()).map_err(io::Error::other)?;
        let connector = TlsConnector::from(Arc::clone(&self.tls));
        Ok(Box::new(connector.connect(name, stream).await?))
    }
}

fn log_in(url: &Url) -> Vec<Vec<u8>> {
    let Some(password) = url.password() else {
        return Vec::new();
    };
    let user = Some(url.username()).filter(|user| !user.is_empty());
    let decoded = [user, Some(password)]
        .into_iter()
        .flatten()
        .map(|text| percent_decode_str(text).collect());
    std::iter::once(b"AUTH".to_vec()).chain(decoded).collect()
}

#[cfg(test)]
mod tests {
    use lenticel_tls::public_authorities;

    use super::{Security, Server};

    fn server(address: &str) -> Option<Server> {
        Server::new(address, public_authorities().expect("TLS")).ok()
    }

    #[test]
    fn addresses_are_read() {
        let full = server("rediss://me:p%40ss@example.com:7000/3").expect("address");
        assert_eq!((full.host.as_str(), full.port), ("example.com", 7000));
        assert_eq!(full.security, Security::Tls);
        assert_eq!(full.log_in, [&b"AUTH"[..], b"me", b"p@ss"]);
        assert_eq!(&**full.database(), b"3");
        let short = server("redis://:secret@[::1]").expect("address");
        assert_eq!((short.host.as_str(), short.port), ("::1", 6379));
        assert_eq!(short.log_in, [&b"AUTH"[..], b"secret"]);
        assert_eq!(&**short.database(), b"0");
    }

    #[test]
    fn unusable_addresses_are_refused() {
        for address in ["localhost", "http://a", "redis://a/name", "redis:///1"] {
            assert!(server(address).is_none(), "{address}");
        }
    }
}
