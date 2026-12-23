//! Opens a raw protocol connection to the server, for the statements of the program.

use std::io;
use std::sync::Arc;

use bytes::{BufMut as _, Bytes, BytesMut};
use fallible_iterator::FallibleIterator as _;
use postgres::Config;
use postgres::config::{Host, SslMode};
use postgres_protocol::authentication::md5_hash;
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::backend::{AuthenticationSaslBody, Message};
use postgres_protocol::message::frontend;
use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::{TcpStream, UnixStream};
use tokio_rustls::TlsConnector;

use crate::backend::Backend;
use crate::frame::{Frame, Frames, malformed};

const DEFAULT_PORT: u16 = 5432;

/// Field of an `ErrorResponse` with the text for people.
const MESSAGE_FIELD: u8 = b'M';

pub(crate) trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<S: AsyncRead + AsyncWrite + Send + Unpin> Stream for S {}

pub(crate) type AnyStream = Box<dyn Stream>;

/// Where the server is and how to get in.
#[derive(Clone)]
pub(crate) struct Server {
    config: Config,
    tls: Arc<ClientConfig>,
}

/// Pair that names a connection in a cancel request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Key {
    process: i32,
    secret: i32,
}

impl Key {
    pub(crate) const fn new(process: i32, secret: i32) -> Self {
        Self { process, secret }
    }

    /// Body of the `BackendKeyData` message that tells this key.
    pub(crate) fn body(self) -> Bytes {
        let mut body = BytesMut::new();
        body.put_i32(self.process);
        body.put_i32(self.secret);
        body.freeze()
    }
}

impl Server {
    pub(crate) fn new(config: Config, tls: ClientConfig) -> Self {
        Self {
            config,
            tls: Arc::new(tls),
        }
    }

    /// Connects and logs in, with the parameters `asked` for by the program.
    ///
    /// Also returns the `ParameterStatus` messages of the server.
    pub(crate) async fn dial(
        &self,
        asked: &[(String, String)],
    ) -> io::Result<(Backend, Vec<Frame>)> {
        let mut stream = self.reach().await?;
        let user = self
            .config
            .get_user()
            .ok_or_else(|| malformed("the connection string names no user"))?;
        let own = [
            ("user", user),
            ("database", self.config.get_dbname().unwrap_or(user)),
        ];
        let asked = asked
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()));
        let mut hello = BytesMut::new();
        frontend::startup_message(own.into_iter().chain(asked), &mut hello)?;
        stream.write_all(&hello).await?;
        self.log_in(&mut stream, user).await?;
        settle(stream).await
    }

    /// Asks the server to stop what the connection `key` is running.
    pub(crate) async fn cancel(&self, key: Key) -> io::Result<()> {
        let mut stream = self.reach().await?;
        let mut request = BytesMut::new();
        frontend::cancel_request(key.process, key.secret, &mut request);
        stream.write_all(&request).await?;
        // The server closes the connection once it has passed the request on.
        let _bytes = stream.read_to_end(&mut Vec::new()).await?;
        Ok(())
    }

    /// First of the configured hosts that answers, with TLS as configured.
    async fn reach(&self) -> io::Result<AnyStream> {
        let mut last = malformed("the connection string names no host");
        for (index, host) in self.config.get_hosts().iter().enumerate() {
            let ports = self.config.get_ports();
            let port = ports
                .get(index)
                .or_else(|| ports.first())
                .copied()
                .unwrap_or(DEFAULT_PORT);
            match self.reach_host(host, port).await {
                Ok(stream) => return Ok(stream),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn reach_host(&self, host: &Host, port: u16) -> io::Result<AnyStream> {
        let name = match host {
            Host::Unix(directory) => {
                let socket = directory.join(format!(".s.PGSQL.{port}"));
                return Ok(Box::new(UnixStream::connect(socket).await?));
            }
            Host::Tcp(name) => name,
        };
        let mut stream = TcpStream::connect((name.as_str(), port)).await?;
        stream.set_nodelay(true)?;
        let mode = self.config.get_ssl_mode();
        if mode == SslMode::Disable {
            return Ok(Box::new(stream));
        }
        let mut request = BytesMut::new();
        frontend::ssl_request(&mut request);
        stream.write_all(&request).await?;
        if stream.read_u8().await? == b'S' {
            let server = ServerName::try_from(name.clone())
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
            let connector = TlsConnector::from(Arc::clone(&self.tls));
            return Ok(Box::new(connector.connect(server, stream).await?));
        }
        if mode == SslMode::Prefer {
            return Ok(Box::new(stream));
        }
        Err(malformed("the server does not offer TLS"))
    }

    async fn log_in(&self, stream: &mut AnyStream, user: &str) -> io::Result<()> {
        let password = self.config.get_password().unwrap_or_default();
        loop {
            let mut answer = BytesMut::new();
            let asked = login_message(stream).await?;
            if matches!(asked, Message::AuthenticationOk) {
                return Ok(());
            } else if let Message::AuthenticationSasl(offered) = asked {
                scram(stream, &offered, password).await?;
            } else if let Message::AuthenticationMd5Password(asked) = asked {
                let hash = md5_hash(user.as_bytes(), password, asked.salt());
                frontend::password_message(hash.as_bytes(), &mut answer)?;
            } else if matches!(asked, Message::AuthenticationCleartextPassword) {
                frontend::password_message(password, &mut answer)?;
            } else {
                return Err(malformed("the server asks for an unknown kind of login"));
            }
            stream.write_all(&answer).await?;
        }
    }
}

async fn scram(
    stream: &mut AnyStream,
    offered: &AuthenticationSaslBody,
    password: &[u8],
) -> io::Result<()> {
    if !offered.mechanisms().any(|name| Ok(name == SCRAM_SHA_256))? {
        return Err(malformed("the server offers no SCRAM-SHA-256"));
    }
    let mut scram = ScramSha256::new(password, ChannelBinding::unsupported());
    let mut first = BytesMut::new();
    frontend::sasl_initial_response(SCRAM_SHA_256, scram.message(), &mut first)?;
    stream.write_all(&first).await?;
    let Message::AuthenticationSaslContinue(challenge) = login_message(stream).await? else {
        return Err(malformed("no SCRAM challenge"));
    };
    scram.update(challenge.data())?;
    let mut second = BytesMut::new();
    frontend::sasl_response(scram.message(), &mut second)?;
    stream.write_all(&second).await?;
    let Message::AuthenticationSaslFinal(proof) = login_message(stream).await? else {
        return Err(malformed("no SCRAM proof"));
    };
    scram.finish(proof.data())
}

/// Reads exactly one message, so that nothing after it is lost with a buffer.
async fn login_message(stream: &mut AnyStream) -> io::Result<Message> {
    let mut header = [0; 5];
    let _read = stream.read_exact(&mut header).await?;
    let [tag, length @ ..] = header;
    let length = usize::try_from(u32::from_be_bytes(length))
        .ok()
        .and_then(|length| length.checked_sub(4))
        // Before the login the other side can be anything.
        .filter(|length| *length <= 1 << 16)
        .ok_or_else(|| malformed("message length"))?;
    let mut body = vec![0; length];
    let _length = stream.read_exact(&mut body).await?;
    if tag == b'E' {
        return Err(refused(&Frame::new(tag, body.into())));
    }
    let mut whole = BytesMut::new();
    whole.put_slice(&header);
    whole.put_slice(&body);
    Message::parse(&mut whole)?.ok_or_else(|| malformed("message length"))
}

/// Reads what the server tells between the login and its first `ReadyForQuery`.
async fn settle(stream: AnyStream) -> io::Result<(Backend, Vec<Frame>)> {
    let mut frames = Frames::new(stream);
    let mut parameters = Vec::new();
    let mut key = None;
    loop {
        let frame = frames.next().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
        match frame.tag() {
            b'S' => parameters.push(frame),
            b'K' => key = Some(cancel_key(frame.body())?),
            b'E' => return Err(refused(&frame)),
            b'Z' => {
                let key = key.ok_or_else(|| malformed("no key for cancel requests"))?;
                return Ok((Backend::new(frames.into_source()?, key), parameters));
            }
            _ => {}
        }
    }
}

/// Reads the two numbers of a `BackendKeyData` message or of a cancel request.
pub(crate) fn cancel_key(body: &Bytes) -> io::Result<Key> {
    let numbers: &[u8; 8] = body
        .as_ref()
        .try_into()
        .map_err(|_| malformed("key for cancel requests"))?;
    let [a, b, c, d, secret @ ..] = *numbers;
    let process = i32::from_be_bytes([a, b, c, d]);
    Ok(Key::new(process, i32::from_be_bytes(secret)))
}

/// The server's own words in an `ErrorResponse`.
pub(crate) fn refused(error: &Frame) -> io::Error {
    io::Error::other(field(error, MESSAGE_FIELD).unwrap_or_else(|| "unknown error".to_owned()))
}

/// Field `name` of an `ErrorResponse`.
pub(crate) fn field(error: &Frame, name: u8) -> Option<String> {
    error
        .body()
        .split(|byte| *byte == 0)
        .find_map(|field| field.strip_prefix(&[name]))
        .map(|text| String::from_utf8_lossy(text).into_owned())
}
