//! Jobs in the form of HTTP requests, which the container takes with a server of its own.

use std::fmt;
use std::net::SocketAddr;

use http_body_util::{BodyExt as _, Full, LengthLimitError, Limited};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use lenticel_core::RecordedResponse;
use serde_json::{Value, json};
use tokio::net::TcpStream;

use crate::exchange::forwarded;

/// Separates the first line from the body.
const LINE_END: u8 = b'\n';

/// The bytes of a job or of its reply are not what they should be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Malformed(String);

impl fmt::Display for Malformed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "malformed job: {}", self.0)
    }
}

impl std::error::Error for Malformed {}

fn malformed(error: impl fmt::Display) -> Malformed {
    Malformed(error.to_string())
}

/// The container did not reply to a [`JobRequest`], though it may have worked on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unanswered(String);

impl fmt::Display for Unanswered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no reply to a job: {}", self.0)
    }
}

impl std::error::Error for Unanswered {}

fn unanswered(error: impl fmt::Display) -> Unanswered {
    Unanswered(error.to_string())
}

/// A request that another program leaves for the container, as the payload of a
/// [`lenticel_core::Job`].
///
/// Its bytes are a line of JSON with the method, the path and the headers, and then the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRequest {
    method: Method,
    path: Uri,
    headers: HeaderMap,
    body: Bytes,
}

impl JobRequest {
    /// A request with `method`, such as `POST`, for `path`, which starts with a slash and may
    /// have a query.
    ///
    /// # Errors
    ///
    /// If either cannot be in a request.
    pub fn new(method: &str, path: &str, body: impl Into<Bytes>) -> Result<Self, Malformed> {
        if !path.starts_with('/') {
            return Err(Malformed(format!("not a path: {path}")));
        }
        Ok(Self {
            method: method.parse().map_err(malformed)?,
            path: path.parse().map_err(malformed)?,
            headers: HeaderMap::new(),
            body: body.into(),
        })
    }

    /// Adds a header. Those that belong to one connection, such as `connection` and `host`, are
    /// not passed on.
    ///
    /// # Errors
    ///
    /// If it cannot be in a request.
    pub fn with_header(mut self, name: &str, value: &[u8]) -> Result<Self, Malformed> {
        let name = HeaderName::try_from(name).map_err(malformed)?;
        let value = HeaderValue::from_bytes(value).map_err(malformed)?;
        let _another = self.headers.append(name, value);
        Ok(self)
    }

    /// The payload of the job.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let headers = self.headers.iter();
        let headers = headers.map(|(name, value)| (name.as_str(), value.as_bytes()));
        let head = json!({
            "method": self.method.as_str(),
            "path": self.path.to_string(),
            "headers": in_json(headers),
        });
        joined(&head, &self.body)
    }

    /// Reads the payload of a job.
    ///
    /// # Errors
    ///
    /// If it is not one of [`encode`](Self::encode).
    pub fn decode(payload: &[u8]) -> Result<Self, Malformed> {
        let (head, body) = parted(payload)?;
        let text = |name: &str| head.get(name).and_then(Value::as_str).unwrap_or_default();
        let request = Self::new(text("method"), text("path"), body.to_vec())?;
        out_of_json(&head)?
            .iter()
            .try_fold(request, |request, (name, value)| {
                request.with_header(name, value)
            })
    }

    /// Hands the request to the container's server at `address`, on a connection of its own, and
    /// waits for the whole reply.
    ///
    /// A reply with more than `largest` bytes is replaced by one that says so, with the status 502.
    ///
    /// # Errors
    ///
    /// If the connection ends before the reply does.
    pub async fn hand_to(
        self,
        address: SocketAddr,
        largest: usize,
    ) -> Result<JobReply, Unanswered> {
        let stream = TcpStream::connect(address).await.map_err(unanswered)?;
        let handshake = http1::handshake(TokioIo::new(stream)).await;
        let (mut sender, connection) = handshake.map_err(unanswered)?;
        let mut request = Request::new(Full::new(self.body));
        *request.method_mut() = self.method;
        *request.uri_mut() = self.path;
        let headers = request.headers_mut();
        headers.extend(
            forwarded(&self.headers).map(|(name, value)| (Some(name.clone()), value.clone())),
        );
        // Not the port, which is another one each time the container starts.
        let _former = headers.insert(header::HOST, HeaderValue::from_static("localhost"));
        // Nothing of the turn waits for another request then.
        let _another = headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
        let exchange = async move {
            let response = sender.send_request(request).await.map_err(unanswered)?;
            JobReply::read(response, largest).await
        };
        let ((), reply) = tokio::join!(
            async {
                if let Err(error) = connection.await {
                    tracing::debug!(%error, "the connection of a job ended");
                }
            },
            exchange
        );
        reply
    }
}

/// What the container replied to a [`JobRequest`], as the bytes of a [`lenticel_core::JobEnd::Reply`].
///
/// They are a line of JSON with the status and the headers, and then the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobReply(RecordedResponse);

impl JobReply {
    /// `response` as the reply to a job, such as one that whoever runs the container refuses.
    #[must_use]
    pub const fn new(response: RecordedResponse) -> Self {
        Self(response)
    }

    async fn read<B>(response: Response<B>, largest: usize) -> Result<Self, Unanswered>
    where
        B: hyper::body::Body<Data = Bytes, Error = hyper::Error> + Send,
    {
        let (parts, body) = response.into_parts();
        let body = match Limited::new(body, largest).collect().await {
            Ok(body) => body.to_bytes().to_vec(),
            Err(error) if error.is::<LengthLimitError>() => return Ok(Self::too_large(largest)),
            Err(error) => return Err(unanswered(error)),
        };
        let headers = forwarded(&parts.headers)
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect();
        let status = parts.status.as_u16();
        Ok(Self(RecordedResponse::new(status, headers, body)))
    }

    fn too_large(largest: usize) -> Self {
        let status = StatusCode::BAD_GATEWAY.as_u16();
        let why = format!("the reply has more than {largest} bytes");
        Self(RecordedResponse::new(status, Vec::new(), why.into_bytes()))
    }

    /// The reply.
    #[must_use]
    pub const fn response(&self) -> &RecordedResponse {
        &self.0
    }

    /// The bytes that whoever left the job gets.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let headers = self.0.headers().iter();
        let headers = headers.map(|(name, value)| (name.as_str(), value.as_slice()));
        let head = json!({ "status": self.0.status(), "headers": in_json(headers) });
        joined(&head, self.0.body())
    }

    /// Reads those bytes.
    ///
    /// # Errors
    ///
    /// If they are not from [`encode`](Self::encode).
    pub fn decode(bytes: &[u8]) -> Result<Self, Malformed> {
        let (head, body) = parted(bytes)?;
        let status = head.get("status").and_then(Value::as_u64);
        let status = status.and_then(|status| u16::try_from(status).ok());
        let status = status.ok_or_else(|| malformed("no status"))?;
        let headers = out_of_json(&head)?;
        Ok(Self(RecordedResponse::new(status, headers, body.to_vec())))
    }
}

fn joined(head: &Value, body: &[u8]) -> Vec<u8> {
    let mut bytes = head.to_string().into_bytes();
    bytes.push(LINE_END);
    bytes.extend_from_slice(body);
    bytes
}

fn parted(bytes: &[u8]) -> Result<(Value, &[u8]), Malformed> {
    let mut parts = bytes.splitn(2, |byte| *byte == LINE_END);
    let (Some(head), Some(body)) = (parts.next(), parts.next()) else {
        return Err(malformed("no first line"));
    };
    Ok((serde_json::from_slice(head).map_err(malformed)?, body))
}

/// The value of a header is bytes, each of which becomes the character with its number.
fn in_json<'a>(headers: impl Iterator<Item = (&'a str, &'a [u8])>) -> Value {
    let text = |value: &[u8]| value.iter().copied().map(char::from).collect::<String>();
    headers
        .map(|(name, value)| json!([name, text(value)]))
        .collect()
}

fn out_of_json(head: &Value) -> Result<Vec<(String, Vec<u8>)>, Malformed> {
    let headers = head.get("headers").and_then(Value::as_array);
    let headers = headers.ok_or_else(|| malformed("no headers"))?;
    let read = headers.iter().map(|header| {
        let mut pair = header.as_array()?.iter().map(Value::as_str);
        let (name, value) = (pair.next()??, pair.next()??);
        let value: Option<_> = value.chars().map(|c| u8::try_from(c).ok()).collect();
        Some((name.to_owned(), value?))
    });
    read.collect::<Option<_>>()
        .ok_or_else(|| malformed("an unreadable header"))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    use super::*;

    proptest! {
        #[test]
        fn a_request_survives_its_bytes(
            path in "/[a-z/]{0,9}(\\?[a-z=]{0,9})?",
            value in prop::collection::vec(0x21..=0xff_u8, 0..9).prop_map(|mut value| {
                value.retain(|byte| *byte != 0x7f);
                value
            }),
            body in prop::collection::vec(any::<u8>(), 0..40),
        ) {
            let request = JobRequest::new("POST", &path, body)
                .and_then(|request| request.with_header("x-a", &value))
                .and_then(|request| request.with_header("x-a", b"another"))
                .expect("request");
            prop_assert_eq!(JobRequest::decode(&request.encode()), Ok(request));
        }

        #[test]
        fn a_reply_survives_its_bytes(
            status in 100..600_u16,
            value in prop::collection::vec(any::<u8>(), 0..9),
            body in prop::collection::vec(any::<u8>(), 0..40),
        ) {
            let headers = vec![("x-a".to_owned(), value)];
            let reply = JobReply(RecordedResponse::new(status, headers, body));
            prop_assert_eq!(JobReply::decode(&reply.encode()), Ok(reply));
        }

        #[test]
        fn any_bytes_are_read_without_a_panic(bytes in prop::collection::vec(any::<u8>(), 0..60)) {
            let _read = JobRequest::decode(&bytes);
            let _reply = JobReply::decode(&bytes);
        }
    }

    #[test]
    fn what_cannot_be_a_request_is_refused() {
        assert!(JobRequest::new("POST", "http://example.com/", "").is_err());
        assert!(JobRequest::new("PO ST", "/", "").is_err());
        assert!(JobRequest::new("POST", "/a b", "").is_err());
        let request = JobRequest::new("GET", "/", "").expect("request");
        assert!(request.with_header("a", b"b\r\nc: d").is_err());
    }

    /// A server that answers one request with `answer`: its address, and what it was sent.
    async fn server(answer: &'static str) -> (SocketAddr, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let serving = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = [0; 4096];
            let read = stream.read(&mut buffer).await.expect("read");
            stream.write_all(answer.as_bytes()).await.expect("write");
            String::from_utf8_lossy(&buffer[..read]).into_owned()
        });
        (address, serving)
    }

    fn request() -> JobRequest {
        JobRequest::new("PUT", "/do?x=1", "work")
            .and_then(|request| request.with_header("x-kept", b"yes"))
            .and_then(|request| request.with_header("host", b"elsewhere"))
            .expect("request")
    }

    #[tokio::test]
    async fn a_server_gets_the_request_alone_on_its_connection() {
        let answer = "HTTP/1.1 201 Created\r\nx-b: c\r\nconnection: close\r\n\r\ndone";
        let (address, serving) = server(answer).await;
        let reply = request().hand_to(address, 4).await.expect("reply");
        let headers = vec![("x-b".to_owned(), b"c".to_vec())];
        let expected = RecordedResponse::new(201, headers, b"done".to_vec());
        assert_eq!(reply.response(), &expected);
        let sent = serving.await.expect("served").to_ascii_lowercase();
        let (first, others) = sent.split_once("\r\n").expect("lines");
        assert_eq!(first, "put /do?x=1 http/1.1");
        assert!(others.contains("x-kept: yes\r\n"), "{others}");
        assert!(others.contains("host: localhost\r\n"), "{others}");
        assert!(others.contains("connection: close\r\n"), "{others}");
        assert!(!others.contains("elsewhere"), "{others}");
        assert!(others.ends_with("\r\n\r\nwork"), "{others}");
    }

    #[tokio::test]
    async fn a_reply_that_is_too_large_is_none_of_the_containers() {
        let (address, _serving) = server("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\ndone").await;
        let reply = request().hand_to(address, 3).await.expect("reply");
        assert_eq!(reply.response().status(), 502);
    }

    #[tokio::test]
    async fn half_a_reply_is_none() {
        for answer in ["", "HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\ndone"] {
            let (address, _serving) = server(answer).await;
            assert!(request().hand_to(address, 99).await.is_err(), "{answer}");
        }
    }
}
