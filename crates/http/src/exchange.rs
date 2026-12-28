//! One request to the real service.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::{BodyExt as _, Full, LengthLimitError, Limited};
use hyper::body::Bytes;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Uri};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use jiff::Timestamp;
use lenticel_core::{EffectKey, EffectSlot, FailureKind, RecordedOutcome, RecordedResponse};
use tokio::time::timeout;

use crate::body::{self, NonceField};
use crate::done::DoneBefore;
use crate::effects::Attempt;
use crate::service::{RequestNumber, Service};

/// Largest response kept in the journal.
const LARGEST_RESPONSE: usize = 8 * 1024 * 1024;
/// Longest wait for a whole response.
const PATIENCE: Duration = Duration::from_secs(120);

/// Headers that belong to one connection, and those the client sets itself.
const NOT_FORWARDED: [HeaderName; 11] = [
    header::CONNECTION,
    header::CONTENT_LENGTH,
    header::HOST,
    HeaderName::from_static("keep-alive"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
    CAUSE,
];

/// Set by the preload to `none` on requests that no event caused.
const CAUSE: HeaderName = HeaderName::from_static("lenticel-turn");

/// Why the container sends a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cause {
    /// An event, as far as is known.
    Turn,
    /// Its own background work, such as its start.
    Background,
}

/// A [`Destination`] setting that cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestinationError(String);

impl fmt::Display for DestinationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unusable destination: {}", self.0)
    }
}

impl Error for DestinationError {}

fn unusable(error: impl fmt::Display) -> DestinationError {
    DestinationError(error.to_string())
}

/// The services behind an [`crate::EffectPort`], by the host that the container asks for.
///
/// The container cannot reach any other host through the port.
#[derive(Debug, Clone, Default)]
pub struct Destinations {
    by_host: BTreeMap<String, Destination>,
}

impl Destinations {
    /// No service yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sends requests for `host`, such as `discord.com`, to `destination`.
    #[must_use]
    pub fn with(mut self, host: &str, destination: Destination) -> Self {
        let _previous = self.by_host.insert(host.to_ascii_lowercase(), destination);
        self
    }

    /// The names that the container knows the services by.
    pub fn hosts(&self) -> impl Iterator<Item = &str> {
        self.by_host.keys().map(String::as_str)
    }

    /// The path ends of [`Destination::with_polls`].
    pub fn polls(&self) -> impl Iterator<Item = &str> {
        let polls = self.by_host.values().flat_map(|service| &service.polls);
        polls.map(String::as_str)
    }

    pub(crate) fn of(&self, outbound: &Outbound) -> Option<&Destination> {
        self.by_host.get(&outbound.host)
    }
}

/// What a header is at the moment.
type LiveValue = Arc<dyn Fn() -> Option<String> + Send + Sync>;

/// Where a service is.
#[derive(Clone)]
enum Place {
    /// Behind this URL, which does not end with a slash.
    Url(String),
    /// In this process.
    Here(Arc<dyn Service>),
}

/// One service.
#[derive(Clone)]
pub struct Destination {
    place: Place,
    headers: HeaderMap,
    segment: Option<Segment>,
    live_headers: Vec<(HeaderName, LiveValue)>,
    polls: Vec<String>,
    left: Vec<String>,
    answers: Vec<(String, RecordedResponse)>,
    nonce: Option<NonceField>,
    done_before: Vec<(DoneBefore, RecordedResponse)>,
}

impl Destination {
    /// The service at `base`, such as `https://discord.com`.
    ///
    /// # Errors
    ///
    /// Returns [`DestinationError`] if `base` is not an absolute URL.
    pub fn new(base: &str) -> Result<Self, DestinationError> {
        let base = base.trim_end_matches('/');
        let uri: Uri = base.parse().map_err(unusable)?;
        if uri.scheme().is_none() || uri.authority().is_none() {
            return Err(unusable("the base URL has no host"));
        }
        Ok(Self::at(Place::Url(base.to_owned())))
    }

    /// `service`, in the process of the runner.
    #[must_use]
    pub fn here(service: Arc<dyn Service>) -> Self {
        Self::at(Place::Here(service))
    }

    fn at(place: Place) -> Self {
        Self {
            place,
            headers: HeaderMap::new(),
            segment: None,
            live_headers: Vec::new(),
            polls: Vec::new(),
            left: Vec::new(),
            answers: Vec::new(),
            nonce: None,
            done_before: Vec::new(),
        }
    }

    /// Sets `name` to `value` on every request, over what the container sent.
    ///
    /// This is how the real credentials get in: the container has placeholders.
    ///
    /// # Errors
    ///
    /// Returns [`DestinationError`] if either is not valid in a header.
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self, DestinationError> {
        let name: HeaderName = name.parse().map_err(unusable)?;
        let mut value: HeaderValue = value.parse().map_err(unusable)?;
        value.set_sensitive(true);
        let _previous = self.headers.insert(name, value);
        Ok(self)
    }

    /// Sets `name` to what `value` returns when a request is sent, for credentials that are replaced
    /// from time to time. Without a value, or with one that is not valid in a header, the request
    /// goes out as [`Self::with_header`] left it.
    ///
    /// # Errors
    ///
    /// Returns [`DestinationError`] if `name` is not valid.
    pub fn with_live_header(
        mut self,
        name: &str,
        value: impl Fn() -> Option<String> + Send + Sync + 'static,
    ) -> Result<Self, DestinationError> {
        let name: HeaderName = name.parse().map_err(unusable)?;
        self.live_headers.push((name, Arc::new(value)));
        Ok(self)
    }

    /// Sends `prefix` and `secret` in place of the first part of the path that starts with `prefix`,
    /// for a service that takes its credentials there.
    ///
    /// # Errors
    ///
    /// Returns [`DestinationError`] if `secret` has other characters than letters, digits and `-_.~:`.
    pub fn with_secret_in_path(
        mut self,
        prefix: impl Into<String>,
        secret: &str,
    ) -> Result<Self, DestinationError> {
        let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.~:".contains(&byte);
        if secret.is_empty() || !secret.bytes().all(is_plain) {
            return Err(unusable("a secret that cannot be in a path"));
        }
        let prefix = prefix.into();
        self.segment = Some(Segment {
            full: format!("{prefix}{secret}"),
            prefix,
        });
        Ok(self)
    }

    /// Leaves requests whose path ends with `path_end` to the runner, as [`crate::Poll`]s. The program
    /// asks for its events with them.
    #[must_use]
    pub fn with_polls(mut self, path_end: impl Into<String>) -> Self {
        self.polls.push(path_end.into());
        self
    }

    /// Leaves requests whose path ends with `path_end` to the runner, as [`crate::Poll`]s, though the
    /// program does not get its events in answer.
    #[must_use]
    pub fn with_left(mut self, path_end: impl Into<String>) -> Self {
        self.left.push(path_end.into());
        self
    }

    /// Answers requests whose path ends with `path_end` with `response` instead of asking the
    /// service.
    #[must_use]
    pub fn with_answer(mut self, path_end: impl Into<String>, response: RecordedResponse) -> Self {
        self.answers.push((path_end.into(), response));
        self
    }

    /// Has the service recognize a request that is sent again.
    ///
    /// Works for turns that know their event, see [`crate::TurnEffects::for_event`].
    #[must_use]
    pub fn with_nonce(mut self, nonce: NonceField) -> Self {
        self.nonce = Some(nonce);
        self
    }

    /// Has the program get `response` when a request that is sent again is answered with `sign`.
    #[must_use]
    pub fn with_done_before(mut self, sign: DoneBefore, response: RecordedResponse) -> Self {
        self.done_before.push((sign, response));
        self
    }

    /// What the program is told when the service answered a repeated request to `path` with
    /// `outcome`.
    fn told_again(&self, path: &str, outcome: RecordedOutcome) -> RecordedOutcome {
        let mut signs = self.done_before.iter();
        match signs.find(|(sign, _)| sign.is_said_by(path, &outcome)) {
            Some((_, first)) => RecordedOutcome::Response(first.clone()),
            None => outcome,
        }
    }

    /// The nonce field that `outbound` has or may have.
    fn nonce_of(&self, outbound: &Outbound) -> Option<&NonceField> {
        self.nonce
            .as_ref()
            .filter(|nonce| outbound.method == Method::POST && nonce.is_for(outbound.path()))
    }

    /// What identifies `outbound` in the journal. Headers are left out: they
    /// carry credentials and values that change between attempts.
    pub(crate) fn key(&self, outbound: &Outbound) -> EffectKey {
        EffectKey::new(
            outbound.method.as_str(),
            format!("{}{}", outbound.host, outbound.path_and_query),
            body::digest(
                &outbound.headers,
                &outbound.body,
                self.nonce_of(outbound),
                Timestamp::now(),
            ),
        )
    }

    /// `outbound` as it goes out for `slot` of the event `seed`.
    pub(crate) fn stamped(
        &self,
        mut outbound: Outbound,
        seed: &[u8; 32],
        slot: &EffectSlot,
    ) -> Outbound {
        if let Some(nonce) = self.nonce_of(&outbound) {
            outbound.body = body::with_nonce(&outbound.headers, &outbound.body, nonce, seed, slot);
        }
        outbound
    }

    pub(crate) fn answer(&self, outbound: &Outbound) -> Option<&RecordedResponse> {
        let mut answers = self.answers.iter();
        let answer = answers.find(|(end, _)| ends(outbound.path(), end));
        answer.map(|(_, response)| response)
    }

    pub(crate) fn is_polled_by(&self, outbound: &Outbound) -> bool {
        let mut ends_left = self.polls.iter().chain(&self.left);
        ends_left.any(|end| ends(outbound.path(), end))
    }

    fn request(&self, outbound: Outbound) -> Result<Request<Bytes>, hyper::http::Error> {
        let path_and_query = match &self.segment {
            Some(segment) => segment.put_into(&outbound.path_and_query),
            None => outbound.path_and_query,
        };
        let uri = match &self.place {
            Place::Url(base) => format!("{base}{path_and_query}"),
            Place::Here(_) => format!("http://{}{path_and_query}", outbound.host),
        };
        let mut request = Request::builder()
            .method(outbound.method)
            .uri(uri)
            .body(outbound.body)?;
        let headers = request.headers_mut();
        for (name, value) in forwarded(&outbound.headers) {
            let _new = headers.append(name, value.clone());
        }
        for (name, value) in &self.headers {
            let _previous = headers.insert(name, value.clone());
        }
        for (name, value) in &self.live_headers {
            if let Some(Ok(mut value)) = value().map(HeaderValue::try_from) {
                value.set_sensitive(true);
                let _previous = headers.insert(name, value);
            }
        }
        Ok(request)
    }
}

/// Whether `path` ends with `end`. Services that name their methods there do not mind the case.
fn ends(path: &str, end: &str) -> bool {
    let start = path.len().checked_sub(end.len());
    let tail = start.and_then(|start| path.as_bytes().get(start..));
    tail.is_some_and(|tail| tail.eq_ignore_ascii_case(end.as_bytes()))
}

/// The part of the path that has the credentials.
#[derive(Clone)]
struct Segment {
    prefix: String,
    full: String,
}

impl Segment {
    fn put_into(&self, path_and_query: &str) -> String {
        let path = path_and_query.split('?').next().unwrap_or_default();
        let query = path_and_query.strip_prefix(path).unwrap_or_default();
        let mut parts: Vec<_> = path.split('/').collect();
        if let Some(part) = parts.iter_mut().find(|part| part.starts_with(&self.prefix)) {
            *part = &self.full;
        }
        parts.join("/") + query
    }
}

impl fmt::Debug for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let place = match &self.place {
            Place::Url(base) => base,
            Place::Here(_) => "this process",
        };
        f.debug_struct("Destination")
            .field("place", &place)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

/// A request of the container, read completely.
#[derive(Debug, Clone)]
pub(crate) struct Outbound {
    method: Method,
    /// In lower case and without a port.
    host: String,
    path_and_query: String,
    headers: HeaderMap,
    body: Bytes,
}

impl Outbound {
    pub(crate) fn cause(&self) -> Cause {
        match self.headers.get(CAUSE) {
            Some(value) if value == "none" => Cause::Background,
            Some(_) | None => Cause::Turn,
        }
    }

    fn path(&self) -> &str {
        let path = self.path_and_query.split_once('?');
        path.map_or(&self.path_and_query, |(path, _)| path)
    }

    pub(crate) fn method(&self) -> &str {
        self.method.as_str()
    }

    pub(crate) fn query(&self) -> Option<&str> {
        self.path_and_query.split_once('?').map(|(_, query)| query)
    }

    pub(crate) const fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub(crate) const fn body(&self) -> &Bytes {
        &self.body
    }

    pub(crate) fn new(method: Method, uri: &Uri, headers: HeaderMap, body: Bytes) -> Self {
        let path_and_query = uri
            .path_and_query()
            .map_or("/", |path| path.as_str())
            .to_owned();
        let host = headers
            .get(header::HOST)
            .and_then(|host| host.to_str().ok());
        let host = host.unwrap_or_default().split(':').next();
        Self {
            method,
            host: host.unwrap_or_default().to_ascii_lowercase(),
            path_and_query,
            headers,
            body,
        }
    }
}

/// Sends requests to their [`Destination`].
#[derive(Debug, Clone)]
pub(crate) struct Sender {
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
}

impl Sender {
    pub(crate) fn new() -> Result<Self, DestinationError> {
        let connector = HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
            .map_err(unusable)?
            .https_or_http()
            .enable_all_versions()
            .build();
        // A reused connection may break after the request went out, which hyper would then repeat.
        let client = Client::builder(TokioExecutor::new())
            .retry_canceled_requests(false)
            .build(connector);
        Ok(Self { client })
    }

    pub(crate) async fn send(
        &self,
        destination: &Destination,
        outbound: Outbound,
        number: Option<RequestNumber>,
        attempt: Attempt,
    ) -> RecordedOutcome {
        let path = outbound.path().to_owned();
        let outcome = match timeout(PATIENCE, self.exchange(destination, outbound, number)).await {
            Ok(Ok(response)) => RecordedOutcome::Response(response),
            Ok(Err(failure)) => failure,
            Err(elapsed) => failed(FailureKind::TimedOut, &elapsed),
        };
        match attempt {
            Attempt::First => outcome,
            Attempt::Repeated => destination.told_again(&path, outcome),
        }
    }

    async fn exchange(
        &self,
        destination: &Destination,
        outbound: Outbound,
        number: Option<RequestNumber>,
    ) -> Result<RecordedResponse, RecordedOutcome> {
        let request = destination
            .request(outbound)
            .map_err(|error| failed(FailureKind::Refused, &error))?;
        if let Place::Here(service) = &destination.place {
            return kept(service.serve(request, number).await);
        }
        let response = self
            .client
            .request(request.map(Full::new))
            .await
            .map_err(|error| failed(FailureKind::Refused, &error))?;
        let (parts, body) = response.into_parts();
        let body = Limited::new(body, LARGEST_RESPONSE)
            .collect()
            .await
            .map_err(|error| failed(kind_of(error.as_ref()), error.as_ref()))?;
        let headers = forwarded(&parts.headers)
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect();
        Ok(RecordedResponse::new(
            parts.status.as_u16(),
            headers,
            body.to_bytes().to_vec(),
        ))
    }
}

/// `outcome` of a service in this process, unless it is too large for the journal.
fn kept(outcome: RecordedOutcome) -> Result<RecordedResponse, RecordedOutcome> {
    let RecordedOutcome::Response(response) = outcome else {
        return Err(outcome);
    };
    if response.body().len() <= LARGEST_RESPONSE {
        return Ok(response);
    }
    Err(RecordedOutcome::TransportFailure {
        kind: FailureKind::ResponseTooLarge,
        detail: format!("more than {LARGEST_RESPONSE} bytes"),
    })
}

pub(crate) fn forwarded(headers: &HeaderMap) -> impl Iterator<Item = (&HeaderName, &HeaderValue)> {
    headers
        .iter()
        .filter(|(name, _)| !NOT_FORWARDED.contains(name))
}

fn kind_of(error: &(dyn Error + Send + Sync + 'static)) -> FailureKind {
    if error.is::<LengthLimitError>() {
        FailureKind::ResponseTooLarge
    } else {
        FailureKind::Refused
    }
}

/// Describes `error` with its causes: hyper's own message is only "client error".
fn failed(kind: FailureKind, error: &dyn Error) -> RecordedOutcome {
    let mut detail = error.to_string();
    let mut cause = error.source();
    while let Some(inner) = cause {
        detail = format!("{detail}: {inner}");
        cause = inner.source();
    }
    RecordedOutcome::TransportFailure { kind, detail }
}
