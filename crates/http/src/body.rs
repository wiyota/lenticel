//! What makes two requests the same although their bodies differ.
//!
//! Client libraries put random values in a body: the boundary of a multipart
//! body, and the nonce by which the service recognizes a repeated request.
//! Programs put in the current time. An attempt after a crash has other values
//! for the same request.

use std::ops::Range;

use hyper::body::Bytes;
use hyper::header::{self, HeaderMap};
use jiff::Timestamp;
use lenticel_core::{EffectSlot, without_now};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};

/// Part of a multipart body that holds the JSON object.
const JSON_PART: &str = "payload_json";
const BLANK_LINE: &[u8] = b"\r\n\r\n";
/// Characters of a nonce. Discord takes at most 25.
const NONCE: usize = 24;

/// A JSON field by which a service recognizes a request that it already carried out.
///
/// The program's own value of the field does not count when requests are
/// compared. It is replaced by one that stays the same when the request is sent
/// again, so that the service carries it out only once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NonceField {
    path_end: String,
    field: String,
    switch: Option<String>,
}

impl NonceField {
    /// The field `field` of `POST` requests whose path ends with `path_end`.
    ///
    /// The object is the body, or the part `payload_json` of a multipart body.
    #[must_use]
    pub fn new(path_end: impl Into<String>, field: impl Into<String>) -> Self {
        Self {
            path_end: path_end.into(),
            field: field.into(),
            switch: None,
        }
    }

    /// Sets the field `switch` to `true` too, for a service that otherwise ignores the nonce.
    #[must_use]
    pub fn switched_on_by(mut self, switch: impl Into<String>) -> Self {
        self.switch = Some(switch.into());
        self
    }

    pub(crate) fn is_for(&self, path: &str) -> bool {
        path.ends_with(&self.path_end)
    }

    fn remove(&self, object: &mut Map<String, Value>) {
        for field in [Some(&self.field), self.switch.as_ref()]
            .into_iter()
            .flatten()
        {
            let _program_value = object.remove(field);
        }
    }
}

/// A body with a JSON object in it.
struct WithObject {
    object: Map<String, Value>,
    range: Range<usize>,
}

impl WithObject {
    fn find(headers: &HeaderMap, body: &[u8]) -> Option<Self> {
        let range = match boundary(headers) {
            Some(boundary) => part(body, boundary, JSON_PART)?,
            None => 0..body.len(),
        };
        let object = serde_json::from_slice(body.get(range.clone())?).ok()?;
        Some(Self { object, range })
    }
}

/// Digest of what stays the same in `body`, sent `now`, when the program sends the request again.
pub(crate) fn digest(
    headers: &HeaderMap,
    body: &[u8],
    nonce: Option<&NonceField>,
    now: Timestamp,
) -> [u8; 32] {
    let boundary = boundary(headers);
    let mut digest = Sha256::new();
    let mut add = |bytes: &[u8]| {
        let bytes = without_now(bytes, now);
        match boundary {
            Some(boundary) => add_without(&mut digest, &bytes, boundary.as_bytes()),
            None => digest.update(&bytes),
        }
    };
    let found = nonce.and_then(|nonce| Some((nonce, WithObject::find(headers, body)?)));
    if let Some((field, mut found)) = found {
        field.remove(&mut found.object);
        add(body.get(..found.range.start).unwrap_or_default());
        add(Value::Object(found.object).to_string().as_bytes());
        add(body.get(found.range.end..).unwrap_or_default());
    } else {
        add(body);
    }
    digest.finalize().into()
}

/// `body` with the nonce that belongs to the request at `slot` of the event `seed`.
pub(crate) fn with_nonce(
    headers: &HeaderMap,
    body: &Bytes,
    field: &NonceField,
    seed: &[u8; 32],
    slot: &EffectSlot,
) -> Bytes {
    let Some(mut found) = WithObject::find(headers, body) else {
        return body.clone();
    };
    let nonce = nonce(seed, slot);
    let _program_value = found
        .object
        .insert(field.field.clone(), Value::String(nonce));
    if let Some(switch) = &field.switch {
        let _program_switch = found.object.insert(switch.clone(), Value::Bool(true));
    }
    let object = Value::Object(found.object).to_string();
    let before = body.get(..found.range.start).unwrap_or_default();
    let after = body.get(found.range.end..).unwrap_or_default();
    Bytes::from([before, object.as_bytes(), after].concat())
}

fn nonce(seed: &[u8; 32], slot: &EffectSlot) -> String {
    let key = slot.key();
    let digest = Sha256::new()
        .chain_update(seed)
        .chain_update(key.body_digest())
        .chain_update(slot.occurrence().get().to_be_bytes())
        .chain_update(key.method())
        .chain_update(b" ")
        .chain_update(key.uri())
        .finalize();
    let mut text = format!("{:x}", Bytes::copy_from_slice(&digest));
    text.truncate(NONCE);
    text
}

/// The boundary of a multipart body.
fn boundary(headers: &HeaderMap) -> Option<&str> {
    let content_type = headers.get(header::CONTENT_TYPE)?.to_str().ok()?;
    let (kind, parameters) = content_type.split_once(';')?;
    if !kind.trim().eq_ignore_ascii_case("multipart/form-data") {
        return None;
    }
    parameters.split(';').find_map(|parameter| {
        let (name, value) = parameter.split_once('=')?;
        let value = value.trim().trim_matches('"');
        (name.trim().eq_ignore_ascii_case("boundary") && !value.is_empty()).then_some(value)
    })
}

/// The field `name`, if `body` is multipart.
pub(crate) fn field<'a>(headers: &HeaderMap, body: &'a [u8], name: &str) -> Option<&'a [u8]> {
    body.get(part(body, boundary(headers)?, name)?)
}

/// Where the content of the part `name` is in a multipart `body`.
fn part(body: &[u8], boundary: &str, name: &str) -> Option<Range<usize>> {
    let named = find(body, format!("name=\"{name}\"").as_bytes(), 0)?;
    let start = find(body, BLANK_LINE, named)?.checked_add(BLANK_LINE.len())?;
    let end = find(body, format!("\r\n--{boundary}").as_bytes(), start)?;
    Some(start..end)
}

/// Adds `bytes`, but not the occurrences of `skipped`.
fn add_without(digest: &mut Sha256, bytes: &[u8], skipped: &[u8]) {
    let mut start = 0;
    while let Some(at) = find(bytes, skipped, start) {
        digest.update(bytes.get(start..at).unwrap_or_default());
        start = at.saturating_add(skipped.len());
    }
    digest.update(bytes.get(start..).unwrap_or_default());
}

/// Where `wanted`, which is not empty, first occurs in `bytes` from `start` on.
fn find(bytes: &[u8], wanted: &[u8], start: usize) -> Option<usize> {
    bytes
        .get(start..)?
        .windows(wanted.len())
        .position(|window| window == wanted)?
        .checked_add(start)
}
