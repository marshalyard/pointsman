//! One attempt to deliver an event over HTTP.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use http::header::{HeaderName, HeaderValue, CONTENT_TYPE, RETRY_AFTER};
use http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};
use telegraph::client::{describe, Http};
use telegraph::identity::{Identity, HEADER, SHORT};

use crate::binding::Mode;
use crate::config::{Destination, Retry};
use crate::record::Record;

/// What the HTTP binding says to encode in a header value: anything outside printable ASCII,
/// besides space, `"` and `%`.
const ENCODED: &AsciiSet = &CONTROLS.add(b' ').add(b'"').add(b'%');
/// The most a receiver can ask us to wait.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(3600);
/// How much of a response is read to keep its connection usable.
const MAX_RESPONSE: usize = 64 * 1024;

/// What all deliveries are sent with.
#[derive(Clone)]
pub(super) struct Sender {
    pub client: Http,
    /// Signs for destinations that ask for it.
    pub own: Option<Identity>,
}

pub(super) enum Outcome {
    /// With the status answered.
    Delivered(u16),
    /// May succeed later. `status` is absent when there was no answer.
    Failed {
        reason: String,
        retry_after: Option<Duration>,
        status: Option<u16>,
    },
    /// Will not succeed however often it is tried.
    Rejected { reason: String, status: Option<u16> },
}

/// The request for an event, in the content mode it arrived in.
fn request(
    destination: &Destination,
    record: Record,
    own: Option<&Identity>,
) -> Result<Request<Full<Bytes>>, String> {
    let value = |name: &str, value: &str| {
        HeaderValue::from_str(value).map_err(|_| format!("`{name}` cannot be sent in a header"))
    };
    let mut headers = HeaderMap::new();
    match record.mode {
        Mode::Structured => {
            let json = HeaderValue::from_static("application/cloudevents+json");
            headers.insert(CONTENT_TYPE, json);
        }
        Mode::Binary => {
            for (name, text) in &record.attributes {
                if name == "datacontenttype" {
                    headers.insert(CONTENT_TYPE, value(name, text)?);
                    continue;
                }
                let header = HeaderName::try_from(format!("ce-{name}"))
                    .map_err(|_| format!("`{name}` cannot be a header"))?;
                let text = utf8_percent_encode(text, ENCODED).to_string();
                headers.insert(header, value(name, &text)?);
            }
        }
    }
    for (name, text) in &record.trace {
        let header = HeaderName::try_from(name).map_err(|_| format!("bad header `{name}`"))?;
        headers.insert(header, value(name, text)?);
    }
    for (name, text) in &destination.headers {
        let header = HeaderName::try_from(name).map_err(|_| format!("bad header `{name}`"))?;
        headers.insert(header, value(name, text)?);
    }
    // Made for each attempt, as it is only valid for a minute.
    if let (Some(signed), Some(own)) = (&destination.signed, own) {
        let token = own.token(&signed.caller, &[&signed.audience], SHORT);
        headers.insert(HEADER, value("the token", &token)?);
    }
    let mut request = Request::new(Full::new(Bytes::from(record.body)));
    *request.method_mut() = Method::POST;
    *request.uri_mut() = destination.url.clone();
    *request.headers_mut() = headers;
    Ok(request)
}

pub(super) async fn send(sender: &Sender, to: &Destination, record: Record) -> Outcome {
    let request = match request(to, record, sender.own.as_ref()) {
        Ok(request) => request,
        Err(reason) => {
            return Outcome::Rejected {
                reason,
                status: None,
            }
        }
    };
    let failed = |reason| Outcome::Failed {
        reason,
        retry_after: None,
        status: None,
    };
    let response = match tokio::time::timeout(to.timeout, sender.client.request(request)).await {
        Err(_) => return failed("timed out".into()),
        Ok(Err(problem)) => return failed(describe(&problem)),
        Ok(Ok(response)) => response,
    };
    let status = response.status();
    let retry_after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| parse_retry_after(v.to_str().ok()?));
    // The status decides; the body is read only so that the connection can be reused.
    let body = Limited::new(response.into_body(), MAX_RESPONSE).collect();
    let _ = tokio::time::timeout(to.timeout, body).await;

    let reason = format!("status {}", status.as_u16());
    let answered = Some(status.as_u16());
    if status.is_success() {
        Outcome::Delivered(status.as_u16())
    } else if status.is_server_error()
        || status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
    {
        Outcome::Failed {
            reason,
            retry_after,
            status: answered,
        }
    } else {
        Outcome::Rejected {
            reason,
            status: answered,
        }
    }
}

/// Seconds, or a date to wait until.
fn parse_retry_after(value: &str) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let until = httpdate::parse_http_date(value).ok()?;
    until.duration_since(SystemTime::now()).ok()
}

/// How long to wait after `attempts` tries: doubling, with jitter so that events that failed
/// together do not all return together.
pub(super) fn wait(retry: Retry, attempts: u32, retry_after: Option<Duration>) -> Duration {
    let doubled = 1u32.checked_shl(attempts.saturating_sub(1));
    let longest = retry
        .backoff
        .checked_mul(doubled.unwrap_or(u32::MAX))
        .map_or(retry.max_backoff, |wait| wait.min(retry.max_backoff));
    let half = longest / 2;
    let random = RandomState::new().hash_one(attempts);
    let spread = u64::try_from(half.as_nanos()).unwrap_or(u64::MAX - 1);
    let jittered = half + Duration::from_nanos(random % (spread + 1));
    retry_after.map_or(jittered, |asked| jittered.max(asked.min(MAX_RETRY_AFTER)))
}
