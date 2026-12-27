//! How an accepted event is stored in the log.

use std::borrow::Cow;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::binding::Mode;
use crate::tenant::DEFAULT;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Whose event it is.
    pub tenant: String,
    /// The keys of its destinations, resolved when the event was accepted.
    pub to: Vec<String>,
    pub mode: Mode,
    pub attributes: BTreeMap<String, String>,
    pub body: Vec<u8>,
    /// The `traceparent` and `tracestate` headers it arrived with, to be passed on.
    pub trace: BTreeMap<String, String>,
}

/// The first byte of every record.
const VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
struct Meta<'a> {
    // Absent for the default tenant, as in records written before there were others.
    #[serde(default = "default_tenant", skip_serializing_if = "is_default")]
    tenant: Cow<'a, str>,
    to: Cow<'a, [String]>,
    attributes: Cow<'a, BTreeMap<String, String>>,
    // Absent from records written before this was kept.
    #[serde(default, skip_serializing_if = "no_entries")]
    trace: Cow<'a, BTreeMap<String, String>>,
}

fn default_tenant() -> Cow<'static, str> {
    Cow::Borrowed(DEFAULT)
}

fn is_default(tenant: &str) -> bool {
    tenant == DEFAULT
}

fn no_entries(map: &BTreeMap<String, String>) -> bool {
    map.is_empty()
}

impl Record {
    /// A version, the content mode, the length of the JSON that follows, that JSON and then the
    /// body as it is.
    pub fn encode(&self) -> Vec<u8> {
        let meta = Meta {
            tenant: Cow::Borrowed(&self.tenant),
            to: Cow::Borrowed(&self.to),
            attributes: Cow::Borrowed(&self.attributes),
            trace: Cow::Borrowed(&self.trace),
        };
        let meta = serde_json::to_vec(&meta).expect("strings always serialize");
        let length = u32::try_from(meta.len()).expect("headers are far below 4 GiB");
        let mode = match self.mode {
            Mode::Binary => 0,
            Mode::Structured => 1,
        };
        let mut bytes = Vec::with_capacity(6 + meta.len() + self.body.len());
        bytes.extend([VERSION, mode]);
        bytes.extend(length.to_le_bytes());
        bytes.extend(meta);
        bytes.extend(&self.body);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let short = || "the record is cut short".to_string();
        let (&[version, mode], rest) = bytes.split_first_chunk().ok_or_else(short)?;
        if version != VERSION {
            return Err(format!("unknown record version {version}"));
        }
        let mode = match mode {
            0 => Mode::Binary,
            1 => Mode::Structured,
            other => return Err(format!("unknown content mode {other}")),
        };
        let (length, rest) = rest.split_first_chunk().ok_or_else(short)?;
        let length = u32::from_le_bytes(*length) as usize;
        let (meta, body) = rest.split_at_checked(length).ok_or_else(short)?;
        let meta: Meta =
            serde_json::from_slice(meta).map_err(|problem| format!("bad record: {problem}"))?;
        Ok(Self {
            tenant: meta.tenant.into_owned(),
            to: meta.to.into_owned(),
            mode,
            attributes: meta.attributes.into_owned(),
            body: body.to_vec(),
            trace: meta.trace.into_owned(),
        })
    }
}
