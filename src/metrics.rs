//! Counts of what has happened, served in the Prometheus text format.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use telegraph::connection::Usage;
use telegraph::guard::Guard;
use telegraph::metrics::Text;

use crate::tenant::parts;

pub const INGEST: &str = "pointsman_ingest_requests_total";
pub const DELIVERIES: &str = "pointsman_deliveries_total";
pub const DEAD_LETTERED: &str = "pointsman_dead_lettered_total";
pub const DROPPED: &str = "pointsman_dropped_total";
pub const DISCARDED: &str = "pointsman_dead_letters_discarded_total";
pub const RELOADS: &str = "pointsman_config_reloads_total";
pub const RETRIES_PENDING: &str = "pointsman_retries_pending";
pub const UNREAD: &str = "pointsman_unread_records";
pub const DISK_USED: &str = "pointsman_disk_used_bytes";
pub const DISK_LIMIT: &str = "pointsman_disk_limit_bytes";
pub const LIMITED: &str = "pointsman_limited_total";
pub const TENANT_DISK: &str = "pointsman_tenant_disk_used_bytes";
pub const TENANT_WAITING: &str = "pointsman_tenant_waiting_events";
pub const OLD_TOKEN: &str = "pointsman_old_token_requests_total";
pub const SPANS: &str = "pointsman_spans_total";

const HELP: [(&str, &str, &str); 15] = [
    (
        INGEST,
        "counter",
        "Requests to post an event, by the status answered.",
    ),
    (
        DELIVERIES,
        "counter",
        "Attempts to deliver an event, by how they ended.",
    ),
    (
        DEAD_LETTERED,
        "counter",
        "Events given up on and written to a dead-letter file.",
    ),
    (DROPPED, "counter", "Events given up on and discarded."),
    (
        DISCARDED,
        "counter",
        "Dead letters removed to stay within their size limit.",
    ),
    (RELOADS, "counter", "Config reloads, applied or refused."),
    (
        RETRIES_PENDING,
        "gauge",
        "Events waiting to be tried again.",
    ),
    (
        UNREAD,
        "gauge",
        "Stored records the destination has yet to get past.",
    ),
    (DISK_USED, "gauge", "Bytes counted against the disk limit."),
    (DISK_LIMIT, "gauge", "The disk limit in bytes."),
    (
        LIMITED,
        "counter",
        "Events refused because their tenant had reached a limit.",
    ),
    (
        TENANT_DISK,
        "gauge",
        "Bytes counted against the disk limit of a tenant.",
    ),
    (
        TENANT_WAITING,
        "gauge",
        "Events of a tenant that wait to be delivered or tried again.",
    ),
    (
        OLD_TOKEN,
        "counter",
        "Requests let in with the single token. Remove it when this stands still.",
    ),
    (
        SPANS,
        "counter",
        "Spans of sampled traces, by whether they reached the collector or were dropped.",
    ),
];

/// A metric and its labels, such as `tenant="shop",destination="a"`.
type Series = (&'static str, String);

#[derive(Default)]
pub struct Metrics {
    series: Mutex<BTreeMap<Series, u64>>,
    /// What tenants used, for signalbox. Kept apart, so that removing a destination takes nothing
    /// back.
    totals: Usage,
}

impl Metrics {
    /// Where what is used is counted.
    pub fn totals(&self) -> Usage {
        self.totals.clone()
    }

    /// An event of this tenant was accepted.
    pub fn received(&self, tenant: &str) {
        self.totals.add(tenant, "", "received", 1);
    }

    /// Something that happened for a destination, named as in the config: a subscription of signalbox.
    pub fn used(&self, destination: &str, measure: &str) {
        let (tenant, name) = parts(destination);
        let resource = format!("subscription/{name}");
        self.totals.add(tenant, &resource, measure, 1);
    }

    /// Adds `by` to a series. Adding nothing makes it show before anything has happened.
    pub fn add(&self, name: &'static str, labels: &str, by: u64) {
        *self.series().entry((name, labels.to_string())).or_default() += by;
    }

    pub fn set(&self, name: &'static str, labels: &str, value: u64) {
        self.series().insert((name, labels.to_string()), value);
    }

    pub fn remove(&self, name: &'static str, labels: &str) {
        self.series().remove(&(name, labels.to_string()));
    }

    /// Everything counted, with `gauges` that are only worked out when asked for.
    pub fn render(
        &self,
        gauges: Vec<(&'static str, String, u64)>,
        guard: Option<&Guard>,
    ) -> String {
        let mut all = self.series().clone();
        for (name, labels, value) in gauges {
            all.insert((name, labels), value);
        }
        let mut text = Text::default();
        for (name, kind, help) in HELP {
            let mut series = all.iter().filter(|((n, _), _)| *n == name).peekable();
            if series.peek().is_none() {
                continue;
            }
            text.head(name, kind, help);
            for ((_, labels), value) in series {
                text.sample(name, labels, value);
            }
        }
        if let Some(guard) = guard {
            guard.metrics("pointsman", &mut text);
        }
        text.finish()
    }

    fn series(&self) -> MutexGuard<'_, BTreeMap<Series, u64>> {
        self.series.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The label naming a tenant. Names hold nothing that needs escaping.
pub fn tenant(name: &str) -> String {
    format!("tenant=\"{name}\"")
}

/// The labels naming a destination, by its key.
pub fn destination(key: &str) -> String {
    let (owner, name) = parts(key);
    format!("{},destination=\"{name}\"", tenant(owner))
}
