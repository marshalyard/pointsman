//! What each tenant uses of what all share, and the limits on it (ADR 11).

use std::collections::{BTreeMap, VecDeque};
use std::time::Instant;

pub use telegraph::tenant::{key, parts, split_path, DEFAULT};

/// How much a tenant may use. `None` is without a limit of its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Limits {
    /// Bytes on disk: events that wait, retries and dead letters.
    pub max_disk: Option<u64>,
    /// Events that wait: accepted and not yet tried, or to be tried again.
    pub max_waiting: Option<u64>,
    pub events_per_second: Option<u32>,
}

/// Which limit an event would exceed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Limit {
    Disk,
    Waiting,
    Rate,
}

impl Limit {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disk => "max_disk",
            Self::Waiting => "max_waiting",
            Self::Rate => "events_per_second",
        }
    }
}

/// What the files of a destination hold.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    pub bytes: u64,
    /// Events that will be tried again.
    pub events: u64,
}

#[derive(Default)]
pub struct Accounts(BTreeMap<String, Account>);

#[derive(Default)]
struct Account {
    limits: Limits,
    /// The offset and size of each event in the log that some destination has yet to get past.
    stored: VecDeque<(u64, u64)>,
    stored_bytes: u64,
    files: Held,
    /// How many events may come at once, and when that was worked out.
    allowance: Option<(f64, Instant)>,
}

impl Accounts {
    fn account(&mut self, tenant: &str) -> &mut Account {
        if !self.0.contains_key(tenant) {
            self.0.insert(tenant.into(), Account::default());
        }
        self.0.get_mut(tenant).expect("just inserted")
    }

    /// Replaces the limits of all tenants. What they use stays.
    pub fn set_limits(&mut self, all: &BTreeMap<String, Limits>) {
        for (tenant, account) in &mut self.0 {
            if !all.contains_key(tenant) {
                account.limits = Limits::default();
            }
        }
        for (tenant, limits) in all {
            self.account(tenant).limits = *limits;
        }
    }

    /// Whether an event may come now, by how many came in the last second.
    pub fn arrives(&mut self, tenant: &str, now: Instant) -> Result<(), Limit> {
        let account = self.account(tenant);
        let Some(rate) = account.limits.events_per_second else {
            return Ok(());
        };
        let most = f64::from(rate);
        let left = account.allowance.map_or(most, |(left, at)| {
            let since = now.saturating_duration_since(at).as_secs_f64();
            (left + since * most).min(most)
        });
        if left < 1.0 {
            account.allowance = Some((left, now));
            return Err(Limit::Rate);
        }
        account.allowance = Some((left - 1.0, now));
        Ok(())
    }

    /// Whether there is room for an event of this size.
    pub fn room(&mut self, tenant: &str, bytes: u64) -> Result<(), Limit> {
        let account = self.account(tenant);
        let limits = account.limits;
        if limits
            .max_disk
            .is_some_and(|most| account.bytes() + bytes > most)
        {
            return Err(Limit::Disk);
        }
        if limits
            .max_waiting
            .is_some_and(|most| account.waiting() >= most)
        {
            return Err(Limit::Waiting);
        }
        Ok(())
    }

    /// Counts an event that is in the log. Offsets only grow.
    pub fn stored(&mut self, tenant: &str, offset: u64, bytes: u64) {
        let account = self.account(tenant);
        account.stored.push_back((offset, bytes));
        account.stored_bytes += bytes;
    }

    /// Forgets the events before `offset`, as all of the tenant's destinations are past them.
    pub fn passed(&mut self, tenant: &str, offset: u64) {
        let account = self.account(tenant);
        while let Some(&(at, bytes)) = account.stored.front().filter(|(at, _)| *at < offset) {
            debug_assert!(at < offset);
            account.stored.pop_front();
            account.stored_bytes -= bytes;
        }
    }

    /// Records that the files of one of its destinations went from holding `before` to `now`.
    pub fn files(&mut self, tenant: &str, before: Held, now: Held) {
        let files = &mut self.account(tenant).files;
        files.bytes = (files.bytes + now.bytes).saturating_sub(before.bytes);
        files.events = (files.events + now.events).saturating_sub(before.events);
    }

    /// The bytes on disk and the waiting events of a tenant.
    pub fn used(&self, tenant: &str) -> (u64, u64) {
        self.0
            .get(tenant)
            .map_or((0, 0), |account| (account.bytes(), account.waiting()))
    }
}

impl Account {
    fn bytes(&self) -> u64 {
        self.stored_bytes + self.files.bytes
    }

    fn waiting(&self) -> u64 {
        self.stored.len() as u64 + self.files.events
    }
}

/// How the files of a destination are called, by its [`key`]. A name cannot hold an `@`.
pub fn file_name(key: &str) -> String {
    key.replace('/', "@")
}

/// The [`key`] of the destination whose files are called this.
pub fn from_file_name(name: &str) -> String {
    name.replace('@', "/")
}
