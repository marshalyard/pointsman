//! Delivering stored events to their destinations.
//!
//! Each destination has a task that reads the log from its cursor. An event leaves that path
//! once it is delivered, dead-lettered, dropped or saved in the destination's retry journal.

mod dead;
pub mod journal;
pub(crate) mod send;
mod worker;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use telegraph::client;
use telegraph::deletion::Deletions;
use telegraph::identity::Identity;
use telegraph::live::Live;
use telegraph::{error, warn};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::log::{sync_dir, Log};
use crate::metrics;
use crate::tenant::{file_name, from_file_name, parts, Held};
use dead::DeadLetters;
use journal::Journal;
use send::Sender;
use worker::{decode, Store, Worker};

/// How often log segments every destination has passed are deleted.
const PRUNE_EVERY: Duration = Duration::from_millis(200);
const REMOVED: &str = "the destination was removed from the config";

/// The running delivery tasks. Dropping this leaves them running.
pub struct Delivery {
    config: Arc<Live<Config>>,
    log: Arc<Log>,
    files: Files,
    sender: Sender,
    /// The tenants of which nothing is delivered or kept.
    deletions: Deletions,
    trusts_any: bool,
    workers: BTreeMap<String, Running>,
    /// Bytes counted against the disk limit for destinations that are not configured.
    retired: BTreeMap<String, u64>,
    stopping: watch::Sender<bool>,
}

struct Running {
    task: JoinHandle<u64>,
    /// How many events its retry journal holds.
    waiting: Arc<AtomicUsize>,
}

/// Starts one task for each destination. Must be called within a Tokio runtime.
///
/// Fails, changing nothing, if a destination that still has events is missing from the config,
/// unless `drop_removed` says to dead-letter them. `own` signs for destinations that ask for it.
pub fn start(
    config: Arc<Live<Config>>,
    log: Arc<Log>,
    drop_removed: bool,
    own: Option<Identity>,
) -> io::Result<Delivery> {
    start_removing(config, log, drop_removed, own, Deletions::default())
}

/// As [`start`], and serves nothing of the tenants that `deletions` says were deleted.
pub fn start_removing(
    config: Arc<Live<Config>>,
    log: Arc<Log>,
    drop_removed: bool,
    own: Option<Identity>,
    deletions: Deletions,
) -> io::Result<Delivery> {
    let deleted = |tenant: &str| deletions.is_deleted(tenant);
    config.replace(config.get().without(deleted));
    let current = config.get();
    let files = Files::new(log.dir())?;
    files.remove(deleted)?;
    log.remove_cursors(deleted)?;
    log.set_limits(&current.limits());
    check_removed(&current, &log, &files, &deletions, drop_removed)?;
    let _ = release(&current, &log);

    let (client, trusts_any) = client::http(needs_tls(&current))?;
    let mut stores = Vec::new();
    for name in current.destinations.keys() {
        stores.push((name.clone(), files.store(name)?));
    }
    // Dead letters of destinations no longer configured still take up space.
    let mut retired = BTreeMap::new();
    let letters: BTreeSet<String> = names_in(&files.dead, ".jsonl")?
        .into_iter()
        .map(|name| name.strip_suffix(".old").map_or(name.clone(), String::from))
        .collect();
    for name in letters {
        if !current.destinations.contains_key(&name) {
            let bytes = DeadLetters::open(files.letters(&name))?.bytes();
            log.count_other_files(parts(&name).0, Held::default(), dead(bytes));
            retired.insert(name, bytes);
        }
    }
    let mut delivery = Delivery {
        config: config.clone(),
        log: log.clone(),
        files,
        sender: Sender { client, own },
        deletions,
        trusts_any,
        workers: BTreeMap::new(),
        retired,
        stopping: watch::Sender::new(false),
    };
    for (name, store) in stores {
        delivery.spawn(name, store);
    }
    tokio::spawn(prune(config, log));
    Ok(delivery)
}

fn needs_tls(config: &Config) -> bool {
    let mut destinations = config.destinations.values();
    destinations.any(|d| d.url.scheme_str() == Some("https"))
}

impl Delivery {
    fn spawn(&mut self, name: String, store: Store) {
        // Its files are counted by the worker from here on.
        if let Some(bytes) = self.retired.remove(&name) {
            let tenant = parts(&name).0;
            self.log
                .count_other_files(tenant, dead(bytes), Held::default());
        }
        let waiting = Arc::new(AtomicUsize::new(0));
        let worker = Worker::new(
            name.clone(),
            self.config.clone(),
            self.log.clone(),
            self.sender.clone(),
            store,
            waiting.clone(),
            self.stopping.subscribe(),
        );
        let task = tokio::spawn(worker.run());
        self.workers.insert(name, Running { task, waiting });
    }

    /// Starts nothing new, and returns once what is being sent has ended and been recorded.
    pub async fn shutdown(&mut self) {
        self.stopping.send_replace(true);
        for running in std::mem::take(&mut self.workers).into_values() {
            let _ = running.task.await;
        }
    }

    /// Throws away what waits for the destinations of deleted tenants, without delivering it, and
    /// removes those destinations. Nothing to do is quick.
    pub async fn remove_deleted(&mut self) {
        for tenant in self.deletions.wanted() {
            match self.remove_tenant(&tenant).await {
                Ok(()) => self.deletions.done(&tenant),
                Err(problem) => {
                    error!("cannot remove tenant {tenant}: {problem}");
                    self.deletions.failed(&tenant, &problem.to_string());
                }
            }
        }
    }

    async fn remove_tenant(&mut self, tenant: &str) -> io::Result<()> {
        let its = |name: &str| name == tenant;
        let old = self.config.get();
        // A worker whose destination has gone ends, and drops what it was sending.
        self.config.replace(old.without(its));
        let theirs = old.destinations.keys().filter(|key| its(parts(key).0));
        for name in theirs {
            let Some(running) = self.workers.remove(name) else {
                continue;
            };
            let counted = running.task.await.map_err(io::Error::other)?;
            let labels = metrics::destination(name);
            self.log.metrics().remove(metrics::RETRIES_PENDING, &labels);
            self.retired.insert(name.clone(), counted);
        }
        self.files.remove(its)?;
        self.log.remove_cursors(its)?;
        let retired = self.retired.keys().filter(|name| its(parts(name).0));
        for name in retired.cloned().collect::<Vec<_>>() {
            if let Some(bytes) = self.retired.remove(&name) {
                self.log
                    .count_other_files(tenant, dead(bytes), Held::default());
            }
        }
        self.log.passed(tenant, self.log.next_offset());
        Ok(())
    }

    /// Replaces the config with `new`, or changes nothing and says why.
    pub async fn reload(&mut self, new: Config) -> Result<(), String> {
        // Or what a deleted tenant had would count as removed here, and hold the reload up.
        self.remove_deleted().await;
        let new = new.without(|tenant| self.deletions.is_deleted(tenant));
        let old = self.config.get();
        let mut problems = needing_restart(&old, &new);
        if needs_tls(&new) && !self.trusts_any {
            problems.push("there are no trusted certificates for https destinations".into());
        }
        let removed: Vec<String> = old
            .destinations
            .keys()
            .filter(|name| !new.destinations.contains_key(*name))
            .cloned()
            .collect();
        let routes = old.tenants.values().flat_map(|tenant| &tenant.routes);
        let routed: BTreeSet<&String> = routes.flat_map(|route| &route.to).collect();
        // Records queued before the last reload may still follow older routes.
        let log = self.log.clone();
        tokio::task::spawn_blocking(move || log.flush())
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())?;
        for name in &removed {
            if routed.contains(name) {
                problems.push(format!(
                    "`{name}` cannot be removed while routes name it: first reload without them"
                ));
            } else if self.is_waiting(name).map_err(|error| error.to_string())? {
                problems.push(format!(
                    "`{name}` cannot be removed while events are waiting for it"
                ));
            }
        }
        if !problems.is_empty() {
            return Err(problems.join("\n"));
        }

        let mut added = Vec::new();
        for name in new.destinations.keys() {
            if old.destinations.contains_key(name) {
                continue;
            }
            // Only events accepted from now on are for it.
            let store = self.log.save_cursor(name, self.log.next_offset());
            let store = store.and_then(|()| self.files.store(name));
            added.push((name.clone(), store.map_err(|error| error.to_string())?));
        }
        self.log.set_max_disk(new.storage.max_disk);
        self.log.set_limits(&new.limits());
        self.config.replace(new);
        for name in removed {
            let running = self
                .workers
                .remove(&name)
                .expect("one for each destination");
            // Waited for, so that two tasks never share a destination's files.
            let counted = running.task.await.map_err(|error| error.to_string())?;
            let labels = metrics::destination(&name);
            self.log.metrics().remove(metrics::RETRIES_PENDING, &labels);
            self.retired.insert(name, counted);
        }
        for (name, store) in added {
            self.spawn(name, store);
        }
        Ok(())
    }

    /// Whether any stored event has yet to be delivered to `name`, or given up on.
    pub(crate) fn is_waiting(&self, name: &str) -> io::Result<bool> {
        // Read before the journal's count: an event is in the journal before the cursor
        // passes it.
        let cursor = self.log.cursor(name).unwrap_or(0);
        // There is none for a destination of a deleted tenant, for which nothing waits.
        let Some(running) = self.workers.get(name) else {
            return Ok(false);
        };
        if running.waiting.load(Ordering::Acquire) > 0 {
            return Ok(true);
        }
        let mut reader = self.log.reader(cursor);
        while let Some((_, record)) = reader.next_record()? {
            if decode(&record)?.to.iter().any(|to| to == name) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The settings that differ and are only read at startup.
fn needing_restart(old: &Config, new: &Config) -> Vec<String> {
    let changed = [
        ("server.listen", old.server.listen != new.server.listen),
        ("storage.path", old.storage.path != new.storage.path),
        (
            "storage.durability",
            old.storage.durability != new.storage.durability,
        ),
        (
            "storage.group_commit_wait",
            old.storage.group_commit_wait != new.storage.group_commit_wait,
        ),
        ("stationmaster", old.stationmaster != new.stationmaster),
        ("tracing", old.tracing != new.tracing),
        ("logbook", old.logbook != new.logbook),
    ];
    changed
        .into_iter()
        .filter(|(_, differs)| *differs)
        .map(|(field, _)| format!("{field} cannot change without a restart"))
        .collect()
}

/// Tells the log how far each tenant's destinations are, and returns how far all are.
fn release(config: &Config, log: &Log) -> u64 {
    // Read first: a tenant without destinations has nothing before this that waits.
    let next = log.next_offset();
    let mut all: Option<u64> = None;
    let mut each: BTreeMap<&str, u64> = config
        .tenants
        .keys()
        .map(|name| (name.as_str(), next))
        .collect();
    for key in config.destinations.keys() {
        let cursor = log.cursor(key).unwrap_or(0);
        all = Some(all.map_or(cursor, |least| least.min(cursor)));
        let least = each.entry(parts(key).0).or_insert(next);
        *least = cursor.min(*least);
    }
    for (tenant, offset) in each {
        log.passed(tenant, offset);
    }
    // Without destinations nothing waits, so nothing has to be kept.
    all.unwrap_or(next)
}

/// What is left of a destination that is no longer configured.
fn dead(bytes: u64) -> Held {
    Held { bytes, events: 0 }
}

async fn prune(config: Arc<Live<Config>>, log: Arc<Log>) {
    loop {
        tokio::time::sleep(PRUNE_EVERY).await;
        let current = config.get();
        let (pruning, keep) = (log.clone(), release(&current, &log));
        let pruned = tokio::task::spawn_blocking(move || pruning.prune(keep)).await;
        if let Ok(Err(problem)) = pruned {
            warn!("cannot delete old segments: {problem}");
        }
    }
}

struct Files {
    retry: std::path::PathBuf,
    dead: std::path::PathBuf,
}

impl Files {
    fn new(dir: &Path) -> io::Result<Self> {
        let files = Self {
            retry: dir.join("retry"),
            dead: dir.join("dead"),
        };
        fs::create_dir_all(&files.retry)?;
        fs::create_dir_all(&files.dead)?;
        sync_dir(dir)?;
        Ok(files)
    }

    fn journal(&self, name: &str) -> std::path::PathBuf {
        self.retry.join(format!("{}.journal", file_name(name)))
    }

    /// Removes the journals and dead letters of the tenants that `gone` says are no more.
    fn remove(&self, gone: impl Fn(&str) -> bool) -> io::Result<()> {
        for dir in [&self.retry, &self.dead] {
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let name = entry.file_name();
                // What the default tenant has is named without one, and it is never deleted.
                let tenant = name.to_str().and_then(|name| name.split_once('@'));
                if tenant.is_some_and(|(tenant, _)| gone(tenant)) {
                    fs::remove_file(entry.path())?;
                }
            }
            sync_dir(dir)?;
        }
        Ok(())
    }

    fn letters(&self, name: &str) -> std::path::PathBuf {
        self.dead.join(format!("{}.jsonl", file_name(name)))
    }

    fn store(&self, name: &str) -> io::Result<Store> {
        Ok(Store {
            journal: Journal::open(&self.journal(name))?,
            dead: DeadLetters::open(self.letters(name))?,
        })
    }
}

/// The keys of the destinations with files in `dir` that end in `suffix`.
fn names_in(dir: &Path, suffix: &str) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        if let Some(name) = name.to_str().and_then(|n| n.strip_suffix(suffix)) {
            names.push(from_file_name(name));
        }
    }
    Ok(names)
}

/// Deals with events that wait for a destination the config no longer has.
fn check_removed(
    config: &Config,
    log: &Log,
    files: &Files,
    deletions: &Deletions,
    drop: bool,
) -> io::Result<()> {
    // What names a destination of a deleted tenant is never delivered, and nobody is asked about it.
    let known =
        |name: &str| config.destinations.contains_key(name) || deletions.is_deleted(parts(name).0);
    let mut waiting: BTreeMap<String, usize> = BTreeMap::new();

    let mut journals = BTreeSet::new();
    for name in names_in(&files.retry, ".journal")? {
        if !known(&name) {
            let count = Journal::open(&files.journal(&name))?.len();
            if count > 0 {
                *waiting.entry(name.clone()).or_default() += count;
            }
            journals.insert(name);
        }
    }
    // A record names its destinations, whether or not they ever ran.
    let mut letters: BTreeMap<String, DeadLetters> = BTreeMap::new();
    let mut reader = log.reader(0);
    while let Some((offset, bytes)) = reader.next_record()? {
        let record = decode(&bytes)?;
        log.count_stored(&record.tenant, offset, &bytes);
        for name in &record.to {
            if known(name) || offset < log.cursor(name).unwrap_or(0) {
                continue;
            }
            *waiting.entry(name.clone()).or_default() += 1;
            if drop {
                if !letters.contains_key(name) {
                    let opened = DeadLetters::open(files.letters(name))?;
                    letters.insert(name.clone(), opened);
                }
                let dead = letters.get_mut(name).expect("just inserted");
                dead.add(&record, 0, REMOVED);
                // Written as they come, to keep memory flat however many there are.
                dead.commit(None)?;
            }
        }
    }

    if !drop && !waiting.is_empty() {
        let list: Vec<String> = waiting
            .iter()
            .map(|(name, count)| format!("`{name}` ({count} waiting)"))
            .collect();
        return Err(io::Error::other(format!(
            "destinations missing from the config still have events: {}. Restore them, or start \
             with --drop-removed to dead-letter the events",
            list.join(", ")
        )));
    }
    for name in &journals {
        let mut store = files.store(name)?;
        while let Some(due) = store.journal.take_due(u64::MAX)? {
            store.dead.add(&decode(&due.record)?, due.attempts, REMOVED);
            store.journal.done(due.id);
        }
        store.dead.commit(None)?;
        fs::remove_file(files.journal(name))?;
        sync_dir(&files.retry)?;
    }
    // So that they do not count as waiting again.
    for name in letters.keys() {
        log.save_cursor(name, log.next_offset())?;
    }
    Ok(())
}
