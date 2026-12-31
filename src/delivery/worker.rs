//! The task that delivers one destination's events.

use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use telegraph::live::Live;
use telegraph::trace::{self, Context, Kind};
use telegraph::{info, warn};
use tokio::sync::watch;
use tokio::task::{spawn_blocking, JoinError, JoinSet};
use tokio::time::MissedTickBehavior;

use super::dead::DeadLetters;
use super::journal::Journal;
use super::send::{self, Outcome, Sender};
use crate::config::{Config, Destination, OnFailure};
use crate::log::{Log, Reader};
use crate::metrics;
use crate::record::Record;
use crate::tenant::{parts, Held};

/// How often the cursor is saved. Events finished since then are sent again after a crash.
const TICK: Duration = Duration::from_millis(200);
/// How many records for other destinations are passed over before letting other tasks run.
const SKIP: usize = 256;
/// How long a destination may be behind before its events are moved out of the log. A burst is over
/// sooner than that.
const PATIENCE: Duration = Duration::from_secs(1);
/// How many bytes of events are moved at once.
const ASIDE: usize = 1 << 20;
/// The least time between two log lines about events given up on, so that an outage does not
/// write a line for every event.
const GAVE_UP_EVERY: Duration = Duration::from_secs(1);

/// A destination's files.
pub(super) struct Store {
    pub journal: Journal,
    pub dead: DeadLetters,
}

impl Store {
    fn held(&self) -> Held {
        Held {
            bytes: self.journal.bytes() + self.dead.bytes(),
            events: self.journal.len() as u64,
        }
    }

    /// Returns how many dead letters were discarded to stay within `limit`.
    fn commit(&mut self, limit: Option<u64>) -> io::Result<u64> {
        // Dead letters first: an event leaves the journal only once it is written.
        let discarded = self.dead.commit(limit)?;
        self.journal.commit()?;
        Ok(discarded)
    }
}

/// Where an event being sent came from.
#[derive(Clone, Copy)]
enum Source {
    Log(u64),
    Journal(u64),
}

struct Attempt {
    source: Source,
    /// Including this one.
    number: u32,
    /// The stored form of the event.
    record: Vec<u8>,
    outcome: Outcome,
}

pub(super) struct Worker {
    name: String,
    config: Arc<Live<Config>>,
    log: Arc<Log>,
    sender: Sender,
    /// `None` only while its files are being written on another thread.
    store: Option<Store>,
    reader: Reader,
    /// The offset after the last record read from the log.
    position: u64,
    /// Records from the log that are being sent, which the cursor must not pass.
    unsettled: BTreeSet<u64>,
    saved: u64,
    /// What its files held when they were last counted.
    counted: Held,
    /// How many events its retry journal holds, for a reload to see.
    waiting: Arc<AtomicUsize>,
    in_flight: JoinSet<Attempt>,
    failing: bool,
    /// Since when it has been too busy to read what is no longer the newest part of the log.
    behind: Option<Instant>,
    /// When a line about an event given up on was last written, and how many were left out since.
    gave_up: Option<Instant>,
    left_out: u64,
    /// Set when the process is stopping.
    stopping: watch::Receiver<bool>,
}

fn task(problem: JoinError) -> io::Error {
    io::Error::other(problem)
}

/// Whether the error is only the runtime cancelling a task on its way down.
fn stopping(problem: &io::Error) -> bool {
    let inner = problem.get_ref();
    let join = inner.and_then(|inner| inner.downcast_ref::<JoinError>());
    join.is_some_and(JoinError::is_cancelled)
}

/// In milliseconds, rounded down.
pub(super) fn now() -> u64 {
    u64::try_from(since_epoch().as_millis()).unwrap_or(u64::MAX)
}

/// The time, as [`now`] tells it, at which `wait` from here has passed in full. Rounded up, or a
/// retry could come up to 1 ms sooner than asked for.
fn due_after(wait: Duration) -> u64 {
    let due = since_epoch().saturating_add(wait);
    u64::try_from(due.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

fn since_epoch() -> Duration {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default()
}

impl Worker {
    pub(super) fn new(
        name: String,
        config: Arc<Live<Config>>,
        log: Arc<Log>,
        sender: Sender,
        store: Store,
        waiting: Arc<AtomicUsize>,
        stopping: watch::Receiver<bool>,
    ) -> Self {
        let saved = log.cursor(&name).unwrap_or(0);
        let counted = store.held();
        log.count_other_files(parts(&name).0, Held::default(), counted);
        waiting.store(store.journal.len(), Ordering::Release);
        let labels = metrics::destination(&name);
        let pending = store.journal.len() as u64;
        log.metrics()
            .set(metrics::RETRIES_PENDING, &labels, pending);
        for result in ["delivered", "failed", "rejected"] {
            let labels = format!("{labels},result=\"{result}\"");
            log.metrics().add(metrics::DELIVERIES, &labels, 0);
        }
        log.metrics().add(metrics::DEAD_LETTERED, &labels, 0);
        log.metrics().add(metrics::DROPPED, &labels, 0);
        log.metrics().add(metrics::DISCARDED, &labels, 0);
        Self {
            waiting,
            stopping,
            reader: log.reader(saved),
            position: saved,
            name,
            config,
            log,
            sender,
            store: Some(store),
            unsettled: BTreeSet::new(),
            saved,
            counted,
            in_flight: JoinSet::new(),
            failing: false,
            behind: None,
            gave_up: None,
            left_out: 0,
        }
    }

    /// Delivers until the config no longer has the destination, then returns the bytes of its
    /// files that are counted against the disk limit.
    pub(super) async fn run(mut self) -> u64 {
        if let Err(problem) = self.deliver().await {
            if stopping(&problem) {
                return self.counted.bytes;
            }
            // Carrying on could lose events that have been acknowledged.
            eprintln!("fatal: delivering to `{}` failed: {problem}", self.name);
            std::process::exit(1);
        }
        self.counted.bytes
    }

    /// The full name of the destination, as lines about it have it.
    fn about(&self) -> String {
        let (tenant, name) = parts(&self.name);
        format!("pointsman:{tenant}:destination/{name}")
    }

    fn counted_attempt(&self, result: &str) {
        let labels = format!("{},result=\"{result}\"", metrics::destination(&self.name));
        self.log.metrics().add(metrics::DELIVERIES, &labels, 1);
        let measure = match result {
            "delivered" => "delivered",
            _ => "failed_attempts",
        };
        self.log.metrics().used(&self.name, measure);
    }

    /// Waits for what is being sent and records how it ended, starting nothing new.
    async fn finish(&mut self, destination: &Destination) -> io::Result<()> {
        while let Some(first) = self.in_flight.join_next().await {
            let mut finished = vec![first.map_err(task)?];
            while let Some(next) = self.in_flight.try_join_next() {
                finished.push(next.map_err(task)?);
            }
            self.settle(destination, finished).await?;
        }
        self.save_progress().await
    }

    async fn deliver(&mut self) -> io::Result<()> {
        let mut committed = self.log.subscribe();
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let config = self.config.get();
            // Removed by a reload, which only does so once nothing is waiting.
            let Some(destination) = config.destinations.get(&self.name) else {
                return Ok(());
            };
            if *self.stopping.borrow() {
                return self.finish(destination).await;
            }
            // Marked as seen before reading, so that nothing stored meanwhile is missed.
            committed.borrow_and_update();
            let more = self.fill(destination)? || self.set_aside(&config, destination).await?;
            let room = self.in_flight.len() < destination.concurrency as usize;
            let journal = &self.store.as_ref().expect("not being written").journal;
            let until_due = journal
                .next_due()
                .map(|due| Duration::from_millis(due.saturating_sub(now())));

            let mut stopping = self.stopping.clone();
            tokio::select! {
                () = async move {
                    // Nobody left to say stop is not the same as being told to.
                    let abandoned = stopping.wait_for(|stop| *stop).await.is_err();
                    if abandoned {
                        std::future::pending::<()>().await;
                    }
                } => {}
                Some(first) = self.in_flight.join_next() => {
                    let mut finished = vec![first.map_err(task)?];
                    while let Some(next) = self.in_flight.try_join_next() {
                        finished.push(next.map_err(task)?);
                    }
                    self.settle(destination, finished).await?;
                }
                changed = committed.changed(), if room => changed.map_err(io::Error::other)?,
                () = tokio::time::sleep(until_due.unwrap_or_default()),
                    if room && until_due.is_some() => {}
                () = tokio::task::yield_now(), if more => {}
                _ = tick.tick() => self.save_progress().await?,
            }
        }
    }

    /// Starts as many attempts as there is room for, retries that are due before new events.
    /// Returns whether it stopped early with more of the log to read.
    fn fill(&mut self, destination: &Destination) -> io::Result<bool> {
        let mut skipped = 0;
        while self.in_flight.len() < destination.concurrency as usize {
            let store = self.store.as_mut().expect("not being written");
            if let Some(due) = store.journal.take_due(now())? {
                let source = Source::Journal(due.id);
                self.start(destination, source, due.attempts + 1, due.record)?;
                continue;
            }
            let Some((offset, record)) = self.reader.next_record()? else {
                break;
            };
            self.position = offset + 1;
            if decode(&record)?.to.contains(&self.name) {
                self.unsettled.insert(offset);
                self.start(destination, Source::Log(offset), 1, record)?;
            } else {
                skipped += 1;
                if skipped == SKIP {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Moves events from the log to the journal if this destination cannot keep up. The log frees space
    /// only behind the slowest destination, so without this one tenant's receiver that hangs would
    /// fill the disk with the events of all others. Returns whether there may be more to move.
    async fn set_aside(&mut self, config: &Config, destination: &Destination) -> io::Result<bool> {
        let full = self.in_flight.len() >= destination.concurrency as usize;
        // On its own, a tenant only harms itself, and is spared writing its events twice.
        let shared = config.tenants.len() > 1;
        if self.log.segments_after(self.position) == 0 {
            self.behind = None;
            return Ok(false);
        }
        if !shared || !full {
            return Ok(false);
        }
        if self.behind.get_or_insert_with(Instant::now).elapsed() < PATIENCE {
            return Ok(false);
        }
        let mut bytes = 0;
        for _ in 0..SKIP {
            let Some((offset, record)) = self.reader.next_record()? else {
                break;
            };
            self.position = offset + 1;
            if !decode(&record)?.to.contains(&self.name) {
                continue;
            }
            let store = self.store.as_mut().expect("not being written");
            store.journal.put(&record, 0, now());
            bytes += record.len();
            if bytes > ASIDE {
                break;
            }
        }
        // The cursor is only saved by this task, so it cannot pass them before they are written.
        if bytes > 0 {
            self.commit(destination, Vec::new()).await?;
        }
        Ok(true)
    }

    fn start(
        &mut self,
        destination: &Destination,
        source: Source,
        number: u32,
        record: Vec<u8>,
    ) -> io::Result<()> {
        let mut event = decode(&record)?;
        // Each attempt is a span under the one that took the event in, and what is sent on is its
        // context, so that a receiver that traces carries on from it.
        let parent = event.trace.get("traceparent").map(String::as_str);
        let parent = parent.and_then(Context::parse);
        let mut span =
            self.log
                .tracer()
                .start_span(format!("deliver {}", self.name), Kind::Client, parent);
        if let Some(span) = &mut span {
            if parent.is_none() {
                event.trace.remove("tracestate");
            }
            event
                .trace
                .insert("traceparent".into(), span.context().header());
            let (tenant, name) = parts(&self.name);
            span.text("pointsman.tenant", tenant);
            span.text("pointsman.destination", name);
            span.number("pointsman.attempt", i64::from(number));
        }
        let (sender, destination) = (self.sender.clone(), destination.clone());
        self.in_flight.spawn(async move {
            let outcome = send::send(&sender, &destination, event).await;
            if let Some(mut span) = span {
                let (status, problem) = match &outcome {
                    Outcome::Delivered(status) => (Some(*status), None),
                    Outcome::Failed { reason, status, .. }
                    | Outcome::Rejected { reason, status } => (*status, Some(reason.clone())),
                };
                if let Some(status) = status {
                    span.number("http.response.status_code", i64::from(status));
                }
                span.end(problem);
            }
            Attempt {
                source,
                number,
                record,
                outcome,
            }
        });
        Ok(())
    }

    /// Records what became of finished attempts, durably where it matters.
    async fn settle(
        &mut self,
        destination: &Destination,
        finished: Vec<Attempt>,
    ) -> io::Result<()> {
        let labels = metrics::destination(&self.name);
        let mut settled = Vec::new();
        for attempt in finished {
            let Attempt {
                source,
                number,
                record,
                outcome,
            } = attempt;
            if let Source::Log(offset) = source {
                settled.push(offset);
            }
            self.counted_attempt(match outcome {
                Outcome::Delivered(_) => "delivered",
                Outcome::Failed { .. } => "failed",
                Outcome::Rejected { .. } => "rejected",
            });
            let about = self.about();
            let store = self.store.as_mut().expect("not being written");
            let (reason, retry_after) = match outcome {
                Outcome::Delivered(_) => {
                    if self.failing {
                        info!(about: &about, "`{}` is accepting events again", self.name);
                        self.failing = false;
                    }
                    if let Source::Journal(id) = source {
                        store.journal.done(id);
                    }
                    continue;
                }
                Outcome::Failed {
                    reason,
                    retry_after,
                    ..
                } => (reason, Some(retry_after)),
                Outcome::Rejected { reason, .. } => (reason, None),
            };
            if !self.failing {
                let trace = trace_of(&record);
                warn!(
                    about: &about,
                    "delivery to `{}` is failing: {reason}{trace}",
                    self.name
                );
                self.failing = true;
            }
            match retry_after {
                Some(asked) if number < destination.retry.max_attempts => {
                    let wait = send::wait(destination.retry, number, asked);
                    let due = due_after(wait);
                    match source {
                        Source::Log(_) => store.journal.put(&record, number, due),
                        Source::Journal(id) => store.journal.update(id, number, due),
                    }
                }
                _ => {
                    let event = decode(&record)?;
                    let outcome = if destination.on_failure == OnFailure::DeadLetter {
                        store.dead.add(&event, number, &reason);
                        self.log.metrics().add(metrics::DEAD_LETTERED, &labels, 1);
                        self.log.metrics().used(&self.name, "dead_lettered");
                        "dead-lettered"
                    } else {
                        self.log.metrics().add(metrics::DROPPED, &labels, 1);
                        "dropped"
                    };
                    if self.gave_up.is_none_or(|at| at.elapsed() >= GAVE_UP_EVERY) {
                        let id = event.attributes.get("id").map_or("", String::as_str);
                        let left_out = std::mem::take(&mut self.left_out);
                        let more = if left_out > 0 {
                            format!(" ({left_out} more since the last line)")
                        } else {
                            String::new()
                        };
                        warn!(
                            about: &about,
                            "event `{id}` for `{}` {outcome} after {number} attempts: {reason}{more}{}",
                            self.name,
                            trace_text(&event)
                        );
                        self.gave_up = Some(Instant::now());
                    } else {
                        self.left_out += 1;
                    }
                    if let Source::Journal(id) = source {
                        store.journal.done(id);
                    }
                }
            }
        }
        self.commit(destination, settled).await
    }

    /// Writes what was staged, after which the cursor may pass `settled`.
    async fn commit(&mut self, destination: &Destination, settled: Vec<u64>) -> io::Result<()> {
        let labels = metrics::destination(&self.name);
        let mut store = self.store.take().expect("not being written");
        let limit = destination.dead_letter_max_size;
        let (store, written) = spawn_blocking(move || {
            let written = store.commit(limit);
            (store, written)
        })
        .await
        .map_err(task)?;
        let discarded = written?;
        if discarded > 0 {
            warn!(
                about: &self.about(),
                "discarded the {discarded} oldest dead letters of `{}`",
                self.name
            );
            self.log
                .metrics()
                .add(metrics::DISCARDED, &labels, discarded);
        }
        self.count(store.held());
        self.waiting.store(store.journal.len(), Ordering::Release);
        let pending = store.journal.len() as u64;
        self.log
            .metrics()
            .set(metrics::RETRIES_PENDING, &labels, pending);
        self.store = Some(store);
        // Only now is it safe for the cursor to pass them.
        for offset in settled {
            self.unsettled.remove(&offset);
        }
        Ok(())
    }

    fn count(&mut self, held: Held) {
        let tenant = parts(&self.name).0;
        self.log.count_other_files(tenant, self.counted, held);
        self.counted = held;
    }

    async fn save_progress(&mut self) -> io::Result<()> {
        // An operator may have removed dead letters.
        let held = self.store.as_ref().expect("not being written").held();
        self.count(held);
        let cursor = self.unsettled.first().copied().unwrap_or(self.position);
        if cursor == self.saved {
            return Ok(());
        }
        let (log, name) = (self.log.clone(), self.name.clone());
        spawn_blocking(move || log.save_cursor(&name, cursor))
            .await
            .map_err(task)??;
        self.saved = cursor;
        Ok(())
    }
}

/// ` trace_id=…` for a log line about an event, or nothing if it has no trace.
fn trace_text(event: &Record) -> String {
    let id = event
        .trace
        .get("traceparent")
        .and_then(|v| trace::trace_id(v));
    id.map_or_else(String::new, |id| format!(" trace_id={id}"))
}

/// The same, for an event as stored.
fn trace_of(record: &[u8]) -> String {
    decode(record).map_or_else(|_| String::new(), |event| trace_text(&event))
}

pub(super) fn decode(record: &[u8]) -> io::Result<Record> {
    Record::decode(record).map_err(|problem| io::Error::new(io::ErrorKind::InvalidData, problem))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_is_due_before_its_wait_has_passed() {
        let wait = Duration::from_millis(5);
        for _ in 0..1000 {
            let asked = since_epoch();
            assert!(Duration::from_millis(due_after(wait)) >= asked + wait);
        }
    }
}
