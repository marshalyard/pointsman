//! Sharing the open files between the connections that are served and the destinations.
//!
//! Running out of files would stop the log or a delivery, which stops the process. So each gets a share
//! at the start, and what does not fit is refused.

use crate::config::Config;

/// The most connections served at once. Further ones wait to be accepted.
pub const MAX_CONNECTIONS: usize = 4096;
/// Enough to answer at all.
const MIN_CONNECTIONS: u64 = 16;
/// Files held for things that are neither connections nor destinations: the log, the lock, the
/// standard streams and what the runtime keeps open.
const OTHER_FILES: u64 = 64;
/// Held for each destination besides the connections that deliver to it: what reads the log, the retry
/// journal and dead letters.
const FILES_PER_DESTINATION: u64 = 8;

/// How the files are shared, for as long as the process runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    /// The limit on open files. `None` if it is not known or there is none, and then all fits.
    open_files: Option<u64>,
    /// How many connections are served at once.
    pub connections: usize,
    /// The files that destinations may use.
    destinations: u64,
}

impl Room {
    /// Shares `open_files`, or says why there are too few for the destinations of `config`. They get
    /// at least half, so that a reload can add some.
    pub fn new(open_files: Option<u64>, config: &Config) -> Result<Self, String> {
        let Some(limit) = open_files else {
            return Ok(Self {
                open_files,
                connections: MAX_CONNECTIONS,
                destinations: u64::MAX,
            });
        };
        let (room, needed) = (limit.saturating_sub(OTHER_FILES), needed(config));
        let most = room.saturating_sub(MIN_CONNECTIONS);
        if needed > most {
            return Err(refusal(config, limit, most));
        }
        let left = room - needed.max(room / 2).min(most);
        let connections = left.clamp(MIN_CONNECTIONS, MAX_CONNECTIONS as u64);
        Ok(Self {
            open_files,
            connections: connections as usize,
            destinations: room.saturating_sub(connections),
        })
    }

    /// Whether the destinations of a config that is loaded later fit, or why not.
    pub fn check(&self, new: &Config) -> Result<(), String> {
        let limit = match self.open_files {
            Some(limit) if needed(new) > self.destinations => limit,
            _ => return Ok(()),
        };
        // With the limit as it is, even a restart would not help.
        Self::new(self.open_files, new)?;
        let problem = refusal(new, limit, self.destinations);
        Err(format!(
            "{problem}. After a restart they fit, with fewer connections served at once"
        ))
    }
}

/// The files that the destinations use at most.
fn needed(config: &Config) -> u64 {
    let destinations = config.destinations.values();
    destinations
        .map(|d| u64::from(d.concurrency) + FILES_PER_DESTINATION)
        .sum()
}

fn refusal(config: &Config, limit: u64, room: u64) -> String {
    format!(
        "destinations: {} of them can need {} open files, for each its `concurrency` and \
         {FILES_PER_DESTINATION} more, but the limit of {limit} leaves them {room}: raise the limit \
         (`ulimit -n`, or `--ulimit nofile=65536` for a container), or lower their `concurrency`",
        config.destinations.len(),
        needed(config),
    )
}

/// How many files this process may have open, if it is known and limited. Only read on Linux.
pub fn open_file_limit() -> Option<u64> {
    let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
    open_files_in(&limits)
}

/// The soft limit on open files in the text of `/proc/self/limits`; `None` if there is none.
pub fn open_files_in(limits: &str) -> Option<u64> {
    let line = limits
        .lines()
        .find(|line| line.starts_with("Max open files"))?;
    // "Max open files  <soft>  <hard>  files"
    line.split_whitespace().nth(3)?.parse().ok()
}
