//! Segment files: their names, recovery and reading. The records in them are telegraph's.
//!
//! A segment is named after the offset of its first record.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use telegraph::records::{self, Header, FILE_HEADER};

use super::{Shared, SyncFn};

/// What a segment and the retry journal start with.
pub(crate) const MAGIC: [u8; 8] = *b"PMLOG\0\0\x01";

#[derive(Debug, Clone, Copy)]
pub(super) struct Segment {
    pub base: u64,
    /// The length of the file.
    pub bytes: u64,
    pub salt: u32,
}

pub(super) fn path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.log"))
}

/// Creates an empty segment and makes it durable.
pub(super) fn create(dir: &Path, base: u64) -> io::Result<(File, Segment)> {
    let (file, salt) = records::create(&path(dir, base), &MAGIC)?;
    let segment = Segment {
        base,
        bytes: FILE_HEADER,
        salt,
    };
    Ok((file, segment))
}

/// Checks every segment and returns them, the file to append to and the next offset.
pub(super) fn recover(dir: &Path, sync: &SyncFn) -> io::Result<(Vec<Segment>, File, u64)> {
    let mut bases = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let base = name.to_str().and_then(|name| name.strip_suffix(".log"));
        if let Some(base) = base.and_then(|base| base.parse::<u64>().ok()) {
            bases.push(base);
        }
    }
    bases.sort_unstable();
    if bases.is_empty() {
        create(dir, 0)?;
        bases.push(0);
    }

    let mut segments = Vec::with_capacity(bases.len());
    let mut next = bases[0];
    for (index, &base) in bases.iter().enumerate() {
        if base != next {
            return Err(damaged(format!(
                "a segment is missing before offset {base}"
            )));
        }
        let last = index + 1 == bases.len();
        let found = records::recover(&path(dir, base), &MAGIC, last, &mut |_, _| {})?;
        next = base + found.records;
        segments.push(Segment {
            base,
            bytes: found.bytes,
            salt: found.salt,
        });
    }

    let active = OpenOptions::new()
        .append(true)
        .open(path(dir, bases[bases.len() - 1]))?;
    // A process that crashed may have left records that were written but never synced.
    sync(&active)?;
    Ok((segments, active, next))
}

fn damaged(problem: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, problem)
}

/// Reads stored records in order.
pub struct Reader {
    shared: Arc<Shared>,
    next: u64,
    open: Option<Open>,
}

struct Open {
    base: u64,
    salt: u32,
    /// The offset of the record at the file's position.
    at: u64,
    file: BufReader<File>,
}

impl Reader {
    pub(super) fn new(shared: Arc<Shared>, from: u64) -> Self {
        Self {
            shared,
            next: from,
            open: None,
        }
    }

    /// The next record and its offset, or `None` if there is nothing more yet. Records before
    /// the oldest one still kept are skipped.
    pub fn next_record(&mut self) -> io::Result<Option<(u64, Vec<u8>)>> {
        if self.next >= self.shared.next.load(Ordering::Acquire) {
            return Ok(None);
        }
        let segment = {
            let segments = self.shared.segments();
            self.next = self.next.max(segments[0].base);
            let after = segments.partition_point(|segment| segment.base <= self.next);
            segments[after - 1]
        };
        if self
            .open
            .as_ref()
            .is_none_or(|open| open.base != segment.base || open.at > self.next)
        {
            let file = File::open(path(&self.shared.log_dir, segment.base))?;
            let mut file = BufReader::new(file);
            file.seek(SeekFrom::Start(FILE_HEADER))?;
            self.open = Some(Open {
                base: segment.base,
                salt: segment.salt,
                at: segment.base,
                file,
            });
        }
        let open = self.open.as_mut().expect("opened above");
        loop {
            let header = Header::read(&mut open.file)?;
            if !header.is_intact(open.salt) {
                return Err(damaged(format!("offset {} is corrupt", open.at)));
            }
            let mut payload = vec![0; header.length() as usize];
            open.file.read_exact(&mut payload)?;
            open.at += 1;
            if open.at <= self.next {
                continue;
            }
            if !header.matches(&payload) {
                return Err(damaged(format!("offset {} is corrupt", self.next)));
            }
            let offset = self.next;
            self.next += 1;
            return Ok(Some((offset, payload)));
        }
    }
}
