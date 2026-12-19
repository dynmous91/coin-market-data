//! Durable queue on local disk between the recorder and the database.
//!
//! Entries are appended to newline-delimited segment files. A segment is deleted only after
//! the database has committed it, so a database outage or crash loses nothing. Applying a
//! segment twice is harmless because every entry is idempotent.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

const SEGMENT_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SecondRecord {
    pub quotation: i16,
    pub second: DateTime<Utc>,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub trades: i32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Entry {
    Price(SecondRecord),
    /// Every second before `at` has been recorded.
    Through {
        quotation: i16,
        at: DateTime<Utc>,
    },
    /// Recording is complete from `at` onwards. Anything since `recorded_through` is a gap.
    Resumed {
        quotation: i16,
        at: DateTime<Utc>,
    },
    Gap {
        quotation: i16,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        reason: String,
    },
    Status {
        quotation: i16,
        status: String,
        reason: Option<String>,
        at: DateTime<Utc>,
    },
}

struct Active {
    file: File,
    path: PathBuf,
    bytes: u64,
}

struct State {
    active: Option<Active>,
    next_number: u64,
    total_bytes: u64,
}

pub struct Queue {
    dir: PathBuf,
    max_bytes: u64,
    state: Mutex<State>,
}

impl Queue {
    /// Opens the queue, keeping whatever an earlier run left unsent.
    pub fn open(dir: &Path, max_bytes: u64) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let segments = segments(dir)?;
        let mut total_bytes = 0;
        for path in &segments {
            total_bytes += fs::metadata(path)?.len();
        }
        let next_number = segments.last().and_then(|p| number(p)).map_or(0, |n| n + 1);
        Ok(Self {
            dir: dir.to_owned(),
            max_bytes,
            state: Mutex::new(State {
                active: None,
                next_number,
                total_bytes,
            }),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn bytes(&self) -> u64 {
        self.lock().total_bytes
    }

    /// Appends entries and waits until they are on disk. On error, nothing was appended.
    pub fn append(&self, entries: &[Entry]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut text = Vec::new();
        for entry in entries {
            serde_json::to_writer(&mut text, entry)?;
            text.push(b'\n');
        }
        let size = text.len() as u64;
        let mut state = self.lock();
        if state.total_bytes + size > self.max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "recording queue is full",
            ));
        }
        if state
            .active
            .as_ref()
            .is_some_and(|a| a.bytes >= SEGMENT_BYTES)
        {
            state.active = None;
        }
        let mut active = match state.active.take() {
            Some(active) => active,
            None => {
                let path = self.dir.join(format!("{:020}.ndjson", state.next_number));
                let file = OpenOptions::new()
                    .create_new(true)
                    .append(true)
                    .open(&path)?;
                // Makes the new file name itself survive a power loss.
                File::open(&self.dir)?.sync_all()?;
                state.next_number += 1;
                Active {
                    file,
                    path,
                    bytes: 0,
                }
            }
        };
        let written = active
            .file
            .write_all(&text)
            .and_then(|()| active.file.sync_data());
        if let Err(error) = written {
            // Remove a half-written line so later entries stay readable. If even that
            // fails, leave the segment closed; readers skip an unreadable line.
            if active.file.set_len(active.bytes).is_ok() {
                state.active = Some(active);
            }
            return Err(error);
        }
        active.bytes += size;
        state.total_bytes += size;
        state.active = Some(active);
        Ok(())
    }

    /// The oldest segment waiting to be stored. Closes the active one if it is the oldest.
    pub fn oldest(&self) -> io::Result<Option<PathBuf>> {
        let mut state = self.lock();
        let Some(path) = segments(&self.dir)?.into_iter().next() else {
            return Ok(None);
        };
        if let Some(active) = state.active.take_if(|a| a.path == path)
            && active.bytes == 0
        {
            state.active = Some(active);
            return Ok(None);
        }
        Ok(Some(path))
    }

    pub fn read(path: &Path) -> io::Result<Vec<Entry>> {
        let bytes = fs::read(path)?;
        let mut entries = Vec::new();
        for line in bytes.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            match serde_json::from_slice(line) {
                Ok(entry) => entries.push(entry),
                // Expected only for the last line after a crash. The seconds it held are
                // inside the gap opened at restart.
                Err(error) => {
                    tracing::warn!(event = "recording.queue.line_skipped", path = %path.display(), %error, "skipped an unreadable queue line");
                }
            }
        }
        Ok(entries)
    }

    /// Deletes a segment that the database has committed.
    pub fn remove(&self, path: &Path) -> io::Result<()> {
        let mut state = self.lock();
        let size = fs::metadata(path)?.len();
        fs::remove_file(path)?;
        state.total_bytes = state.total_bytes.saturating_sub(size);
        Ok(())
    }
}

fn number(path: &Path) -> Option<u64> {
    path.file_stem()?.to_str()?.parse().ok()
}

fn segments(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for item in fs::read_dir(dir)? {
        let path = item?.path();
        if path.extension().is_some_and(|e| e == "ndjson") && number(&path).is_some() {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn through(second: i64) -> Entry {
        Entry::Through {
            quotation: 1,
            at: DateTime::from_timestamp(second, 0).unwrap(),
        }
    }

    #[test]
    fn keeps_order_and_deletes_only_after_confirmation() {
        let dir = tempfile::tempdir().unwrap();
        let queue = Queue::open(dir.path(), 1 << 20).unwrap();
        assert_eq!(queue.oldest().unwrap(), None);
        queue.append(&[through(1), through(2)]).unwrap();
        let first = queue.oldest().unwrap().unwrap();
        queue.append(&[through(3)]).unwrap();
        // Still the same segment until it is removed, and new entries go elsewhere.
        assert_eq!(queue.oldest().unwrap().unwrap(), first);
        assert_eq!(Queue::read(&first).unwrap(), [through(1), through(2)]);
        queue.remove(&first).unwrap();
        let second = queue.oldest().unwrap().unwrap();
        assert_eq!(Queue::read(&second).unwrap(), [through(3)]);
        queue.remove(&second).unwrap();
        assert_eq!(queue.bytes(), 0);
    }

    #[test]
    fn survives_a_restart_and_a_torn_last_line() {
        let dir = tempfile::tempdir().unwrap();
        Queue::open(dir.path(), 1 << 20)
            .unwrap()
            .append(&[through(1)])
            .unwrap();
        let path = segments(dir.path()).unwrap().remove(0);
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"Through\":{\"quot").unwrap();

        let queue = Queue::open(dir.path(), 1 << 20).unwrap();
        queue.append(&[through(2)]).unwrap();
        assert_eq!(queue.oldest().unwrap().unwrap(), path);
        assert_eq!(Queue::read(&path).unwrap(), [through(1)]);
    }

    #[test]
    fn refuses_to_grow_past_its_limit() {
        let dir = tempfile::tempdir().unwrap();
        let queue = Queue::open(dir.path(), 100).unwrap();
        queue.append(&[through(1)]).unwrap();
        let error = queue.append(&[through(2)]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        let path = queue.oldest().unwrap().unwrap();
        assert_eq!(Queue::read(&path).unwrap(), [through(1)]);
    }
}
