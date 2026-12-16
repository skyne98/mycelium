//! Merged maps: one loro document per name. A write applies locally, is pushed
//! to every peer at once, and a pull every second repairs whatever a push
//! missed, so replicas converge after any partition without a coordinator.

use crate::mmap::MappedFile;
use crate::transport::{parts, Blobs};
use crate::wal::write_atomic;
use crate::Result;
use loro::{ExportMode, LoroDoc, LoroMap, LoroResult, LoroValue, ValueOrContainer, VersionVector};
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::SystemTime;

/// Longest map name, in bytes. A map is saved under its name in hex, plus
/// `.tmp` while it is written; 125 bytes is the most that fits the usual
/// 255-byte limit on a file name.
pub const MAX_MAP_NAME: usize = 125;

/// A map file is a journal of Loro blobs: this magic, then frames of
/// `[len u32][crc32 u32][blob]`. The first frame may be a snapshot; every
/// later one is an incremental update, so a write appends it instead of
/// rewriting a whole map. Files without the magic are old single snapshots
/// and are read as before.
const MAGIC: &[u8; 8] = b"MYCMAP01";
const FRAME_HEADER: usize = 8;
/// Compact a journal once this many bytes or frames have accumulated past the
/// base frame, so appends stay cheap without letting files grow forever.
const COMPACT_AFTER: u64 = 32 * 1024 * 1024;
const COMPACT_FRAMES: usize = 4_096;

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err("a map needs a name".into());
    }
    if name.len() > MAX_MAP_NAME {
        return Err(format!("map name of {} bytes exceeds {MAX_MAP_NAME}", name.len()).into());
    }
    Ok(())
}

pub(crate) struct Maps {
    inner: Mutex<Inner>,
    dir: Option<PathBuf>,
    /// Serializes this process's file operations (the file lock alone is per
    /// open file, so two threads sharing it would not exclude each other).
    ops: Mutex<()>,
    /// Cross-process lock for the snapshots under `dir`.
    lock_file: Option<File>,
}

struct Inner {
    docs: HashMap<String, LoroDoc>,
    dirty: HashSet<String>,
    /// Updates made locally or imported since the last flush, ready to append.
    pending: HashMap<String, Vec<Vec<u8>>>,
    /// The latest local value (or deletion) of each key changed since the last
    /// flush, so they can be re-applied if another process compacts the map.
    changes: HashMap<String, HashMap<String, Option<Vec<u8>>>>,
    /// Identity of each map's file as last read or written, so another
    /// process's write is noticed and merged in before reading or writing.
    files: HashMap<String, FileState>,
    /// Random per process: loro needs every concurrent writer to be distinct.
    peer: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileState {
    stamp: Stamp,
    /// True for the append-only journal format, false for a legacy snapshot.
    log: bool,
    /// Bytes of a journal already imported into memory.
    end: u64,
    /// Bytes appended past the base frame since the map was last compacted.
    grown: u64,
    /// Total journal frames currently in the file.
    frames: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Stamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    ino: u64,
}

fn stamp_of(path: &Path) -> Option<Stamp> {
    let meta = std::fs::metadata(path).ok()?;
    Some(Stamp {
        len: meta.len(),
        modified: meta.modified().ok(),
        #[cfg(unix)]
        ino: {
            use std::os::unix::fs::MetadataExt;
            meta.ino()
        },
    })
}

fn frame(payload: &[u8]) -> Result<Vec<u8>> {
    let len: u32 = payload
        .len()
        .try_into()
        .map_err(|_| "map update too large")?;
    let mut out = Vec::with_capacity(FRAME_HEADER + payload.len());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&crate::wal::crc32(payload).to_be_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Complete frames in `bytes` from `from`, and the offset after the last
/// good one. A torn or damaged tail (a crash in the middle of an append) is
/// left out; the next append cuts it off.
fn frames(bytes: &[u8], from: usize) -> (Vec<&[u8]>, usize) {
    let mut out = Vec::new();
    let mut at = from;
    while bytes.len().saturating_sub(at) >= FRAME_HEADER {
        let len = u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
        let crc = u32::from_be_bytes(bytes[at + 4..at + 8].try_into().unwrap());
        let start = at + FRAME_HEADER;
        let Some(end) = start.checked_add(len) else {
            break;
        };
        if end > bytes.len() {
            break;
        }
        let payload = &bytes[start..end];
        if crate::wal::crc32(payload) != crc {
            break;
        }
        out.push(payload);
        at = end;
    }
    (out, at)
}

fn same_file(a: Stamp, b: Stamp) -> bool {
    #[cfg(unix)]
    {
        a.ino == b.ino
    }
    #[cfg(not(unix))]
    {
        let _ = (a, b);
        true
    }
}

/// Holds the cross-process lock and this process's ops mutex for one call.
struct Disk<'a> {
    _ops: MutexGuard<'a, ()>,
    file: Option<&'a File>,
}

impl Drop for Disk<'_> {
    fn drop(&mut self) {
        if let Some(file) = self.file {
            let _ = file.unlock();
        }
    }
}

impl Inner {
    /// The map called `name`, created if new. Every way a map comes into
    /// being passes here, so a name that could not be saved never gets in.
    fn doc(&mut self, name: &str) -> Result<&LoroDoc> {
        if !self.docs.contains_key(name) {
            check_name(name)?;
            let d = LoroDoc::new();
            d.set_peer_id(self.peer)?;
            self.docs.insert(name.to_string(), d);
        }
        Ok(&self.docs[name])
    }
}

fn values(doc: &LoroDoc) -> HashMap<String, Vec<u8>> {
    let mut out = HashMap::new();
    doc.get_map("m").for_each(|k, v| {
        if let Some(v) = value(v) {
            out.insert(k.to_string(), v);
        }
    });
    out
}

fn value(v: ValueOrContainer) -> Option<Vec<u8>> {
    match v {
        ValueOrContainer::Value(LoroValue::Binary(b)) => Some(b.to_vec()),
        _ => None,
    }
}

impl Maps {
    pub fn memory() -> Self {
        Self {
            inner: Mutex::new(Inner {
                docs: HashMap::new(),
                dirty: HashSet::new(),
                pending: HashMap::new(),
                changes: HashMap::new(),
                files: HashMap::new(),
                peer: crate::raft::random_u64() >> 1,
            }),
            dir: None,
            ops: Mutex::new(()),
            lock_file: None,
        }
    }

    /// Open `dir` for lazy map access: snapshots and journals are memory-mapped
    /// and imported on first access to each map rather than eagerly on startup.
    /// Any number of processes may open the same `dir`: operations take a file
    /// lock, merge whatever another process wrote since the last look, and
    /// append or compact under the lock.
    pub fn open(dir: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&dir)?;
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(dir.join(".lock"))?;
        let maps = Self {
            inner: Mutex::new(Inner {
                docs: HashMap::new(),
                dirty: HashSet::new(),
                pending: HashMap::new(),
                changes: HashMap::new(),
                files: HashMap::new(),
                peer: crate::raft::random_u64() >> 1,
            }),
            dir: Some(dir.clone()),
            ops: Mutex::new(()),
            lock_file: Some(lock_file),
        };
        {
            let _disk = maps.disk()?;
            for entry in std::fs::read_dir(&dir)? {
                let entry = entry?;
                let path = entry.path();
                if path
                    .file_name()
                    .and_then(|f| f.to_str())
                    .is_some_and(|file| file.ends_with(".tmp"))
                {
                    // A temp left by a dead writer; the lock is held, so no
                    // live writer owns it.
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        Ok(maps)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn disk(&self) -> Result<Disk<'_>> {
        let ops = self.ops.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(file) = &self.lock_file {
            file.lock()?;
        }
        Ok(Disk {
            _ops: ops,
            file: self.lock_file.as_ref(),
        })
    }

    /// Merge what changed on disk since this process last read or wrote it.
    fn refresh(&self, g: &mut Inner, name: &str) -> Result<()> {
        let Some(dir) = &self.dir else {
            return Ok(());
        };
        let path = dir.join(hex(name.as_bytes()));
        let Some(mut stamp) = stamp_of(&path) else {
            g.files.remove(name);
            return Ok(());
        };
        let prev = g.files.get(name).copied();
        if prev.is_some_and(|f| f.stamp == stamp) {
            return Ok(());
        }
        // An append keeps the inode and only grows the file: seek straight to
        // `prev.end` and read only the new tail instead of reading the whole map.
        if let Some(prev) =
            prev.filter(|f| f.log && f.end <= stamp.len && same_file(f.stamp, stamp))
        {
            let tail_len = (stamp.len - prev.end) as usize;
            let mut tail = Vec::with_capacity(tail_len);
            if tail_len > 0 {
                let mut f = File::open(&path)?;
                f.seek(std::io::SeekFrom::Start(prev.end))?;
                f.read_to_end(&mut tail)?;
            }
            let (blobs, tail_end) = frames(&tail, 0);
            let added_frames = blobs.len();
            {
                let doc = g.doc(name)?;
                for blob in blobs {
                    doc.import(blob)?;
                }
            }
            g.files.insert(
                name.to_string(),
                FileState {
                    stamp,
                    log: true,
                    end: prev.end + tail_end as u64,
                    grown: prev.grown + tail_end as u64,
                    frames: prev.frames + added_frames,
                },
            );
            return Ok(());
        }
        // First load, or the file was replaced rather than appended to (another
        // process compacted or rewrote it). Memory-map under the disk lock so
        // large journals scan straight from page cache with no extra full-file
        // heap copy, and drop the mapping before any torn-tail truncation.
        let fresh = LoroDoc::new();
        fresh.set_peer_id(g.peer)?;
        let (log, end, grown, frame_count, torn) = {
            let mapped = MappedFile::open(&path)?;
            if mapped.starts_with(MAGIC) {
                let (blobs, end) = frames(&mapped, MAGIC.len());
                let first_end =
                    MAGIC.len() + blobs.first().map_or(0, |first| FRAME_HEADER + first.len());
                let frame_count = blobs.len();
                for blob in blobs {
                    fresh.import(blob)?;
                }
                let grown = if frame_count > 1 {
                    end.saturating_sub(first_end) as u64
                } else {
                    0
                };
                (true, end as u64, grown, frame_count, end < mapped.len())
            } else {
                fresh.import(&mapped)?;
                (false, 0, stamp.len, 1, false)
            }
        };
        if torn {
            // Cut a torn tail from a crash so the next append is clean.
            let f = OpenOptions::new().write(true).open(&path)?;
            f.set_len(end)?;
            f.sync_all()?;
            if let Some(updated) = stamp_of(&path) {
                stamp = updated;
            }
        }
        let changes = g.changes.get(name).cloned().unwrap_or_default();
        let before = fresh.oplog_vv();
        for (key, value) in &changes {
            match value {
                Some(value) => {
                    fresh
                        .get_map("m")
                        .insert(key.as_str(), LoroValue::from(value.clone()))?;
                }
                None => {
                    fresh.get_map("m").delete(key.as_str())?;
                }
            }
        }
        fresh.commit();
        let update = fresh.export(ExportMode::updates(&before))?;
        g.docs.insert(name.to_string(), fresh);
        if changes.is_empty() {
            g.pending.remove(name);
        } else {
            g.pending.insert(name.to_string(), vec![update]);
            g.dirty.insert(name.to_string());
        }
        g.files.insert(
            name.to_string(),
            FileState {
                stamp,
                log,
                end,
                grown,
                frames: frame_count,
            },
        );
        Ok(())
    }

    fn refresh_all(&self, g: &mut Inner) -> Result<()> {
        let Some(dir) = &self.dir else {
            return Ok(());
        };
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            let Some(name) = path
                .file_name()
                .and_then(|f| f.to_str())
                .and_then(unhex)
                .and_then(|b| String::from_utf8(b).ok())
            else {
                continue;
            };
            self.refresh(g, &name)?;
        }
        Ok(())
    }

    /// Returns the update to push to peers.
    fn edit(
        &self,
        name: &str,
        f: impl FnOnce(&LoroMap, &mut Vec<(String, Option<Vec<u8>>)>) -> LoroResult<()>,
    ) -> Result<Vec<u8>> {
        let _disk = self.disk()?;
        let mut g = self.lock();
        self.refresh(&mut g, name)?;
        let mut changed = Vec::new();
        let update = {
            let doc = g.doc(name)?;
            let before = doc.oplog_vv();
            f(&doc.get_map("m"), &mut changed)?;
            doc.commit();
            doc.export(ExportMode::updates(&before))?
        };
        if !changed.is_empty() {
            let entry = g.changes.entry(name.to_string()).or_default();
            for (key, value) in changed {
                entry.insert(key, value);
            }
        }
        g.dirty.insert(name.to_string());
        g.pending
            .entry(name.to_string())
            .or_default()
            .push(update.clone());
        Ok(update)
    }

    pub fn set(&self, name: &str, key: &str, val: Vec<u8>) -> Result<Vec<u8>> {
        let record = val.clone();
        self.edit(name, move |m, changed| {
            m.insert(key, LoroValue::from(val))?;
            changed.push((key.to_string(), Some(record)));
            Ok(())
        })
    }

    pub fn remove(&self, name: &str, key: &str) -> Result<Vec<u8>> {
        self.edit(name, |m, changed| {
            m.delete(key)?;
            changed.push((key.to_string(), None));
            Ok(())
        })
    }

    /// Deletes every key in one edit, so peers and disk see one update.
    pub fn remove_many(&self, name: &str, keys: &[String]) -> Result<Vec<u8>> {
        self.edit(name, |m, changed| {
            for key in keys {
                m.delete(key)?;
                changed.push((key.clone(), None));
            }
            Ok(())
        })
    }

    /// Rewrites the snapshot with only the current state, dropping history.
    /// For a local map whose old versions no peer still needs; a big map
    /// shrinks to its live values.
    pub fn compact(&self, name: &str) -> Result<()> {
        let _disk = self.disk()?;
        let mut g = self.lock();
        self.refresh(&mut g, name)?;
        let state = {
            let doc = g.doc(name)?;
            doc.export(ExportMode::StateOnly(None))?
        };
        let fresh = LoroDoc::new();
        fresh.set_peer_id(crate::raft::random_u64() >> 1)?;
        fresh.import(&state)?;
        g.docs.insert(name.to_string(), fresh);
        g.dirty.remove(name);
        g.pending.remove(name);
        g.changes.remove(name);
        if let Some(dir) = &self.dir {
            let file = hex(name.as_bytes());
            let mut bytes = MAGIC.to_vec();
            bytes.extend_from_slice(&frame(&state)?);
            write_atomic(dir, &file, &bytes)?;
            if let Some(stamp) = stamp_of(&dir.join(&file)) {
                g.files.insert(
                    name.to_string(),
                    FileState {
                        stamp,
                        log: true,
                        end: bytes.len() as u64,
                        grown: 0,
                        frames: 1,
                    },
                );
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn is_loaded(&self, name: &str) -> bool {
        self.lock().docs.contains_key(name)
    }

    pub fn get(&self, name: &str, key: &str) -> Option<Vec<u8>> {
        let _disk = self.disk().ok()?;
        let mut g = self.lock();
        self.refresh(&mut g, name).ok()?;
        value(g.docs.get(name)?.get_map("m").get(key)?)
    }

    /// Keys with a live binary value in `name`, sorted, without cloning values.
    pub fn keys(&self, name: &str) -> Vec<String> {
        let Ok(_disk) = self.disk() else {
            return Vec::new();
        };
        let mut g = self.lock();
        let _ = self.refresh(&mut g, name);
        let mut out = Vec::new();
        if let Some(doc) = g.docs.get(name) {
            doc.get_map("m").for_each(|k, v| {
                if matches!(v, ValueOrContainer::Value(LoroValue::Binary(_))) {
                    out.push(k.to_string());
                }
            });
        }
        out.sort();
        out
    }

    pub fn entries(&self, name: &str) -> Vec<(String, Vec<u8>)> {
        let Ok(_disk) = self.disk() else {
            return Vec::new();
        };
        let mut g = self.lock();
        let _ = self.refresh(&mut g, name);
        let mut out = Vec::new();
        if let Some(doc) = g.docs.get(name) {
            doc.get_map("m").for_each(|k, v| {
                if let Some(v) = value(v) {
                    out.push((k.to_string(), v));
                }
            });
        }
        out.sort();
        out
    }

    /// Returns the keys whose value changed.
    // ponytail: diffs the whole map per import; use loro's event API if maps
    // get large.
    pub fn import(&self, name: &str, update: &[u8]) -> Result<Vec<String>> {
        let _disk = self.disk()?;
        let mut g = self.lock();
        self.refresh(&mut g, name)?;
        let (changed, after) = {
            let doc = g.doc(name)?;
            let before = values(doc);
            doc.import(update)?;
            let after = values(doc);
            let mut keys: Vec<String> = before
                .keys()
                .chain(after.keys())
                .filter(|k| before.get(*k) != after.get(*k))
                .cloned()
                .collect();
            keys.sort();
            keys.dedup();
            (keys, after)
        };
        if !changed.is_empty() {
            let entry = g.changes.entry(name.to_string()).or_default();
            for key in &changed {
                entry.insert(key.clone(), after.get(key).cloned());
            }
            g.dirty.insert(name.to_string());
            g.pending
                .entry(name.to_string())
                .or_default()
                .push(update.to_vec());
        }
        Ok(changed)
    }

    /// `parts[name, version, ...]` for every map held here.
    pub fn versions(&self) -> Vec<u8> {
        let _disk = self.disk().ok();
        let mut g = self.lock();
        let _ = self.refresh_all(&mut g);
        let vvs: Vec<(String, Vec<u8>)> = g
            .docs
            .iter()
            .map(|(n, d)| (n.clone(), d.oplog_vv().encode()))
            .collect();
        let pieces: Vec<&[u8]> = vvs
            .iter()
            .flat_map(|(n, v)| [n.as_bytes(), v.as_slice()])
            .collect();
        parts(&pieces)
    }

    /// Everything the caller is missing, given its `versions()`.
    pub fn missing(&self, versions: &[u8]) -> Result<Vec<u8>> {
        let mut theirs = HashMap::new();
        let mut b = Blobs::new(versions);
        while !b.is_empty() {
            let name = b.text()?;
            theirs.insert(name, VersionVector::decode(b.take()?).unwrap_or_default());
        }
        let _disk = self.disk()?;
        let mut g = self.lock();
        self.refresh_all(&mut g)?;
        let mut updates: Vec<(String, Vec<u8>)> = Vec::new();
        for (name, doc) in &g.docs {
            let empty = VersionVector::default();
            let vv = theirs.get(name).unwrap_or(&empty);
            if vv.includes_vv(&doc.oplog_vv()) {
                continue;
            }
            updates.push((name.clone(), doc.export(ExportMode::updates(vv))?));
        }
        let pieces: Vec<&[u8]> = updates
            .iter()
            .flat_map(|(n, u)| [n.as_bytes(), u.as_slice()])
            .collect();
        Ok(parts(&pieces))
    }

    #[cfg(test)]
    pub fn import_missing(&self, body: &[u8]) -> Result<()> {
        let mut b = Blobs::new(body);
        while !b.is_empty() {
            let name = b.text()?;
            self.import(&name, b.take()?)?;
        }
        Ok(())
    }

    /// Changes as (map name, keys) after importing a pull response. A map
    /// that does not import (say, a name this node refuses) is skipped, not
    /// allowed to hold back the others.
    pub fn import_all(&self, body: &[u8]) -> Result<Vec<(String, Vec<String>)>> {
        let mut b = Blobs::new(body);
        let mut out = Vec::new();
        while !b.is_empty() {
            let name = b.text()?;
            if let Ok(keys) = self.import(&name, b.take()?) {
                out.push((name, keys));
            }
        }
        Ok(out)
    }

    /// Write every changed map's pending updates to disk. A journal only
    /// grows by the new frames; a legacy whole-snapshot file is converted to
    /// the journal once. Returns maps that could not be written; they stay
    /// dirty for the next flush, and the rest are saved regardless.
    pub fn flush(&self) -> Vec<(String, std::io::Error)> {
        let Some(dir) = &self.dir else {
            return Vec::new();
        };
        let disk = match self.disk() {
            Ok(d) => d,
            Err(e) => return vec![(".".to_string(), std::io::Error::other(e.to_string()))],
        };
        let mut failed = Vec::new();
        let mut compact = Vec::new();
        let names: Vec<String> = self.lock().dirty.drain().collect();
        for name in names {
            let (path, mut updates, state) = {
                let mut g = self.lock();
                if let Err(e) = self.refresh(&mut g, &name) {
                    failed.push((name.clone(), std::io::Error::other(e.to_string())));
                    continue;
                }
                let updates = g.pending.remove(&name).unwrap_or_default();
                let state = g.files.get(&name).copied();
                (dir.join(hex(name.as_bytes())), updates, state)
            };
            // A map dirtied without an edit in this process (an in-memory doc
            // put back by hand) still has to be saved: export it whole.
            if updates.is_empty() {
                let exported = {
                    let g = self.lock();
                    g.docs.get(&name).map(|d| d.export(ExportMode::Snapshot))
                };
                match exported {
                    Some(Ok(snap)) => updates.push(snap),
                    Some(Err(e)) => {
                        failed.push((name.clone(), std::io::Error::other(e.to_string())));
                        continue;
                    }
                    None => continue,
                }
            }
            let mut appended = Vec::new();
            let mut bad = None;
            for update in &updates {
                match frame(update) {
                    Ok(f) => appended.extend_from_slice(&f),
                    Err(e) => {
                        bad = Some(e);
                        break;
                    }
                }
            }
            let added_frames = updates.len();
            let result = match bad {
                Some(e) => Err(std::io::Error::other(e.to_string())),
                None => write_updates(dir, &name, &path, state, &appended, added_frames),
            };
            match result {
                Ok(new_state) => {
                    if new_state.log
                        && (new_state.grown >= COMPACT_AFTER || new_state.frames >= COMPACT_FRAMES)
                    {
                        compact.push(name.clone());
                    }
                    let mut g = self.lock();
                    g.changes.remove(&name);
                    g.files.insert(name, new_state);
                }
                Err(e) => {
                    let mut g = self.lock();
                    let pending = g.pending.entry(name.clone()).or_default();
                    pending.splice(0..0, updates);
                    g.dirty.insert(name.clone());
                    failed.push((name, e));
                }
            }
        }
        drop(disk);
        for name in compact {
            let _ = self.compact(&name);
        }
        failed
    }
}

/// Append `appended` frames to one map's file, converting a legacy whole
/// snapshot or creating a new journal atomically. Caller holds the map disk
/// lock; the legacy conversion memory-maps the old file while no writer can
/// change it.
fn write_updates(
    dir: &Path,
    name: &str,
    path: &Path,
    state: Option<FileState>,
    appended: &[u8],
    added_frames: usize,
) -> std::io::Result<FileState> {
    let file = hex(name.as_bytes());
    let read_stamp =
        |path: &Path| stamp_of(path).ok_or_else(|| std::io::Error::other("map file vanished"));
    match state {
        Some(prev) if prev.log => {
            let mut f = OpenOptions::new().write(true).open(path)?;
            let len = f.metadata()?.len();
            if len > prev.end {
                // Cut a torn tail from an earlier crash before appending.
                f.set_len(prev.end)?;
            }
            f.seek(std::io::SeekFrom::Start(prev.end))?;
            f.write_all(appended)?;
            f.sync_data()?;
            let end = prev.end + appended.len() as u64;
            Ok(FileState {
                stamp: read_stamp(path)?,
                log: true,
                end,
                grown: prev.grown + appended.len() as u64,
                frames: prev.frames + added_frames,
            })
        }
        Some(_) => {
            // Legacy snapshot: keep its bytes as the first frame, then our
            // updates. Written atomically so a crash keeps the old file.
            let bytes = {
                let old = MappedFile::open(path)?;
                let mut bytes =
                    Vec::with_capacity(MAGIC.len() + FRAME_HEADER + old.len() + appended.len());
                bytes.extend_from_slice(MAGIC);
                let first = frame(&old).map_err(|e| std::io::Error::other(e.to_string()))?;
                bytes.extend_from_slice(&first);
                bytes.extend_from_slice(appended);
                bytes
            };
            write_atomic(dir, &file, &bytes)?;
            Ok(FileState {
                stamp: read_stamp(path)?,
                log: true,
                end: bytes.len() as u64,
                grown: appended.len() as u64,
                frames: 1 + added_frames,
            })
        }
        None => {
            let mut bytes = Vec::with_capacity(MAGIC.len() + appended.len());
            bytes.extend_from_slice(MAGIC);
            bytes.extend_from_slice(appended);
            write_atomic(dir, &file, &bytes)?;
            Ok(FileState {
                stamp: read_stamp(path)?,
                log: true,
                end: bytes.len() as u64,
                grown: if added_frames > 1 {
                    appended.len() as u64
                } else {
                    0
                },
                frames: added_frames,
            })
        }
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub(crate) fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_writers_converge_through_pulls() {
        let (a, b) = (Maps::memory(), Maps::memory());
        a.set("m", "k", b"from-a".to_vec()).unwrap();
        b.set("m", "k", b"from-b".to_vec()).unwrap();
        b.set("m", "only-b", b"x".to_vec()).unwrap();
        a.import_missing(&b.missing(&a.versions()).unwrap())
            .unwrap();
        b.import_missing(&a.missing(&b.versions()).unwrap())
            .unwrap();
        assert_eq!(a.entries("m"), b.entries("m"), "replicas converge");
        assert_eq!(a.get("m", "only-b"), Some(b"x".to_vec()));
        assert!(
            b.missing(&a.versions()).unwrap().is_empty(),
            "nothing left to send"
        );
    }

    #[test]
    fn names_that_cannot_be_saved_are_refused_everywhere() {
        let a = Maps::memory();
        assert!(a.set("", "k", b"v".to_vec()).is_err());
        assert!(a
            .set(&"n".repeat(MAX_MAP_NAME + 1), "k", b"v".to_vec())
            .is_err());
        assert!(a.set(&"n".repeat(MAX_MAP_NAME), "k", b"v".to_vec()).is_ok());

        // A peer that does not check (an older version) cannot push one in,
        // and the good maps in the same pull still arrive.
        let up = Maps::memory().set("fine", "k", b"v".to_vec()).unwrap();
        let long = "n".repeat(MAX_MAP_NAME + 1);
        assert!(a.import(&long, &up).is_err());
        let pull = parts(&[long.as_bytes(), &up, b"fine", &up]);
        let got = a.import_all(&pull).unwrap();
        assert_eq!(got, vec![("fine".to_string(), vec!["k".to_string()])]);
    }

    #[test]
    fn one_map_failing_to_save_does_not_hold_back_the_rest() {
        let dir = std::env::temp_dir().join(format!("mycelium-maps-fail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let a = Maps::open(dir.clone()).unwrap();
        a.set("good", "k", b"v".to_vec()).unwrap();
        // Bypass the name check, as a map from before it existed would.
        {
            let mut g = a.lock();
            let long = "n".repeat(200);
            let d = LoroDoc::new();
            d.get_map("m")
                .insert("k", LoroValue::from(vec![1u8]))
                .unwrap();
            g.docs.insert(long.clone(), d);
            g.dirty.insert(long);
        }
        let failed = a.flush();
        assert_eq!(failed.len(), 1, "only the unsavable map fails");
        assert!(a.flush().len() == 1, "and it is retried, not dropped");
        a.set("good", "k2", b"v".to_vec()).unwrap();
        assert!(a.flush().iter().all(|(n, _)| n != "good"));
        drop(a);
        let a = Maps::open(dir).unwrap();
        assert_eq!(a.entries("good").len(), 2, "the good map was saved");
    }

    #[test]
    fn removes_replicate_and_snapshots_reload() {
        let dir = std::env::temp_dir().join(format!("mycelium-maps-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let a = Maps::open(dir.clone()).unwrap();
        let b = Maps::memory();
        let up = a.set("m", "gone", b"1".to_vec()).unwrap();
        b.import("m", &up).unwrap();
        let up = a.remove("m", "gone").unwrap();
        b.import("m", &up).unwrap();
        a.set("m", "kept", b"2".to_vec()).unwrap();
        assert_eq!(b.get("m", "gone"), None, "the remove reached b");
        assert!(a.flush().is_empty());
        drop(a);
        let a = Maps::open(dir).unwrap();
        assert_eq!(a.entries("m"), vec![("kept".to_string(), b"2".to_vec())]);
    }

    #[test]
    fn remove_many_compacts_and_leaves_other_keys() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-compact-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let m = Maps::open(dir.clone()).unwrap();
        m.set("m", "keep", b"small".to_vec()).unwrap();
        for i in 0..8 {
            m.set("m", &format!("big/{i}"), vec![7u8; 64 * 1024])
                .unwrap();
        }
        assert!(m.flush().is_empty());
        let keys: Vec<String> = (0..8).map(|i| format!("big/{i}")).collect();
        m.remove_many("m", &keys).unwrap();
        assert!(m.flush().is_empty());
        m.compact("m").unwrap();
        let on_disk = std::fs::metadata(dir.join(hex(b"m"))).unwrap().len();
        assert!(on_disk < 32 * 1024, "history compacted: {on_disk} bytes");
        drop(m);
        let m = Maps::open(dir.clone()).unwrap();
        assert_eq!(
            m.entries("m"),
            vec![("keep".to_string(), b"small".to_vec())]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn two_handles_on_one_dir_merge_instead_of_clobbering() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-shared-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let a = Maps::open(dir.clone()).unwrap();
        let b = Maps::open(dir.clone()).unwrap();
        a.set("m", "a", b"1".to_vec()).unwrap();
        assert!(a.flush().is_empty());
        b.set("m", "b", b"2".to_vec()).unwrap();
        assert!(b.flush().is_empty(), "b kept a's key when it flushed");
        assert_eq!(b.get("m", "a"), Some(b"1".to_vec()));
        assert_eq!(a.get("m", "b"), Some(b"2".to_vec()));
        // Both wrote from stale replicas: the merge keeps every key.
        a.set("m", "a2", b"x".to_vec()).unwrap();
        b.set("m", "b2", b"y".to_vec()).unwrap();
        assert!(a.flush().is_empty());
        assert!(b.flush().is_empty());
        let c = Maps::open(dir.clone()).unwrap();
        let keys: Vec<String> = c.entries("m").into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec!["a", "a2", "b", "b2"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn updates_append_without_rewriting_the_whole_map() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-append-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let m = Maps::open(dir.clone()).unwrap();
        m.set("m", "big", vec![3u8; 256 * 1024]).unwrap();
        assert!(m.flush().is_empty());
        let path = dir.join(hex(b"m"));
        let before = std::fs::metadata(&path).unwrap();
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            before.ino()
        };
        m.set("m", "small", b"x".to_vec()).unwrap();
        assert!(m.flush().is_empty());
        let after = std::fs::metadata(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(
                inode,
                after.ino(),
                "flush appended, did not replace the file"
            );
        }
        assert!(
            after.len() < before.len() + 1024,
            "a small update appended a small frame: {} -> {}",
            before.len(),
            after.len()
        );
        drop(m);
        let m = Maps::open(dir.clone()).unwrap();
        assert_eq!(m.get("m", "big"), Some(vec![3u8; 256 * 1024]));
        assert_eq!(m.get("m", "small"), Some(b"x".to_vec()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_snapshot_is_read_then_migrated_to_a_journal() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-legacy-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let doc = LoroDoc::new();
        doc.get_map("m")
            .insert("old", LoroValue::from(b"1".to_vec()))
            .unwrap();
        doc.commit();
        let snapshot = doc.export(ExportMode::Snapshot).unwrap();
        let path = dir.join(hex(b"m"));
        write_atomic(&dir, &hex(b"m"), &snapshot).unwrap();

        let m = Maps::open(dir.clone()).unwrap();
        assert_eq!(m.get("m", "old"), Some(b"1".to_vec()));
        m.set("m", "new", b"2".to_vec()).unwrap();
        assert!(m.flush().is_empty());
        assert!(std::fs::read(&path).unwrap().starts_with(MAGIC));
        drop(m);
        let m = Maps::open(dir.clone()).unwrap();
        assert_eq!(
            m.entries("m"),
            vec![
                ("new".to_string(), b"2".to_vec()),
                ("old".to_string(), b"1".to_vec())
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn torn_journal_tail_is_discarded_and_repaired_by_the_next_append() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-torn-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let m = Maps::open(dir.clone()).unwrap();
        m.set("m", "k", b"1".to_vec()).unwrap();
        assert!(m.flush().is_empty());
        drop(m);
        let path = dir.join(hex(b"m"));
        let good = std::fs::read(&path).unwrap();
        let mut torn = good.clone();
        torn.extend_from_slice(&[0, 0, 0, 10, 9, 8, 7]);
        std::fs::write(&path, &torn).unwrap();

        let m = Maps::open(dir.clone()).unwrap();
        assert_eq!(m.get("m", "k"), Some(b"1".to_vec()));
        m.set("m", "k2", b"2".to_vec()).unwrap();
        assert!(m.flush().is_empty());
        drop(m);
        let repaired = std::fs::read(&path).unwrap();
        assert!(
            repaired.len() > good.len(),
            "new frame was appended after the cut"
        );
        let m = Maps::open(dir.clone()).unwrap();
        assert_eq!(m.get("m", "k"), Some(b"1".to_vec()));
        assert_eq!(m.get("m", "k2"), Some(b"2".to_vec()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn another_processes_compaction_keeps_pending_local_changes_loadable() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-rebase-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let a = Maps::open(dir.clone()).unwrap();
        let b = Maps::open(dir.clone()).unwrap();
        a.set("m", "base", b"0".to_vec()).unwrap();
        assert!(a.flush().is_empty());
        assert_eq!(b.get("m", "base"), Some(b"0".to_vec()));

        // Both write from the same on-disk state before seeing each other.
        a.set("m", "from-a", b"a".to_vec()).unwrap();
        b.set("m", "from-b", b"b".to_vec()).unwrap();
        assert!(a.flush().is_empty());
        a.compact("m").unwrap();

        // b's update was based on history the compacted snapshot trimmed.
        // Its next write must rebase rather than corrupt the journal.
        b.set("m", "from-b2", b"b2".to_vec()).unwrap();
        assert!(b.flush().is_empty());

        drop(a);
        drop(b);
        let c = Maps::open(dir.clone()).unwrap();
        assert_eq!(c.get("m", "base"), Some(b"0".to_vec()));
        assert_eq!(c.get("m", "from-a"), Some(b"a".to_vec()));
        assert_eq!(c.get("m", "from-b"), Some(b"b".to_vec()));
        assert_eq!(c.get("m", "from-b2"), Some(b"b2".to_vec()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_loads_maps_lazily_and_keys_returns_sorted_live_keys() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-lazy-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let m = Maps::open(dir.clone()).unwrap();
        m.set("alpha", "z", b"1".to_vec()).unwrap();
        m.set("alpha", "a", b"2".to_vec()).unwrap();
        m.set("alpha", "gone", b"3".to_vec()).unwrap();
        m.remove("alpha", "gone").unwrap();
        m.set("beta", "big", vec![9u8; 64 * 1024]).unwrap();
        assert!(m.flush().is_empty());
        drop(m);

        let m = Maps::open(dir.clone()).unwrap();
        assert!(!m.is_loaded("alpha"), "open must not eagerly import alpha");
        assert!(!m.is_loaded("beta"), "open must not eagerly import beta");

        assert_eq!(m.keys("alpha"), vec!["a".to_string(), "z".to_string()]);
        assert!(m.is_loaded("alpha"));
        assert!(!m.is_loaded("beta"), "reading alpha must not load beta");

        assert_eq!(m.get("beta", "big"), Some(vec![9u8; 64 * 1024]));
        assert!(m.is_loaded("beta"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn frame_count_is_tracked_and_compacts_at_threshold() {
        let dir = std::env::temp_dir().join(format!(
            "mycelium-maps-frames-{}-{}",
            std::process::id(),
            crate::raft::random_u64()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let a = Maps::open(dir.clone()).unwrap();
        let b = Maps::open(dir.clone()).unwrap();
        a.set("m", "k1", b"v1".to_vec()).unwrap();
        assert!(a.flush().is_empty());
        assert_eq!(a.lock().files["m"].frames, 1);
        // Load on b, then append on a and verify b reads only the tail and updates frame count.
        assert_eq!(b.get("m", "k1"), Some(b"v1".to_vec()));
        a.set("m", "k2", b"v2".to_vec()).unwrap();
        assert!(a.flush().is_empty());
        assert_eq!(a.lock().files["m"].frames, 2);
        assert_eq!(b.get("m", "k2"), Some(b"v2".to_vec()));
        assert_eq!(b.lock().files["m"].frames, 2);

        // Push frame counter to the threshold edge and flush one more update -> auto-compacts to 1 frame.
        a.lock().files.get_mut("m").unwrap().frames = COMPACT_FRAMES - 1;
        a.set("m", "k3", b"v3".to_vec()).unwrap();
        assert!(a.flush().is_empty());
        assert_eq!(
            a.lock().files["m"].frames,
            1,
            "reaching COMPACT_FRAMES must compact the journal to a single frame"
        );
        assert_eq!(b.keys("m"), vec!["k1", "k2", "k3"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
