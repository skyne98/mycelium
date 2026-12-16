//! Local-first CRDT documents (Loro): every participant keeps a local replica
//! of each doc it opens, so reads are immediate, writes apply locally and sync
//! in the background, and clients may persist replicas via `with_cache_dir`.
//!
//! Supports `Text`, `List<T>`, `Counter`, and nested `Doc` structures, records
//! each entry's writer `DeviceId`, delivers updates only to voting nodes and
//! interested subscribers, and diffs local state on reconnect so watches never
//! miss changes or deletions across failover.

use crate::maps::{hex, unhex, MAX_MAP_NAME};
use crate::mesh::DeviceId;
use crate::mmap::MappedFile;
use crate::transport::{parts, Blobs};
use crate::wal::write_atomic;
use crate::Result;
use loro::{
    ExportMode, LoroCounter, LoroDoc, LoroList, LoroMap, LoroResult, LoroText, LoroValue,
    ValueOrContainer, VersionVector,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::broadcast;

/// Wire roles for local-first docs (80+).
pub(crate) const DOC_PUSH: u8 = 80;
pub(crate) const DOC_PULL: u8 = 81;
pub(crate) const DOC_WATCH: u8 = 82;
pub(crate) const DOC_VERSIONS: u8 = 83;

const ROOT_MAP: &str = "m";
const ROOT_TEXT: &str = "t";
const ROOT_LIST: &str = "l";
const ROOT_COUNTER: &str = "c";
const WRITERS_MAP: &str = "_writers";

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err("a doc needs a name".into());
    }
    if name.len() > MAX_MAP_NAME {
        return Err(format!("doc name of {} bytes exceeds {MAX_MAP_NAME}", name.len()).into());
    }
    Ok(())
}

/// One operation in a `TextDelta` produced by `Text::watch()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextOp {
    Retain(usize),
    Insert(String),
    Delete(usize),
}

/// Delta emitted by `Text::watch()` whenever a text doc changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextDelta {
    /// Full text after the change.
    pub text: String,
    /// Minimal prefix/suffix diff operations from the previous text.
    pub ops: Vec<TextOp>,
}

/// Compute a minimal character-level diff (`Retain`/`Delete`/`Insert`) between
/// `old` and `new`.
pub(crate) fn diff_text(old: &str, new: &str) -> Vec<TextOp> {
    if old == new {
        return Vec::new();
    }
    let old_chars: Vec<char> = old.chars().collect();
    let new_chars: Vec<char> = new.chars().collect();
    let mut prefix = 0;
    while prefix < old_chars.len()
        && prefix < new_chars.len()
        && old_chars[prefix] == new_chars[prefix]
    {
        prefix += 1;
    }
    let mut old_end = old_chars.len();
    let mut new_end = new_chars.len();
    while old_end > prefix && new_end > prefix && old_chars[old_end - 1] == new_chars[new_end - 1] {
        old_end -= 1;
        new_end -= 1;
    }
    let mut ops = Vec::new();
    if prefix > 0 {
        ops.push(TextOp::Retain(prefix));
    }
    if old_end > prefix {
        ops.push(TextOp::Delete(old_end - prefix));
    }
    if new_end > prefix {
        let inserted: String = new_chars[prefix..new_end].iter().collect();
        ops.push(TextOp::Insert(inserted));
    }
    ops
}

/// Change emitted by `Doc::watch()` for a top-level map key, including deletions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocChange {
    pub key: String,
    pub value: Option<Vec<u8>>,
    pub writer: Option<DeviceId>,
}

fn bin_value(v: ValueOrContainer) -> Option<Vec<u8>> {
    match v {
        ValueOrContainer::Value(LoroValue::Binary(b)) => Some(b.to_vec()),
        _ => None,
    }
}

fn str_value(v: ValueOrContainer) -> Option<String> {
    match v {
        ValueOrContainer::Value(LoroValue::String(s)) => Some(s.to_string()),
        _ => None,
    }
}

struct Inner {
    docs: HashMap<String, LoroDoc>,
    loaded: HashSet<String>,
    dirty: HashSet<String>,
    peer: u64,
}

impl Inner {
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

/// Local replica store for Loro documents, shared by nodes (for durability and
/// interest-based fan-out) and clients (for local-first reads/writes and
/// optional disk caching).
pub(crate) struct Docs {
    inner: Mutex<Inner>,
    dir: Option<PathBuf>,
    flushing: Mutex<()>,
    /// Broadcasts `(doc_name, update_bytes)` whenever a doc changes locally or
    /// via import, driving both local watches and interest-based network fan-out.
    updates: broadcast::Sender<(String, Vec<u8>)>,
    /// Count of active watchers per doc name (for interest-based delivery).
    interests: Mutex<HashMap<String, usize>>,
}

impl Docs {
    pub fn memory() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                docs: HashMap::new(),
                loaded: HashSet::new(),
                dirty: HashSet::new(),
                peer: crate::raft::random_u64() >> 1,
            }),
            dir: None,
            flushing: Mutex::new(()),
            updates: broadcast::channel(1024).0,
            interests: Mutex::new(HashMap::new()),
        })
    }

    /// Open `dir` for lazy doc access: persisted snapshots are memory-mapped
    /// and imported on first access to each doc rather than eagerly on startup.
    pub fn open(dir: PathBuf) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&dir)?;
        Ok(Arc::new(Self {
            inner: Mutex::new(Inner {
                docs: HashMap::new(),
                loaded: HashSet::new(),
                dirty: HashSet::new(),
                peer: crate::raft::random_u64() >> 1,
            }),
            dir: Some(dir),
            flushing: Mutex::new(()),
            updates: broadcast::channel(1024).0,
            interests: Mutex::new(HashMap::new()),
        }))
    }

    fn ensure_loaded(&self, g: &mut Inner, name: &str) -> Result<()> {
        if g.loaded.contains(name) || g.docs.contains_key(name) {
            return Ok(());
        }
        let Some(dir) = &self.dir else {
            return Ok(());
        };
        if name.is_empty() || name.len() > MAX_MAP_NAME {
            return Ok(());
        }
        let path = dir.join(hex(name.as_bytes()));
        match MappedFile::open(&path) {
            Ok(mapped) => {
                g.doc(name)?.import(&mapped)?;
                g.loaded.insert(name.to_string());
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                g.loaded.insert(name.to_string());
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    fn ensure_all_loaded(&self, g: &mut Inner) -> Result<()> {
        let Some(dir) = &self.dir else {
            return Ok(());
        };
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            let Some(name) = path
                .file_name()
                .and_then(|f| f.to_str())
                .filter(|f| !f.ends_with(".tmp"))
                .and_then(unhex)
                .and_then(|b| String::from_utf8(b).ok())
            else {
                continue;
            };
            self.ensure_loaded(g, &name)?;
        }
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn subscribe_updates(&self) -> broadcast::Receiver<(String, Vec<u8>)> {
        self.updates.subscribe()
    }

    pub fn add_interest(&self, name: &str) {
        *self
            .interests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(name.to_string())
            .or_insert(0) += 1;
    }

    pub fn remove_interest(&self, name: &str) {
        let mut map = self.interests.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = map.get_mut(name) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                map.remove(name);
            }
        }
    }

    #[cfg(test)]
    pub fn has_doc(&self, name: &str) -> bool {
        self.lock().docs.contains_key(name)
    }

    fn edit(
        &self,
        name: &str,
        writer: Option<(&str, &DeviceId)>,
        f: impl FnOnce(&LoroDoc) -> LoroResult<()>,
    ) -> Result<Vec<u8>> {
        let update = {
            let mut g = self.lock();
            self.ensure_loaded(&mut g, name)?;
            let doc = g.doc(name)?;
            let before = doc.oplog_vv();
            f(doc)?;
            if let Some((wkey, dev)) = writer {
                doc.get_map(WRITERS_MAP)
                    .insert(wkey, LoroValue::from(dev.as_str()))?;
            }
            doc.commit();
            let up = doc.export(ExportMode::updates(&before))?;
            g.dirty.insert(name.to_string());
            up
        };
        if !update.is_empty() {
            let _ = self.updates.send((name.to_string(), update.clone()));
        }
        Ok(update)
    }

    // --------------------------------------------------------------- text

    pub fn text_insert(
        &self,
        name: &str,
        pos: usize,
        s: &str,
        writer: &DeviceId,
    ) -> Result<Vec<u8>> {
        self.edit(name, Some((ROOT_TEXT, writer)), |doc| {
            let t: LoroText = doc.get_text(ROOT_TEXT);
            t.insert(pos, s)
        })
    }

    pub fn text_delete(
        &self,
        name: &str,
        pos: usize,
        len: usize,
        writer: &DeviceId,
    ) -> Result<Vec<u8>> {
        self.edit(name, Some((ROOT_TEXT, writer)), |doc| {
            let t: LoroText = doc.get_text(ROOT_TEXT);
            t.delete(pos, len)
        })
    }

    pub fn text_splice(
        &self,
        name: &str,
        pos: usize,
        len: usize,
        s: &str,
        writer: &DeviceId,
    ) -> Result<Vec<u8>> {
        self.edit(name, Some((ROOT_TEXT, writer)), |doc| {
            let t: LoroText = doc.get_text(ROOT_TEXT);
            t.splice(pos, len, s).map(drop)
        })
    }

    pub fn text_get(&self, name: &str) -> String {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        g.docs
            .get(name)
            .map(|d| d.get_text(ROOT_TEXT).to_string())
            .unwrap_or_default()
    }

    // --------------------------------------------------------------- list

    pub fn list_push(&self, name: &str, val: Vec<u8>, writer: &DeviceId) -> Result<Vec<u8>> {
        self.edit(name, Some((ROOT_LIST, writer)), |doc| {
            let l: LoroList = doc.get_list(ROOT_LIST);
            l.push(LoroValue::from(val))
        })
    }

    pub fn list_insert(
        &self,
        name: &str,
        idx: usize,
        val: Vec<u8>,
        writer: &DeviceId,
    ) -> Result<Vec<u8>> {
        self.edit(name, Some((ROOT_LIST, writer)), |doc| {
            let l: LoroList = doc.get_list(ROOT_LIST);
            l.insert(idx, LoroValue::from(val))
        })
    }

    pub fn list_remove(&self, name: &str, idx: usize, writer: &DeviceId) -> Result<Vec<u8>> {
        self.edit(name, Some((ROOT_LIST, writer)), |doc| {
            let l: LoroList = doc.get_list(ROOT_LIST);
            l.delete(idx, 1)
        })
    }

    pub fn list_items(&self, name: &str) -> Vec<Vec<u8>> {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        let Some(doc) = g.docs.get(name) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        doc.get_list(ROOT_LIST).for_each(|v| {
            if let Some(b) = bin_value(v) {
                out.push(b);
            }
        });
        out
    }

    // ------------------------------------------------------------ counter

    pub fn counter_inc(&self, name: &str, delta: i64, writer: &DeviceId) -> Result<Vec<u8>> {
        self.edit(name, Some((ROOT_COUNTER, writer)), |doc| {
            let c: LoroCounter = doc.get_counter(ROOT_COUNTER);
            c.increment(delta as f64)
        })
    }

    pub fn counter_value(&self, name: &str) -> i64 {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        g.docs
            .get(name)
            .map(|d| d.get_counter(ROOT_COUNTER).get_value().round() as i64)
            .unwrap_or(0)
    }

    // --------------------------------------------------------- nested doc

    pub fn map_set(
        &self,
        name: &str,
        key: &str,
        val: Vec<u8>,
        writer: &DeviceId,
    ) -> Result<Vec<u8>> {
        self.edit(name, Some((key, writer)), |doc| {
            let m: LoroMap = doc.get_map(ROOT_MAP);
            m.insert(key, LoroValue::from(val))
        })
    }

    pub fn map_remove(&self, name: &str, key: &str, writer: &DeviceId) -> Result<Vec<u8>> {
        self.edit(name, Some((key, writer)), |doc| {
            let m: LoroMap = doc.get_map(ROOT_MAP);
            m.delete(key)
        })
    }

    pub fn map_get(&self, name: &str, key: &str) -> Option<Vec<u8>> {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        bin_value(g.docs.get(name)?.get_map(ROOT_MAP).get(key)?)
    }

    pub fn map_entries(&self, name: &str) -> HashMap<String, Vec<u8>> {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        let mut out = HashMap::new();
        if let Some(doc) = g.docs.get(name) {
            doc.get_map(ROOT_MAP).for_each(|k, v| {
                if let Some(b) = bin_value(v) {
                    out.insert(k.to_string(), b);
                }
            });
        }
        out
    }

    /// Set a key inside a nested sub-map at `sub_map` of `doc_name`.
    pub fn nested_map_set(
        &self,
        name: &str,
        sub_map: &str,
        key: &str,
        val: Vec<u8>,
        writer: &DeviceId,
    ) -> Result<Vec<u8>> {
        let wkey = format!("{sub_map}/{key}");
        self.edit(name, Some((&wkey, writer)), |doc| {
            let root = doc.get_map(ROOT_MAP);
            let child = root.ensure_mergeable_map(sub_map)?;
            child.insert(key, LoroValue::from(val))
        })
    }

    pub fn nested_map_get(&self, name: &str, sub_map: &str, key: &str) -> Option<Vec<u8>> {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        let doc = g.docs.get(name)?;
        match doc.get_map(ROOT_MAP).get(sub_map)? {
            ValueOrContainer::Container(c) => bin_value(c.into_map().ok()?.get(key)?),
            _ => None,
        }
    }

    /// Insert text into a nested `LoroText` container under `field` of `doc_name`.
    pub fn nested_text_insert(
        &self,
        name: &str,
        field: &str,
        pos: usize,
        s: &str,
        writer: &DeviceId,
    ) -> Result<Vec<u8>> {
        self.edit(name, Some((field, writer)), |doc| {
            let root = doc.get_map(ROOT_MAP);
            let child = root.ensure_mergeable_text(field)?;
            child.insert(pos, s)
        })
    }

    pub fn nested_text_get(&self, name: &str, field: &str) -> String {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        let Some(doc) = g.docs.get(name) else {
            return String::new();
        };
        match doc.get_map(ROOT_MAP).get(field) {
            Some(ValueOrContainer::Container(c)) => {
                c.into_text().map(|t| t.to_string()).unwrap_or_default()
            }
            _ => String::new(),
        }
    }

    /// Last writer `DeviceId` recorded for `key` (or container name like `"t"`, `"l"`, `"c"`).
    pub fn writer(&self, name: &str, key: &str) -> Option<DeviceId> {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        let v = g.docs.get(name)?.get_map(WRITERS_MAP).get(key)?;
        str_value(v).map(DeviceId)
    }

    // --------------------------------------------------- sync & persistence

    /// Current version vector of `name`, encoded. Empty if the doc does not exist yet.
    pub fn version_vector(&self, name: &str) -> Vec<u8> {
        let mut g = self.lock();
        let _ = self.ensure_loaded(&mut g, name);
        g.docs
            .get(name)
            .map(|d| d.oplog_vv().encode())
            .unwrap_or_default()
    }

    /// Export all updates for `name` missing from `their_vv_bytes`.
    pub fn export_missing(&self, name: &str, their_vv_bytes: &[u8]) -> Result<Vec<u8>> {
        let theirs = if their_vv_bytes.is_empty() {
            VersionVector::default()
        } else {
            VersionVector::decode(their_vv_bytes).unwrap_or_default()
        };
        let mut g = self.lock();
        self.ensure_loaded(&mut g, name)?;
        let Some(doc) = g.docs.get(name) else {
            return Ok(Vec::new());
        };
        if theirs.includes_vv(&doc.oplog_vv()) {
            return Ok(Vec::new());
        }
        Ok(doc.export(ExportMode::updates(&theirs))?)
    }

    /// Export the full state of `name` (used to push local offline edits on reconnect).
    pub fn export_all(&self, name: &str) -> Result<Vec<u8>> {
        let mut g = self.lock();
        self.ensure_loaded(&mut g, name)?;
        let Some(doc) = g.docs.get(name) else {
            return Ok(Vec::new());
        };
        Ok(doc.export(ExportMode::updates(&VersionVector::default()))?)
    }

    /// Import a Loro update into `name`. Returns `Ok(true)` if the doc changed,
    /// broadcasting all newly applied updates (including any previously pending
    /// out-of-order ops that became causally ready).
    pub fn import(&self, name: &str, update: &[u8]) -> Result<bool> {
        if update.is_empty() {
            return Ok(false);
        }
        let applied = {
            let mut g = self.lock();
            self.ensure_loaded(&mut g, name)?;
            let doc = g.doc(name)?;
            let before = doc.oplog_vv();
            doc.import(update)?;
            let after = doc.oplog_vv();
            if before == after {
                Vec::new()
            } else {
                let up = doc.export(ExportMode::updates(&before))?;
                g.dirty.insert(name.to_string());
                up
            }
        };
        if !applied.is_empty() {
            let _ = self.updates.send((name.to_string(), applied));
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// `parts[name, vv, ...]` for every doc held here (cluster anti-entropy).
    pub fn all_versions(&self) -> Vec<u8> {
        let mut g = self.lock();
        let _ = self.ensure_all_loaded(&mut g);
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

    /// Export missing updates for every doc given caller's `all_versions()`.
    pub fn all_missing(&self, versions: &[u8]) -> Result<Vec<u8>> {
        let mut theirs = HashMap::new();
        let mut b = Blobs::new(versions);
        while !b.is_empty() {
            let name = b.text()?;
            theirs.insert(name, VersionVector::decode(b.take()?).unwrap_or_default());
        }
        let mut g = self.lock();
        self.ensure_all_loaded(&mut g)?;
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

    pub fn import_all(&self, body: &[u8]) -> Result<()> {
        let mut b = Blobs::new(body);
        while !b.is_empty() {
            let name = b.text()?;
            let _ = self.import(&name, b.take()?);
        }
        Ok(())
    }

    /// Flush dirty docs to disk atomically (no-op for in-memory stores).
    pub fn flush(&self) -> Vec<(String, std::io::Error)> {
        let Some(dir) = &self.dir else {
            return Vec::new();
        };
        let _one = self.flushing.lock().unwrap_or_else(|e| e.into_inner());
        let mut failed = Vec::new();
        let snaps: Vec<(String, Vec<u8>)> = {
            let mut g = self.lock();
            let names: Vec<String> = g.dirty.drain().collect();
            let mut out = Vec::new();
            for n in names {
                let Some(d) = g.docs.get(&n) else { continue };
                match d.export(ExportMode::Snapshot) {
                    Ok(snap) => out.push((n, snap)),
                    Err(e) => failed.push((n, std::io::Error::other(e.to_string()))),
                }
            }
            out
        };
        for (name, snap) in snaps {
            if let Err(e) = write_atomic(dir, &hex(name.as_bytes()), &snap) {
                failed.push((name, e));
            }
        }
        if !failed.is_empty() {
            self.lock()
                .dirty
                .extend(failed.iter().map(|(n, _)| n.clone()));
        }
        failed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Client, DeviceKey, Node, Peer};
    use std::net::SocketAddr;
    use std::time::Duration;

    fn free_addr() -> SocketAddr {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap()
    }

    fn fresh_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mycelium-docs-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
        for _ in 0..200 {
            if ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("not within 5 s: {what}");
    }

    #[test]
    fn text_diff_produces_minimal_ops() {
        assert_eq!(diff_text("abc", "abc"), vec![]);
        assert_eq!(
            diff_text("hello world", "hello brave world"),
            vec![TextOp::Retain(6), TextOp::Insert("brave ".into())]
        );
        assert_eq!(
            diff_text("hello brave world", "hello world"),
            vec![TextOp::Retain(6), TextOp::Delete(6)]
        );
        assert_eq!(
            diff_text("foobar", "foobaz"),
            vec![
                TextOp::Retain(5),
                TextOp::Delete(1),
                TextOp::Insert("z".into())
            ]
        );
    }

    #[test]
    fn randomized_concurrent_operations_on_three_replicas_converge() {
        let dev = [
            DeviceId::from("d0"),
            DeviceId::from("d1"),
            DeviceId::from("d2"),
        ];
        let replicas = [Docs::memory(), Docs::memory(), Docs::memory()];
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        for step in 0..300u64 {
            let r = (next() % 3) as usize;
            let op = next() % 9;
            match op {
                0 => {
                    let cur = replicas[r].text_get("doc");
                    let len = cur.chars().count();
                    let pos = if len == 0 {
                        0
                    } else {
                        (next() as usize) % (len + 1)
                    };
                    let s = format!("{}", (b'a' + (step % 26) as u8) as char);
                    replicas[r].text_insert("doc", pos, &s, &dev[r]).unwrap();
                }
                1 => {
                    let cur = replicas[r].text_get("doc");
                    let len = cur.chars().count();
                    if len > 0 {
                        let pos = (next() as usize) % len;
                        replicas[r].text_delete("doc", pos, 1, &dev[r]).unwrap();
                    }
                }
                2 => {
                    let cur = replicas[r].text_get("doc");
                    let len = cur.chars().count();
                    let pos = if len == 0 { 0 } else { (next() as usize) % len };
                    let del = if len > pos { 1 } else { 0 };
                    replicas[r]
                        .text_splice("doc", pos, del, "X", &dev[r])
                        .unwrap();
                }
                3 => {
                    replicas[r]
                        .list_push("doc", step.to_be_bytes().to_vec(), &dev[r])
                        .unwrap();
                }
                4 => {
                    let items = replicas[r].list_items("doc");
                    if !items.is_empty() {
                        let idx = (next() as usize) % items.len();
                        replicas[r].list_remove("doc", idx, &dev[r]).unwrap();
                    }
                }
                5 => {
                    let delta = (next() % 11) as i64 - 5;
                    replicas[r].counter_inc("doc", delta, &dev[r]).unwrap();
                }
                6 => {
                    let k = format!("k{}", next() % 8);
                    replicas[r]
                        .map_set("doc", &k, step.to_be_bytes().to_vec(), &dev[r])
                        .unwrap();
                }
                7 => {
                    let k = format!("k{}", next() % 8);
                    replicas[r].map_remove("doc", &k, &dev[r]).unwrap();
                }
                _ => {
                    // Partial gossip between two random replicas.
                    let a = (next() % 3) as usize;
                    let b = (a + 1 + (next() % 2) as usize) % 3;
                    let missing = replicas[a]
                        .export_missing("doc", &replicas[b].version_vector("doc"))
                        .unwrap();
                    replicas[b].import("doc", &missing).unwrap();
                }
            }
        }

        // Full all-pairs convergence.
        for a in 0..3 {
            for b in 0..3 {
                if a != b {
                    let missing = replicas[a]
                        .export_missing("doc", &replicas[b].version_vector("doc"))
                        .unwrap();
                    replicas[b].import("doc", &missing).unwrap();
                }
            }
        }

        let t0 = replicas[0].text_get("doc");
        let l0 = replicas[0].list_items("doc");
        let c0 = replicas[0].counter_value("doc");
        let m0 = replicas[0].map_entries("doc");
        for (r, replica) in replicas.iter().enumerate().skip(1) {
            assert_eq!(replica.text_get("doc"), t0, "text diverged on {r}");
            assert_eq!(replica.list_items("doc"), l0, "list diverged on {r}");
            assert_eq!(replica.counter_value("doc"), c0, "counter diverged on {r}");
            assert_eq!(replica.map_entries("doc"), m0, "map diverged on {r}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn offline_edits_merge_and_cache_persists() {
        let dir = fresh_dir("offline");
        let cache_a = fresh_dir("cache-a");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        // Client A edits with a persistent cache dir, then disconnects.
        let a = Client::to(node.addr)
            .with_cache_dir(&cache_a)
            .connect()
            .await
            .unwrap();
        a.text("notes").insert(0, "hello").unwrap();
        a.text("notes").sync().await.unwrap();
        a.doc("meta").set("k1", &"from-a".to_string()).unwrap();
        a.doc("meta").sync().await.unwrap();
        drop(a);

        // Simulate offline edit directly on A's cached replica while disconnected.
        {
            let cached = Docs::open(cache_a.clone()).unwrap();
            assert_eq!(cached.text_get("notes"), "hello");
            cached
                .text_insert("notes", 5, " offline", &DeviceId::from("a"))
                .unwrap();
            assert!(cached.flush().is_empty());
        }

        // Meanwhile Client B edits the same doc online on the cluster.
        let b = Client::to(node.addr).connect().await.unwrap();
        b.text("notes").sync().await.unwrap();
        assert_eq!(b.text("notes").get(), "hello");
        b.text("notes").insert(0, ">> ").unwrap();
        b.text("notes").sync().await.unwrap();

        // Client A reconnects with its cache dir -> offline + online edits merge!
        let a2 = Client::to(node.addr)
            .with_cache_dir(&cache_a)
            .connect()
            .await
            .unwrap();
        // Immediate local read sees cached offline edit even before sync.
        assert_eq!(a2.text("notes").get(), "hello offline");
        a2.text("notes").sync().await.unwrap();
        b.text("notes").sync().await.unwrap();

        assert_eq!(a2.text("notes").get(), ">> hello offline");
        assert_eq!(b.text("notes").get(), ">> hello offline");
        assert_eq!(
            a2.doc("meta").get::<String>("k1").as_deref(),
            Some("from-a")
        );

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&cache_a);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn text_list_counter_nested_doc_and_writers_converge() {
        let dir = fresh_dir("types");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let ka = DeviceKey::generate().unwrap();
        let kb = DeviceKey::generate().unwrap();
        let a = Client::to(node.addr)
            .with_device_key(ka.clone())
            .connect()
            .await
            .unwrap();
        let b = Client::to(node.addr)
            .with_device_key(kb.clone())
            .connect()
            .await
            .unwrap();

        // Concurrent text edits + watch deltas
        let ta = a.text("draft");
        let tb = b.text("draft");
        let mut trx = tb.watch();
        ta.insert(0, "hello world").unwrap();
        ta.sync().await.unwrap();
        let delta = tokio::time::timeout(Duration::from_secs(3), trx.recv())
            .await
            .expect("text delta")
            .unwrap();
        assert_eq!(delta.text, "hello world");
        assert_eq!(delta.ops, vec![TextOp::Insert("hello world".into())]);
        tb.splice(6, 5, "mycelium").unwrap();
        tb.sync().await.unwrap();
        eventually("a sees spliced text", || ta.get() == "hello mycelium").await;
        assert_eq!(ta.writer(), Some(kb.device_id()));

        // List
        let la = a.list::<String>("items");
        let lb = b.list::<String>("items");
        la.push(&"one".into()).unwrap();
        la.push(&"two".into()).unwrap();
        la.sync().await.unwrap();
        eventually("b sees list items", || lb.items() == vec!["one", "two"]).await;
        lb.insert(1, &"mid".into()).unwrap();
        lb.sync().await.unwrap();
        eventually("a sees inserted item", || {
            la.items() == vec!["one", "mid", "two"]
        })
        .await;

        // Counter
        let ca = a.counter("clicks");
        let cb = b.counter("clicks");
        ca.inc(5).unwrap();
        cb.inc(7).unwrap();
        cb.dec(2).unwrap();
        ca.sync().await.unwrap();
        cb.sync().await.unwrap();
        eventually("counters converge to 10", || {
            ca.value() == 10 && cb.value() == 10
        })
        .await;

        // Nested doc + writer attribution
        let da = a.doc("session/1");
        let db = b.doc("session/1");
        da.set("title", &"agent run".to_string()).unwrap();
        da.set_nested("meta", "model", &"opus".to_string()).unwrap();
        da.insert_nested_text("prompt", 0, "hi").unwrap();
        da.sync().await.unwrap();
        eventually("b sees nested doc", || {
            db.get::<String>("title").as_deref() == Some("agent run")
                && db.get_nested::<String>("meta", "model").as_deref() == Some("opus")
                && db.get_nested_text("prompt") == "hi"
        })
        .await;
        assert_eq!(db.writer("title"), Some(ka.device_id()));
        assert_eq!(db.writer("meta/model"), Some(ka.device_id()));

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn interest_based_delivery_only_syncs_opened_docs() {
        let dir = fresh_dir("interest");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let a = Client::to(node.addr).connect().await.unwrap();
        let b = Client::to(node.addr).connect().await.unwrap();

        // B opens only "public", never "private".
        let _bp = b.doc("public");
        a.doc("public").set("x", &1u64).unwrap();
        a.doc("private").set("secret", &99u64).unwrap();
        a.doc("public").sync().await.unwrap();
        a.doc("private").sync().await.unwrap();

        eventually("b receives public doc", || {
            b.doc("public").get::<u64>("x") == Some(1)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !b.backend.docs().has_doc("private"),
            "uninterested client must not receive docs it never opened"
        );
        assert!(
            node.handle().backend.docs().has_doc("private"),
            "voting node holds the doc for durability"
        );

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn watch_after_failover_sees_missed_deletions() {
        let dir = fresh_dir("failover-del");
        let addrs: Vec<SocketAddr> = (0..3).map(|_| free_addr()).collect();
        let mut nodes = Vec::new();
        for i in 0..3 {
            let peers: Vec<Peer> = addrs
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, a)| Peer::local(*a))
                .collect();
            nodes.push(
                Node::cluster(addrs[i], peers)
                    .with_data_dir(&dir)
                    .start()
                    .await
                    .unwrap(),
            );
        }

        // Wait for cluster to elect a leader.
        for _ in 0..100 {
            let mut has_leader = false;
            for n in &nodes {
                if n.is_leader().await {
                    has_leader = true;
                }
            }
            if has_leader {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Client connects to node 0 first, failing over to 1 or 2.
        let client = Client::any(addrs.iter().map(|a| Peer::local(*a)))
            .connect()
            .await
            .unwrap();
        let cdoc = client.doc("cfg");
        let mut rx = cdoc.watch();

        // Write initial keys through node 1 and wait for client watch to see them.
        let n1_doc = nodes[1].handle().doc("cfg");
        n1_doc.set("keep", &1u64).unwrap();
        n1_doc.set("delete_me", &2u64).unwrap();

        let mut saw_keep = false;
        let mut saw_del_initial = false;
        for _ in 0..10 {
            if let Ok(Some(ch)) = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await {
                if ch.key == "keep" && ch.value.is_some() {
                    saw_keep = true;
                }
                if ch.key == "delete_me" && ch.value.is_some() {
                    saw_del_initial = true;
                }
                if saw_keep && saw_del_initial {
                    break;
                }
            }
        }
        assert!(saw_keep && saw_del_initial, "initial keys must arrive");

        // Kill node 0 (which the client is currently connected to).
        nodes[0].shutdown();

        // While client fails over, delete "delete_me" and add "after" on node 1.
        n1_doc.remove("delete_me").unwrap();
        n1_doc.set("after", &3u64).unwrap();

        let mut saw_deletion = false;
        let mut saw_after = false;
        for _ in 0..20 {
            if let Ok(Some(ch)) = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                if ch.key == "delete_me" && ch.value.is_none() {
                    saw_deletion = true;
                }
                if ch.key == "after" && ch.value.is_some() {
                    saw_after = true;
                }
                if saw_deletion && saw_after {
                    break;
                }
            }
        }
        assert!(
            saw_deletion,
            "watch after failover must emit missed deletions"
        );
        assert!(saw_after, "watch after failover must emit new keys");

        for n in &nodes {
            n.shutdown();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_loads_docs_lazily_on_first_access() {
        let dir = fresh_dir("lazy");
        let dev = DeviceId::from("d0");
        let docs = Docs::open(dir.clone()).unwrap();
        docs.text_insert("one", 0, "hello", &dev).unwrap();
        docs.text_insert("two", 0, "world", &dev).unwrap();
        assert!(docs.flush().is_empty());
        drop(docs);

        let docs = Docs::open(dir.clone()).unwrap();
        assert!(!docs.has_doc("one"), "open must not eagerly import one");
        assert!(!docs.has_doc("two"), "open must not eagerly import two");

        assert_eq!(docs.text_get("one"), "hello");
        assert!(docs.has_doc("one"));
        assert!(!docs.has_doc("two"), "reading one must not load two");

        assert_eq!(docs.text_get("two"), "world");
        assert!(docs.has_doc("two"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
