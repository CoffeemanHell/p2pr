use std::io::Write as _;
use std::{
    io::SeekFrom,
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
    time::Duration,
};

use anyhow::{Context, bail};
use p2ps_proto::{LANES, MAX_BIG, read_big, write_big};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::{
    manifest::{Entry, hash_file},
    paths::{
        create_dirs_within, create_fresh, links_work, mark_of_the_web, publish, sanitize_published,
        streams_unsupported, validate_manifest,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub done: u64,
    pub total: u64,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum Ctrl {
    Manifest(Vec<Entry>),
    Offsets(Vec<u64>),
    Ack { index: u32, ok: bool },
}

pub const BAD_REPLY: &str = "Alıcıdan geçersiz yanıt.";
pub const BAD_DATA: &str = "Göndericiden geçersiz veri.";
pub const NO_SPACE: &str = "Yeterli disk alanı yok.";
pub const BUSY: &str = "Bu dosya başka bir işlemde alınıyor.";
const CHUNK: usize = 1 << 20;
const HEADER: usize = 13;

/// Streams for the rest of a file: block `k` of `CHUNK` bytes goes on stream `k % lanes(left)`.
fn lanes(left: u64) -> usize {
    usize::try_from(left.div_ceil(CHUNK as u64))
        .unwrap_or(LANES)
        .clamp(1, LANES)
}

fn fail(conn: &quinn::Connection, msg: &str) -> anyhow::Error {
    let reason: Vec<u8> = msg.bytes().take(200).collect();
    conn.close(1u32.into(), &reason);
    anyhow::anyhow!("{msg}")
}

fn explain(conn: &quinn::Connection, e: anyhow::Error) -> anyhow::Error {
    match conn.close_reason() {
        Some(quinn::ConnectionError::ApplicationClosed(c))
            if c.error_code != 0u32.into() && !c.reason.is_empty() =>
        {
            anyhow::anyhow!("{}", String::from_utf8_lossy(&c.reason))
        }
        _ => e,
    }
}

fn not_verified(path: &str) -> String {
    format!("Dosya doğrulanamadı: {path}")
}

pub async fn send_files(
    conn: &quinn::Connection,
    entries: &[Entry],
    sources: &[PathBuf],
    progress: impl Fn(Progress),
) -> anyhow::Result<()> {
    let r = send_inner(conn, entries, sources, progress)
        .await
        .map_err(|e| explain(conn, e));
    if r.is_ok() {
        conn.close(0u32.into(), b"done");
    }
    r
}

async fn send_inner(
    conn: &quinn::Connection,
    entries: &[Entry],
    sources: &[PathBuf],
    progress: impl Fn(Progress),
) -> anyhow::Result<()> {
    if entries.len() != sources.len() {
        bail!("entries and sources differ in length");
    }
    let (mut ctl_tx, mut ctl_rx) = conn.open_bi().await?;
    write_big(&mut ctl_tx, &Ctrl::Manifest(entries.to_vec())).await?;
    let offsets = match read_big(&mut ctl_rx).await? {
        Ctrl::Offsets(o)
            if o.len() == entries.len() && o.iter().zip(entries).all(|(o, e)| *o <= e.size) =>
        {
            o
        }
        _ => return Err(fail(conn, BAD_REPLY)),
    };
    let total = entries.iter().map(|e| e.size).sum();
    let mut done: u64 = offsets.iter().sum();
    progress(Progress { done, total });
    let mut buf = vec![0u8; CHUNK];
    for (i, (entry, src)) in entries.iter().zip(sources).enumerate() {
        let offset = offsets[i];
        let mut left = entry.size - offset;
        let mut streams = Vec::with_capacity(lanes(left));
        for lane in 0..lanes(left) {
            let mut s = conn.open_uni().await?;
            let mut head = (i as u32).to_be_bytes().to_vec();
            head.extend_from_slice(&offset.to_be_bytes());
            head.push(lane as u8);
            s.write_all(&head).await?;
            streams.push(s);
        }
        let mut f = tokio::fs::File::open(src)
            .await
            .with_context(|| src.display().to_string())?;
        f.seek(SeekFrom::Start(offset)).await?;
        for block in 0.. {
            if left == 0 {
                break;
            }
            let want = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
            if f.read_exact(&mut buf[..want]).await.is_err() {
                bail!("Dosya okunamadı: {}", src.display());
            }
            let lane = block % streams.len();
            streams[lane].write_all(&buf[..want]).await?;
            left -= want as u64;
            done += want as u64;
            progress(Progress { done, total });
        }
        for s in &mut streams {
            s.finish()?;
        }
    }
    let mut acked = vec![false; entries.len()];
    while acked.iter().any(|a| !a) {
        match read_big(&mut ctl_rx).await? {
            Ctrl::Ack { index, ok } if (index as usize) < entries.len() => {
                if !ok {
                    return Err(fail(conn, &not_verified(&entries[index as usize].path)));
                }
                acked[index as usize] = true;
            }
            _ => return Err(fail(conn, BAD_REPLY)),
        }
    }
    Ok(())
}

pub const STAGING_DIR: &str = ".p2ps";

pub fn manifest_fits(entries: &[Entry]) -> bool {
    postcard::to_allocvec(&Ctrl::Manifest(entries.to_vec())).is_ok_and(|b| b.len() <= MAX_BIG)
}

/// Short, fixed-length staging name bound to both the path and the expected content.
pub fn staging_key(entry: &Entry) -> String {
    let mut h = blake3::Hasher::new();
    h.update(entry.path.as_bytes());
    h.update(&[0]);
    h.update(&entry.hash);
    hex(&h.finalize().as_bytes()[..16])
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

enum Resume {
    Offset(u64),
    Done(PathBuf),
}

fn read_record(dest: &Path, done: &Path) -> Option<PathBuf> {
    if !std::fs::symlink_metadata(done).ok()?.is_file() {
        return None;
    }
    let rel = sanitize_published(&std::fs::read_to_string(done).ok()?)?;
    let mut cur = dest.to_path_buf();
    for c in rel.parent()?.components() {
        cur.push(c);
        if !std::fs::symlink_metadata(&cur).ok()?.is_dir() {
            return None;
        }
    }
    Some(dest.join(rel))
}

/// `locked` says whether the caller holds the entry's lock; without it a partial file may belong to
/// another receive or be cleaned up, so it is not resumed.
fn resume_state(dest: &Path, part: &Path, done: &Path, entry: &Entry, locked: bool) -> Resume {
    if let Some(fin) = read_record(dest, done) {
        let unchanged = std::fs::symlink_metadata(&fin)
            .is_ok_and(|m| m.is_file() && m.len() == entry.size)
            && hash_file(&fin, &AtomicBool::new(false), |_| {})
                .is_ok_and(|(h, _)| blake3::Hash::from(h) == blake3::Hash::from(entry.hash));
        if unchanged {
            return Resume::Done(fin);
        }
    }
    match std::fs::symlink_metadata(part) {
        Ok(m) if locked && m.is_file() && m.len() <= entry.size => Resume::Offset(m.len()),
        _ => Resume::Offset(0),
    }
}

/// Peak extra disk space for receiving `pending` files, given as (size, bytes already staged), in
/// order. With `copies`, each file exists twice while it is published.
fn space_needed(pending: &[(u64, u64)], copies: bool) -> u64 {
    let (mut used, mut peak) = (0u64, 0u64);
    for (size, staged) in pending {
        used = used.saturating_add(size - staged);
        peak = peak.max(used.saturating_add(if copies { *size } else { 0 }));
    }
    peak
}

fn staging_dir(dest: &Path) -> anyhow::Result<PathBuf> {
    crate::paths::create_dirs_within(dest, Path::new(STAGING_DIR))
        .with_context(|| dest.join(STAGING_DIR).display().to_string())?;
    Ok(dest.join(STAGING_DIR))
}

pub async fn recv_files(
    conn: &quinn::Connection,
    dest: &Path,
    progress: impl Fn(Progress),
) -> anyhow::Result<Vec<PathBuf>> {
    let ctl = conn
        .accept_bi()
        .await
        .map_err(|e| explain(conn, e.into()))?;
    recv_files_on(conn, ctl, dest, progress).await
}

/// Receives on `ctl`, the control stream the sender opened on `conn`.
pub async fn recv_files_on(
    conn: &quinn::Connection,
    ctl: crate::punch::Ctl,
    dest: &Path,
    progress: impl Fn(Progress),
) -> anyhow::Result<Vec<PathBuf>> {
    let r = recv_inner(conn, ctl, dest, progress)
        .await
        .map_err(|e| explain(conn, e));
    if r.is_ok() {
        let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
    }
    r
}

async fn recv_inner(
    conn: &quinn::Connection,
    (mut ctl_tx, mut ctl_rx): crate::punch::Ctl,
    dest: &Path,
    progress: impl Fn(Progress),
) -> anyhow::Result<Vec<PathBuf>> {
    let entries = match read_big(&mut ctl_rx).await {
        Ok(Ctrl::Manifest(e)) => e,
        _ => return Err(fail(conn, BAD_DATA)),
    };
    let Ok((rels, total)) = validate_manifest(&entries) else {
        return Err(fail(conn, BAD_DATA));
    };
    let staging = staging_dir(dest)?;
    let keys: Vec<String> = entries.iter().map(staging_key).collect();
    let parts: Vec<PathBuf> = keys
        .iter()
        .map(|k| staging.join(format!("{k}.part")))
        .collect();
    let dones: Vec<PathBuf> = keys
        .iter()
        .map(|k| staging.join(format!("{k}.done")))
        .collect();
    // A partial file is locked before its offset is read, so clear_staging cannot remove it meanwhile.
    let mut held: Vec<Option<EntryLock>> = Vec::with_capacity(entries.len());
    for (i, part) in parts.iter().enumerate() {
        held.push(if tokio::fs::symlink_metadata(part).await.is_ok() {
            Some(
                lock_staged(dest, &keys[i])
                    .await
                    .map_err(|e| fail(conn, &e))?,
            )
        } else {
            None
        });
    }
    let locked: Vec<bool> = held.iter().map(Option::is_some).collect();
    let resume: Vec<Resume> = {
        let (dest, entries, parts, dones) = (
            dest.to_path_buf(),
            entries.clone(),
            parts.clone(),
            dones.clone(),
        );
        tokio::task::spawn_blocking(move || {
            entries
                .iter()
                .enumerate()
                .map(|(i, e)| resume_state(&dest, &parts[i], &dones[i], e, locked[i]))
                .collect()
        })
        .await?
    };
    let offsets: Vec<u64> = resume
        .iter()
        .zip(&entries)
        .map(|(r, e)| match r {
            Resume::Offset(o) => *o,
            Resume::Done(_) => e.size,
        })
        .collect();
    let mut done: u64 = offsets.iter().sum();
    check_space(conn, dest, &resume, &entries).await?;
    write_big(&mut ctl_tx, &Ctrl::Offsets(offsets.clone())).await?;
    progress(Progress { done, total });
    let mut finals = Vec::with_capacity(entries.len());
    // The space check assumes manifest order.
    for index in 0..entries.len() {
        let offset = offsets[index];
        let entry = &entries[index];
        let mut streams = Vec::with_capacity(lanes(entry.size - offset));
        for lane in 0..lanes(entry.size - offset) {
            let mut s = conn.accept_uni().await?;
            let mut head = [0u8; HEADER];
            s.read_exact(&mut head)
                .await
                .map_err(|_| fail(conn, BAD_DATA))?;
            // Streams are accepted in the order they were opened.
            if head[..4] != (index as u32).to_be_bytes()
                || head[4..12] != offset.to_be_bytes()
                || usize::from(head[12]) != lane
            {
                return Err(fail(conn, BAD_DATA));
            }
            streams.push(s);
        }
        if let Resume::Done(fin) = &resume[index] {
            if streams[0].read_chunk(1).await?.is_some() {
                return Err(fail(conn, BAD_DATA));
            }
            finals.push(fin.clone());
            ack(&mut ctl_tx, index, true).await?;
            continue;
        }
        let part = &parts[index];
        let lock = match held[index].take() {
            Some(l) => l,
            None => lock_staged(dest, &keys[index])
                .await
                .map_err(|e| fail(conn, &e))?,
        };
        receive_part(conn, &mut streams, part, offset, entry.size, |n| {
            done += n;
            progress(Progress { done, total });
        })
        .await?;
        let p = part.clone();
        let (hash, _) =
            tokio::task::spawn_blocking(move || hash_file(&p, &AtomicBool::new(false), |_| {}))
                .await??;
        if blake3::Hash::from(hash) != blake3::Hash::from(entry.hash) {
            let _ = tokio::fs::remove_file(part).await;
            let _ = ack(&mut ctl_tx, index, false).await;
            return Err(fail(conn, &not_verified(&entry.path)));
        }
        match mark_of_the_web(part) {
            Err(e) if streams_unsupported(&e) => {}
            r => r.map_err(|e| fail(conn, &format!("Zone.Identifier: {e}")))?,
        }
        let rel = &rels[index];
        let (part, fin_dir, target, done_path) = (
            part.clone(),
            dest.to_path_buf(),
            dest.join(rel),
            dones[index].clone(),
        );
        let rel_parent = rel.parent().map(Path::to_path_buf).unwrap_or_default();
        let fin = tokio::task::spawn_blocking(move || -> anyhow::Result<PathBuf> {
            // Held here because this task outlives a cancelled receive.
            let _lock = lock;
            create_dirs_within(&fin_dir, &rel_parent)?;
            let fin = publish(&part, &target)?;
            let rel: Vec<_> = fin
                .strip_prefix(&fin_dir)?
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect();
            create_fresh(&done_path)?.write_all(rel.join("/").as_bytes())?;
            Ok(fin)
        })
        .await?
        .map_err(|e| fail(conn, &format!("{e:#}")))?;
        ack(&mut ctl_tx, index, true).await?;
        finals.push(fin);
    }
    let _ = ctl_tx.finish();
    for d in &dones {
        let _ = tokio::fs::remove_file(d).await;
    }
    let _ = tokio::fs::remove_dir(&staging).await;
    Ok(finals)
}

async fn check_space(
    conn: &quinn::Connection,
    dest: &Path,
    resume: &[Resume],
    entries: &[Entry],
) -> anyhow::Result<()> {
    let pending: Vec<(u64, u64)> = resume
        .iter()
        .zip(entries)
        .filter_map(|(r, e)| match r {
            Resume::Offset(o) => Some((e.size, *o)),
            Resume::Done(_) => None,
        })
        .collect();
    let dir = dest.join(STAGING_DIR);
    let free = tokio::task::spawn_blocking(move || {
        fs4::available_space(&dir).with_context(|| dir.display().to_string())
    })
    .await??;
    let fits = space_needed(&pending, true) <= free
        || space_needed(&pending, false) <= free
            && can_link(dest).await.map_err(|e| fail(conn, &e))?;
    if !fits {
        return Err(fail(conn, NO_SPACE));
    }
    Ok(())
}

/// Writes the rest of a `size`-byte file from `streams` into `part`, starting at `offset`.
async fn receive_part(
    conn: &quinn::Connection,
    streams: &mut [quinn::RecvStream],
    part: &Path,
    offset: u64,
    size: u64,
    mut received: impl FnMut(u64),
) -> anyhow::Result<()> {
    let mut f = if offset == 0 {
        tokio::fs::File::from_std(create_fresh(part)?)
    } else {
        let mut f = tokio::fs::OpenOptions::new().write(true).open(part).await?;
        f.seek(SeekFrom::Start(offset)).await?;
        f
    };
    let mut left = size - offset;
    for block in 0.. {
        if left == 0 {
            break;
        }
        let lane = block % streams.len();
        let mut want = CHUNK.min(usize::try_from(left).unwrap_or(usize::MAX));
        while want > 0 {
            let Some(chunk) = streams[lane].read_chunk(want).await? else {
                return Err(fail(conn, BAD_DATA));
            };
            f.write_all(&chunk).await?;
            want -= chunk.len();
            left -= chunk.len() as u64;
            received(chunk.len() as u64);
        }
    }
    f.flush().await?;
    drop(f);
    for s in streams {
        if s.read_chunk(1).await?.is_some() {
            return Err(fail(conn, BAD_DATA));
        }
    }
    Ok(())
}

struct EntryLock {
    path: PathBuf,
    file: Option<std::fs::File>,
}

impl Drop for EntryLock {
    fn drop(&mut self) {
        // Windows cannot delete the file while our handle, opened without delete sharing, is open;
        // elsewhere unlinking first keeps the path locked until it is gone.
        #[cfg(windows)]
        drop(self.file.take());
        let _ = std::fs::remove_file(&self.path);
        drop(self.file.take());
    }
}

/// Whether files staged under `dest` can be published by hard link.
async fn can_link(dest: &Path) -> Result<bool, String> {
    let lock = lock_staged(dest, "probe").await?;
    let staging = dest.join(STAGING_DIR);
    tokio::task::spawn_blocking(move || {
        // Held here because this task outlives a cancelled receive.
        let _lock = lock;
        links_work(&staging)
    })
    .await
    .map_err(|e| e.to_string())
}

/// Locks an entry of `dest`. Another client's cleanup may remove the empty staging directory or
/// hold the new lock for a moment, so every failure is retried briefly.
async fn lock_staged(dest: &Path, key: &str) -> Result<EntryLock, String> {
    let mut tries = 0;
    loop {
        let (dest, name) = (dest.to_path_buf(), format!("{key}.lock"));
        let r = tokio::task::spawn_blocking(move || {
            let staging = staging_dir(&dest).map_err(|e| format!("{e:#}"))?;
            lock_entry(&staging.join(name))
        })
        .await
        .map_err(|e| e.to_string())?;
        tries += 1;
        if r.is_ok() || tries == 10 {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn lock_entry(path: &Path) -> Result<EntryLock, String> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(false);
    // Without delete sharing an open lock file cannot be unlinked, so a lock always guards its path.
    #[cfg(windows)]
    std::os::windows::fs::OpenOptionsExt::share_mode(&mut opts, 0x1 | 0x2);
    let f = opts
        .open(path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    match f.try_lock() {
        // The holder unlinks the lock file on release, so a lock on a file no longer at `path` is stale.
        Ok(()) if !still_at(&f, path) => Err(BUSY.into()),
        Ok(()) => Ok(EntryLock {
            path: path.to_path_buf(),
            file: Some(f),
        }),
        Err(std::fs::TryLockError::WouldBlock) => Err(BUSY.into()),
        Err(std::fs::TryLockError::Error(e)) => Err(format!("{}: {e}", path.display())),
    }
}

#[cfg(unix)]
fn still_at(f: &std::fs::File, path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let (Ok(a), Ok(b)) = (f.metadata(), std::fs::symlink_metadata(path)) else {
        return false;
    };
    a.dev() == b.dev() && a.ino() == b.ino()
}

#[cfg(windows)]
fn still_at(_: &std::fs::File, _: &Path) -> bool {
    true
}

/// Deletes the resume data under `dest` that no running receive holds.
pub fn clear_staging(dest: &Path) {
    let staging = dest.join(STAGING_DIR);
    if !std::fs::symlink_metadata(&staging).is_ok_and(|m| m.is_dir()) {
        return;
    }
    let Ok(dir) = std::fs::read_dir(&staging) else {
        return;
    };
    let keys: std::collections::BTreeSet<String> = dir
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let (key, ext) = name.split_once('.')?;
            matches!(ext, "part" | "done" | "lock").then(|| key.to_string())
        })
        .collect();
    for key in keys {
        if let Ok(_lock) = lock_entry(&staging.join(format!("{key}.lock"))) {
            for ext in ["part", "done"] {
                let _ = std::fs::remove_file(staging.join(format!("{key}.{ext}")));
            }
        }
    }
    let _ = std::fs::remove_dir(&staging);
}

async fn ack(tx: &mut quinn::SendStream, index: usize, ok: bool) -> anyhow::Result<()> {
    write_big(
        tx,
        &Ctrl::Ack {
            index: index as u32,
            ok,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_held_lock_always_guards_its_path() {
        let dir = std::env::temp_dir().join(format!("p2ps-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("k.lock");
        let held = lock_entry(&p).unwrap();
        let f = held.file.as_ref().unwrap();
        assert!(still_at(f, &p));
        #[cfg(unix)]
        {
            std::fs::remove_file(&p).unwrap();
            assert!(!still_at(f, &p));
            std::fs::File::create(&p).unwrap();
            assert!(!still_at(f, &p));
        }
        #[cfg(windows)]
        assert!(std::fs::remove_file(&p).is_err());
        drop(held);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn locking_survives_concurrent_cleanup() {
        let dest = std::env::temp_dir().join(format!("p2ps-race-{}", std::process::id()));
        std::fs::create_dir_all(&dest).unwrap();
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let cleaner = {
            let (dest, stop) = (dest.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    clear_staging(&dest);
                    let _ = staging_dir(&dest);
                    std::thread::sleep(Duration::from_micros(100));
                }
            })
        };
        let mut failed = Vec::new();
        for _ in 0..2000 {
            if let Err(e) = lock_staged(&dest, "k").await {
                failed.push(e);
            }
            if can_link(&dest).await != Ok(true) {
                failed.push("probe".into());
            }
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        cleaner.join().unwrap();
        let held = lock_staged(&dest, "k").await.unwrap();
        assert_eq!(lock_staged(&dest, "k").await.err().as_deref(), Some(BUSY));
        drop(held);
        std::fs::remove_dir_all(&dest).unwrap();
        assert!(failed.is_empty(), "{}: {:?}", failed.len(), failed.first());
    }

    #[test]
    fn copies_need_room_for_the_file_being_published() {
        assert_eq!(space_needed(&[], true), 0);
        assert_eq!(space_needed(&[(10, 0), (3, 1)], false), 12);
        assert_eq!(space_needed(&[(10, 0), (3, 1)], true), 20);
        assert_eq!(space_needed(&[(3, 0), (10, 0)], true), 23);
        assert_eq!(space_needed(&[(10, 10)], false), 0);
        assert_eq!(space_needed(&[(10, 10)], true), 10);
    }

    #[test]
    fn partial_file_is_resumed_only_under_its_lock() {
        let dir = std::env::temp_dir().join(format!("p2ps-resume-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (part, done) = (dir.join("k.part"), dir.join("k.done"));
        std::fs::write(&part, b"hel").unwrap();
        let entry = Entry {
            path: "a".into(),
            size: 5,
            hash: [0; 32],
        };
        let offset = |locked| match resume_state(&dir, &part, &done, &entry, locked) {
            Resume::Offset(o) => o,
            Resume::Done(p) => panic!("{p:?}"),
        };
        assert_eq!(offset(true), 3);
        assert_eq!(offset(false), 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn clear_staging_spares_entries_in_use() {
        let dest = std::env::temp_dir().join(format!("p2ps-clear-{}", std::process::id()));
        let staging = dest.join(STAGING_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        for f in ["a.part", "a.done", "b.part", "other.txt"] {
            std::fs::write(staging.join(f), b"x").unwrap();
        }
        let held = lock_entry(&staging.join("b.lock")).unwrap();
        clear_staging(&dest);
        let left: std::collections::BTreeSet<_> = std::fs::read_dir(&staging)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(
            left,
            ["b.lock", "b.part", "other.txt"].map(String::from).into()
        );
        drop(held);
        std::fs::remove_file(staging.join("other.txt")).unwrap();
        clear_staging(&dest);
        assert!(!staging.exists());
        std::fs::remove_dir_all(&dest).unwrap();
    }

    fn entries(n: usize, path_len: usize) -> Vec<Entry> {
        (0..n)
            .map(|i| Entry {
                path: format!("{i:05}{}", "p".repeat(path_len - 5)),
                size: 0,
                hash: [0; 32],
            })
            .collect()
    }

    #[test]
    fn completion_record_must_stay_inside_dest() {
        let base = std::env::temp_dir().join(format!("p2ps-rec-{}", std::process::id()));
        let dest = base.join("dest");
        std::fs::create_dir_all(dest.join("d")).unwrap();
        std::fs::write(base.join("outside"), b"x").unwrap();
        let rec = dest.join("r.done");
        for bad in ["../outside", "/etc/passwd", "d/../../outside", ""] {
            std::fs::write(&rec, bad).unwrap();
            assert_eq!(read_record(&dest, &rec), None, "{bad}");
        }
        std::fs::write(&rec, "d/a.txt").unwrap();
        assert_eq!(read_record(&dest, &rec), Some(dest.join("d").join("a.txt")));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&base, dest.join("link")).unwrap();
            std::fs::write(&rec, "link/outside").unwrap();
            assert_eq!(read_record(&dest, &rec), None);
            let other = dest.join("other.done");
            std::fs::write(&other, "d/a.txt").unwrap();
            std::fs::remove_file(&rec).unwrap();
            std::os::unix::fs::symlink(&other, &rec).unwrap();
            assert_eq!(read_record(&dest, &rec), None);
        }
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn manifest_fits_uses_actual_encoding() {
        assert!(manifest_fits(&entries(5000, 170)));
        assert!(!manifest_fits(&entries(5000, 200)));
    }

    #[test]
    fn entry_lock_is_exclusive() {
        let p = std::env::temp_dir().join(format!("p2ps-lock-{}.lock", std::process::id()));
        let held = lock_entry(&p).unwrap();
        assert_eq!(lock_entry(&p).err().as_deref(), Some(BUSY));
        drop(held);
        assert!(!p.exists());
        assert!(lock_entry(&p).is_ok());
    }
}
