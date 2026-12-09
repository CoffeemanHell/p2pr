use std::{
    ffi::OsString,
    io::SeekFrom,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, bail};
use p2ps_proto::{read_big, write_big};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::{
    manifest::{Entry, hash_file},
    paths::{mark_of_the_web, unique_path, validate_manifest},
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
const CHUNK: usize = 1 << 20;
const HEADER: usize = 12;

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
        let mut s = conn.open_uni().await?;
        let mut head = (i as u32).to_be_bytes().to_vec();
        head.extend_from_slice(&offset.to_be_bytes());
        s.write_all(&head).await?;
        let mut f = tokio::fs::File::open(src)
            .await
            .with_context(|| src.display().to_string())?;
        f.seek(SeekFrom::Start(offset)).await?;
        let mut left = entry.size - offset;
        while left > 0 {
            let want = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
            let n = f.read(&mut buf[..want]).await?;
            if n == 0 {
                bail!("Dosya okunamadı: {}", src.display());
            }
            s.write_all(&buf[..n]).await?;
            left -= n as u64;
            done += n as u64;
            progress(Progress { done, total });
        }
        s.finish()?;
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

fn with_suffix(p: &Path, suffix: &str) -> PathBuf {
    let mut s = OsString::from(p.as_os_str());
    s.push(suffix);
    PathBuf::from(s)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn resume_offset(part: &Path, meta: &Path, entry: &Entry) -> u64 {
    let meta_ok = std::fs::read_to_string(meta).is_ok_and(|m| m.trim() == hex(&entry.hash));
    match std::fs::metadata(part) {
        Ok(m) if meta_ok && m.len() <= entry.size => m.len(),
        _ => 0,
    }
}

pub async fn recv_files(
    conn: &quinn::Connection,
    dest: &Path,
    progress: impl Fn(Progress),
) -> anyhow::Result<Vec<PathBuf>> {
    let r = recv_inner(conn, dest, progress)
        .await
        .map_err(|e| explain(conn, e));
    if r.is_ok() {
        let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
    }
    r
}

async fn recv_inner(
    conn: &quinn::Connection,
    dest: &Path,
    progress: impl Fn(Progress),
) -> anyhow::Result<Vec<PathBuf>> {
    let (mut ctl_tx, mut ctl_rx) = conn.accept_bi().await?;
    let entries = match read_big(&mut ctl_rx).await {
        Ok(Ctrl::Manifest(e)) => e,
        _ => return Err(fail(conn, BAD_DATA)),
    };
    let Ok((rels, total)) = validate_manifest(&entries) else {
        return Err(fail(conn, BAD_DATA));
    };
    let targets: Vec<PathBuf> = rels.iter().map(|r| dest.join(r)).collect();
    let parts: Vec<PathBuf> = targets
        .iter()
        .map(|t| with_suffix(t, ".p2ps-part"))
        .collect();
    let metas: Vec<PathBuf> = targets
        .iter()
        .map(|t| with_suffix(t, ".p2ps-meta"))
        .collect();
    let offsets: Vec<u64> = entries
        .iter()
        .enumerate()
        .map(|(i, e)| resume_offset(&parts[i], &metas[i], e))
        .collect();
    let mut done: u64 = offsets.iter().sum();
    let free = fs4::available_space(dest).with_context(|| dest.display().to_string())?;
    if total - done > free {
        return Err(fail(conn, NO_SPACE));
    }
    write_big(&mut ctl_tx, &Ctrl::Offsets(offsets.clone())).await?;
    progress(Progress { done, total });
    let mut finals: Vec<Option<PathBuf>> = vec![None; entries.len()];
    for _ in 0..entries.len() {
        let mut s = conn.accept_uni().await?;
        let mut head = [0u8; HEADER];
        s.read_exact(&mut head)
            .await
            .map_err(|_| fail(conn, BAD_DATA))?;
        let index = u32::from_be_bytes(head[..4].try_into().expect("4 bytes")) as usize;
        let offset = u64::from_be_bytes(head[4..].try_into().expect("8 bytes"));
        if index >= entries.len() || finals[index].is_some() || offset != offsets[index] {
            return Err(fail(conn, BAD_DATA));
        }
        let entry = &entries[index];
        let (part, meta) = (&parts[index], &metas[index]);
        if let Some(parent) = part.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut f = if offset == 0 {
            tokio::fs::write(meta, hex(&entry.hash)).await?;
            tokio::fs::File::create(part).await?
        } else {
            let mut f = tokio::fs::OpenOptions::new().write(true).open(part).await?;
            f.seek(SeekFrom::Start(offset)).await?;
            f
        };
        let mut left = entry.size - offset;
        while let Some(chunk) = s.read_chunk(CHUNK, true).await? {
            if chunk.bytes.len() as u64 > left {
                return Err(fail(conn, BAD_DATA));
            }
            f.write_all(&chunk.bytes).await?;
            left -= chunk.bytes.len() as u64;
            done += chunk.bytes.len() as u64;
            progress(Progress { done, total });
        }
        f.flush().await?;
        drop(f);
        if left > 0 {
            return Err(fail(conn, BAD_DATA));
        }
        let p = part.clone();
        let (hash, _) = tokio::task::spawn_blocking(move || hash_file(&p, |_| {})).await??;
        if blake3::Hash::from(hash) != blake3::Hash::from(entry.hash) {
            let _ = tokio::fs::remove_file(part).await;
            let _ = tokio::fs::remove_file(meta).await;
            let _ = write_big(
                &mut ctl_tx,
                &Ctrl::Ack {
                    index: index as u32,
                    ok: false,
                },
            )
            .await;
            return Err(fail(conn, &not_verified(&entry.path)));
        }
        let target = unique_path(&targets[index]);
        tokio::fs::rename(part, &target).await?;
        let _ = tokio::fs::remove_file(meta).await;
        mark_of_the_web(&target)?;
        write_big(
            &mut ctl_tx,
            &Ctrl::Ack {
                index: index as u32,
                ok: true,
            },
        )
        .await?;
        finals[index] = Some(target);
    }
    let _ = ctl_tx.finish();
    Ok(finals.into_iter().flatten().collect())
}
