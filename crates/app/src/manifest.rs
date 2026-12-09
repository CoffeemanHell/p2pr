use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};

use crate::paths::{sanitize, validate_manifest};

const CANCELLED: &str = "İptal edildi.";
const TOO_BIG: &str = "Dosya listesi çok büyük: daha az dosya veya daha kısa adlar seçin.";

pub const MAX_ENTRIES: usize = 10_000;
const HASH_CHUNK: usize = 16 << 20;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Entry {
    pub path: String,
    pub size: u64,
    pub hash: [u8; 32],
}

pub fn build_manifest(
    inputs: &[PathBuf],
    cancel: &AtomicBool,
    progress: impl Fn(u64, u64),
) -> anyhow::Result<(Vec<Entry>, Vec<PathBuf>)> {
    let mut found = Vec::new();
    for input in inputs {
        if cancel.load(Ordering::Relaxed) {
            bail!(CANCELLED);
        }
        let name = input
            .file_name()
            .and_then(|n| n.to_str())
            .with_context(|| format!("Gönderilemeyen dosya adı: {}", input.display()))?;
        collect(input, name.to_string(), &mut found)?;
    }
    if found.is_empty() {
        bail!("Gönderilecek dosya yok.");
    }
    for (rel, _, _) in &found {
        if sanitize(rel).is_none() {
            bail!("Gönderilemeyen dosya adı: {rel}");
        }
    }
    let bound: Vec<Entry> = found
        .iter()
        .map(|(rel, _, _)| Entry {
            path: rel.clone(),
            size: 0,
            hash: [0; 32],
        })
        .collect();
    // Smallest possible encoding, so a hopeless batch fails before hashing.
    if !crate::transfer::manifest_fits(&bound) {
        bail!(TOO_BIG);
    }
    let total = found.iter().map(|(_, _, size)| size).sum();
    let mut done = 0;
    let mut entries = Vec::with_capacity(found.len());
    let mut sources = Vec::with_capacity(found.len());
    for (rel, path, _) in found {
        let (hash, size) = hash_file(&path, cancel, |n| {
            done += n;
            progress(done, total);
        })?;
        entries.push(Entry {
            path: rel,
            size,
            hash,
        });
        sources.push(path);
    }
    if !crate::transfer::manifest_fits(&entries) {
        bail!(TOO_BIG);
    }
    validate_manifest(&entries).map_err(|e| anyhow::anyhow!("Dosya listesi gönderilemez: {e}"))?;
    Ok((entries, sources))
}

fn collect(path: &Path, rel: String, out: &mut Vec<(String, PathBuf, u64)>) -> anyhow::Result<()> {
    let meta = fs::symlink_metadata(path).with_context(|| path.display().to_string())?;
    if meta.is_file() {
        out.push((rel, path.to_path_buf(), meta.len()));
    } else if meta.is_dir() {
        let mut children: Vec<_> = fs::read_dir(path)?.collect::<Result<_, _>>()?;
        children.sort_by_key(|e| e.file_name());
        for child in children {
            let name = child.file_name();
            let name = name
                .to_str()
                .with_context(|| format!("Gönderilemeyen dosya adı: {}", child.path().display()))?;
            collect(&child.path(), format!("{rel}/{name}"), out)?;
        }
    }
    if out.len() > MAX_ENTRIES {
        bail!("En fazla {MAX_ENTRIES} dosya gönderilebilir.");
    }
    Ok(())
}

pub(crate) fn hash_file(
    path: &Path,
    cancel: &AtomicBool,
    mut progress: impl FnMut(u64),
) -> anyhow::Result<([u8; 32], u64)> {
    let mut f = fs::File::open(path).with_context(|| path.display().to_string())?;
    let mut h = blake3::Hasher::new();
    let mut buf = vec![0u8; HASH_CHUNK];
    let mut size = 0u64;
    loop {
        if cancel.load(Ordering::Relaxed) {
            bail!(CANCELLED);
        }
        let mut filled = 0;
        while filled < buf.len() {
            match f.read(&mut buf[filled..])? {
                0 => break,
                n => filled += n,
            }
        }
        if filled == 0 {
            break;
        }
        h.update_rayon(&buf[..filled]);
        size += filled as u64;
        progress(filled as u64);
    }
    Ok((*h.finalize().as_bytes(), size))
}
