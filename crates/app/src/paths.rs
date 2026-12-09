use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use crate::manifest::{Entry, MAX_ENTRIES};

const RESERVED: [&str; 6] = ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"];
pub const MAX_PATH_BYTES: usize = 4096;
pub const MAX_DEPTH: usize = 64;
// Leaves room for the " (n)" suffix added on name conflicts.
const MAX_COMPONENT_BYTES: usize = 240;

fn spoofing(c: char) -> bool {
    matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200B}'..='\u{200F}' | '\u{FEFF}')
}

fn reserved(component: &str) -> bool {
    let stem = component
        .split('.')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    if RESERVED.contains(&stem.as_str()) {
        return true;
    }
    let Some(n) = stem
        .strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"))
    else {
        return false;
    };
    let mut chars = n.chars();
    matches!(
        (chars.next(), chars.next()),
        (Some('0'..='9' | '\u{B9}' | '\u{B2}' | '\u{B3}'), None)
    )
}

fn valid_component(c: &str) -> bool {
    !c.is_empty()
        && c.len() <= MAX_COMPONENT_BYTES
        && c != "."
        && c != ".."
        && !c.ends_with('.')
        && !c.ends_with(' ')
        && !c
            .chars()
            .any(|ch| r#"\:<>"|?*"#.contains(ch) || ch.is_control() || spoofing(ch))
        && !reserved(c)
}

pub fn sanitize(rel: &str) -> Option<PathBuf> {
    if rel.len() > MAX_PATH_BYTES || rel.split('/').count() > MAX_DEPTH {
        return None;
    }
    let mut out = PathBuf::new();
    for c in rel.split('/') {
        if !valid_component(c) {
            return None;
        }
        out.push(c);
    }
    (!out.as_os_str().is_empty()).then_some(out)
}

pub fn validate_manifest(entries: &[Entry]) -> Result<(Vec<PathBuf>, u64), &'static str> {
    if entries.len() > MAX_ENTRIES {
        return Err("too many entries");
    }
    let mut files = HashSet::new();
    let mut dirs = HashSet::new();
    let mut paths = Vec::with_capacity(entries.len());
    let mut total = 0u64;
    for e in entries {
        paths.push(sanitize(&e.path).ok_or("invalid path")?);
        let lower = e.path.to_lowercase();
        if lower.split('/').next() == Some(crate::transfer::STAGING_DIR) {
            return Err("reserved path");
        }
        if !files.insert(lower.clone()) {
            return Err("duplicate path");
        }
        let mut prefix = lower.as_str();
        while let Some((parent, _)) = prefix.rsplit_once('/') {
            dirs.insert(parent.to_string());
            prefix = parent;
        }
        total = total.checked_add(e.size).ok_or("size overflow")?;
    }
    if files.iter().any(|f| dirs.contains(f)) {
        return Err("file and folder share a path");
    }
    Ok((paths, total))
}

#[cfg(windows)]
pub fn mark_of_the_web(p: &Path) -> std::io::Result<()> {
    std::fs::write(
        format!("{}:Zone.Identifier", p.display()),
        "[ZoneTransfer]\r\nZoneId=3\r\n",
    )
}

#[cfg(not(windows))]
pub fn mark_of_the_web(_p: &Path) -> std::io::Result<()> {
    Ok(())
}

fn taken(p: &Path) -> bool {
    std::fs::symlink_metadata(p).is_ok()
}

pub fn unique_path(p: &Path) -> PathBuf {
    if !taken(p) {
        return p.to_path_buf();
    }
    let stem = p
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    let ext = p
        .extension()
        .map(|e| format!(".{}", e.to_string_lossy()))
        .unwrap_or_default();
    (1u64..)
        .map(|n| p.with_file_name(format!("{stem} ({n}){ext}")))
        .find(|c| !taken(c))
        .expect("unbounded search")
}

/// Creates `rel` under `base`, refusing any existing component that is not a real directory.
pub fn create_dirs_within(base: &Path, rel: &Path) -> std::io::Result<()> {
    let mut cur = base.to_path_buf();
    for c in rel.components() {
        cur.push(c);
        match std::fs::symlink_metadata(&cur) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => {
                return Err(std::io::Error::other(format!(
                    "not a directory: {}",
                    cur.display()
                )));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => match std::fs::create_dir(&cur) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    if !std::fs::symlink_metadata(&cur)?.is_dir() {
                        return Err(std::io::Error::other(format!(
                            "not a directory: {}",
                            cur.display()
                        )));
                    }
                }
                Err(e) => return Err(e),
            },
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Moves `from` to a free name derived from `target` without replacing an existing file.
pub fn publish(from: &Path, target: &Path) -> std::io::Result<PathBuf> {
    loop {
        let cand = unique_path(target);
        let placed = match place(from, &cand) {
            Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                let (tmp, mut out) = create_temp(&cand)?;
                let r = std::io::copy(&mut std::fs::File::open(from)?, &mut out)
                    .and_then(|_| place(&tmp, &cand));
                let _ = std::fs::remove_file(&tmp);
                r
            }
            r => r,
        };
        match placed {
            Ok(()) => {
                let _ = std::fs::remove_file(from);
                return Ok(cand);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Makes `src` visible at `dst`, failing with `AlreadyExists` instead of replacing `dst`.
fn place(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::io::ErrorKind::{AlreadyExists, CrossesDevices};
    match std::fs::hard_link(src, dst) {
        Ok(()) => Ok(()),
        Err(e) if matches!(e.kind(), AlreadyExists | CrossesDevices) => Err(e),
        // shortcut: without hard links (FAT, exFAT) reserve-then-rename stays racy against local processes.
        Err(_) => {
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(dst)?;
            std::fs::rename(src, dst).inspect_err(|_| {
                let _ = std::fs::remove_file(dst);
            })
        }
    }
}

/// Creates `p` as a new regular file, removing whatever entry (a symlink included) was there.
/// Creates a new hidden file next to `near`, never touching an existing one.
fn create_temp(near: &Path) -> std::io::Result<(PathBuf, std::fs::File)> {
    let name = near.file_name().unwrap_or_default().to_string_lossy();
    for n in 0u32.. {
        let tmp = near.with_file_name(format!(".{name}.{}.{n}.p2ps-tmp", std::process::id()));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
        {
            Ok(f) => return Ok((tmp, f)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

pub fn create_fresh(p: &Path) -> std::io::Result<std::fs::File> {
    match std::fs::remove_file(p) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    opts.open(p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temp_file_never_replaces_existing() {
        let dir = std::env::temp_dir().join(format!("p2ps-tmp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("a.txt");
        let taken = dir.join(format!(".a.txt.{}.0.p2ps-tmp", std::process::id()));
        std::fs::write(&taken, b"keep").unwrap();
        let (tmp, _f) = create_temp(&target).unwrap();
        assert_ne!(tmp, taken);
        assert_eq!(std::fs::read(&taken).unwrap(), b"keep");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn e(p: &str) -> Entry {
        Entry {
            path: p.into(),
            size: 1,
            hash: [0; 32],
        }
    }

    #[test]
    fn sanitize_rejects_escapes() {
        for bad in [
            "../x",
            "/etc/passwd",
            "a/../../b",
            "C:/x",
            "a\\b",
            "CON",
            "nul.txt",
            "a/LPT1",
            "x.",
            "x ",
            "a\u{0}b",
            "",
            "a//b",
            "./a",
            "report?.txt",
            "a<b",
            "a|b",
            "a*b",
            "a\"b",
            "COM0",
            "lpt\u{B9}.txt",
            "CONIN$",
        ] {
            assert!(sanitize(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn sanitize_rejects_spoofing_chars() {
        for bad in [
            "foto\u{202E}gpj.exe",
            "a\u{2066}b",
            "a\u{200B}b",
            "\u{FEFF}x",
        ] {
            assert!(sanitize(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn unicode_names_preserved() {
        assert_eq!(
            sanitize("İndirilenler/şarkı ğü.flac").unwrap(),
            PathBuf::from("İndirilenler").join("şarkı ğü.flac")
        );
        assert!(sanitize("console.txt").is_some());
        assert!(sanitize(".gizli").is_some());
    }

    #[test]
    fn manifest_collisions_rejected() {
        assert!(validate_manifest(&[e("a.txt"), e("A.txt")]).is_err());
        assert!(validate_manifest(&[e("x"), e("x/y")]).is_err());
        assert!(validate_manifest(&[e("X"), e("x/y")]).is_err());
        assert!(validate_manifest(&[e("x/y"), e("x")]).is_err());
        assert!(validate_manifest(&[e("x/a"), e("x/b")]).is_ok());
        assert!(validate_manifest(&[e("../a")]).is_err());
        assert!(validate_manifest(&[e(".P2PS/x")]).is_err());
    }

    #[test]
    fn manifest_size_overflow_rejected() {
        let big = Entry {
            path: "a".into(),
            size: u64::MAX,
            hash: [0; 32],
        };
        assert!(validate_manifest(&[big, e("b")]).is_err());
        let (paths, total) = validate_manifest(&[e("a"), e("d/b")]).unwrap();
        assert_eq!((paths.len(), total), (2, 2));
    }

    #[test]
    fn long_or_deep_paths_rejected() {
        let deep = vec!["a"; MAX_DEPTH + 1].join("/");
        assert!(sanitize(&deep).is_none());
        assert!(sanitize(&vec!["a"; MAX_DEPTH].join("/")).is_some());
        let long = vec!["b".repeat(200); 21].join("/");
        assert!(long.len() > MAX_PATH_BYTES && sanitize(&long).is_none());
        assert!(sanitize(&"c".repeat(MAX_COMPONENT_BYTES + 1)).is_none());
        let huge = vec!["a"; 500_000].join("/");
        assert!(validate_manifest(&[e(&huge)]).is_err());
    }

    #[test]
    fn manifest_entry_cap() {
        let many: Vec<Entry> = (0..10_001).map(|i| e(&format!("f{i}"))).collect();
        assert!(validate_manifest(&many).is_err());
    }

    #[test]
    fn unique_path_never_overwrites() {
        let d = std::env::temp_dir().join(format!("p2ps-up-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let p = d.join("a.txt");
        assert_eq!(unique_path(&p), p);
        std::fs::write(&p, "x").unwrap();
        assert_eq!(unique_path(&p), d.join("a (1).txt"));
        std::fs::write(d.join("a (1).txt"), "x").unwrap();
        assert_eq!(unique_path(&p), d.join("a (2).txt"));
        std::fs::create_dir_all(d.join("klasör")).unwrap();
        assert_eq!(unique_path(&d.join("klasör")), d.join("klasör (1)"));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn publish_picks_free_name() {
        let d = std::env::temp_dir().join(format!("p2ps-pub-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let (src, dst) = (d.join("src"), d.join("a.txt"));
        std::fs::write(&dst, "old").unwrap();
        std::fs::write(&src, "new").unwrap();
        let got = publish(&src, &dst).unwrap();
        assert_eq!(got, d.join("a (1).txt"));
        assert_eq!(std::fs::read_to_string(&dst).unwrap(), "old");
        assert_eq!(std::fs::read_to_string(&got).unwrap(), "new");
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn publish_failure_leaves_no_reservation() {
        let d = std::env::temp_dir().join(format!("p2ps-pubf-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        assert!(publish(&d.join("missing"), &d.join("a.txt")).is_err());
        assert!(!d.join("a.txt").exists());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn create_fresh_does_not_follow_symlink() {
        let d = std::env::temp_dir().join(format!("p2ps-fresh-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("victim"), b"keep").unwrap();
        std::os::unix::fs::symlink(d.join("victim"), d.join("x.part")).unwrap();
        create_fresh(&d.join("x.part")).unwrap();
        assert_eq!(std::fs::read(d.join("victim")).unwrap(), b"keep");
        assert!(
            std::fs::symlink_metadata(d.join("x.part"))
                .unwrap()
                .is_file()
        );
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn dirs_refuse_symlinked_parent() {
        let d = std::env::temp_dir().join(format!("p2ps-sym-{}", std::process::id()));
        let outside = d.join("outside");
        let base = d.join("base");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::create_dir_all(&base).unwrap();
        std::os::unix::fs::symlink(&outside, base.join("link")).unwrap();
        assert!(create_dirs_within(&base, Path::new("link/x")).is_err());
        assert!(!outside.join("x").exists());
        create_dirs_within(&base, Path::new("ok/x")).unwrap();
        assert!(base.join("ok/x").is_dir());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn motw_written() {
        let p = std::env::temp_dir().join(format!("p2ps-motw-{}.txt", std::process::id()));
        std::fs::write(&p, "x").unwrap();
        mark_of_the_web(&p).unwrap();
        let ads = std::fs::read_to_string(format!("{}:Zone.Identifier", p.display())).unwrap();
        assert!(ads.contains("ZoneId=3"));
        std::fs::remove_file(&p).unwrap();
    }
}
