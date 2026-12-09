use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use crate::manifest::{Entry, MAX_ENTRIES};

const RESERVED: [&str; 4] = ["CON", "PRN", "AUX", "NUL"];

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
    let b = stem.as_bytes();
    b.len() == 4
        && (stem.starts_with("COM") || stem.starts_with("LPT"))
        && (b'1'..=b'9').contains(&b[3])
}

fn valid_component(c: &str) -> bool {
    !c.is_empty()
        && c.len() <= 255
        && c != "."
        && c != ".."
        && !c.ends_with('.')
        && !c.ends_with(' ')
        && !c
            .chars()
            .any(|ch| ch == '\\' || ch == ':' || ch.is_control() || spoofing(ch))
        && !reserved(c)
}

pub fn sanitize(rel: &str) -> Option<PathBuf> {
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

pub fn unique_path(p: &Path) -> PathBuf {
    if !p.exists() {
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
        .find(|c| !c.exists())
        .expect("unbounded search")
}

#[cfg(test)]
mod tests {
    use super::*;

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
