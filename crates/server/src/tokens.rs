use std::{collections::HashMap, fs, io::Write, path::Path};

use anyhow::{Context, bail};
use ring::rand::{SecureRandom, SystemRandom};

#[derive(Default)]
pub struct TokenStore {
    by_hash: HashMap<[u8; 32], String>,
}

impl TokenStore {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = match fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e).with_context(|| path.display().to_string()),
        };
        let mut by_hash = HashMap::new();
        for (n, line) in text
            .lines()
            .enumerate()
            .filter(|(_, l)| !l.trim().is_empty())
        {
            let (name, hash) =
                parse_line(line).with_context(|| format!("{}:{}", path.display(), n + 1))?;
            by_hash.insert(hash, name.to_string());
        }
        Ok(Self { by_hash })
    }

    pub fn lookup(&self, token: &[u8; 32]) -> Option<&str> {
        self.by_hash
            .get(blake3::hash(token).as_bytes())
            .map(String::as_str)
    }

    pub fn contains(&self, digest: &[u8; 32]) -> bool {
        self.by_hash.contains_key(digest)
    }

    pub fn names(&self) -> Vec<String> {
        let mut v: Vec<_> = self.by_hash.values().cloned().collect();
        v.sort();
        v
    }
}

fn parse_line(line: &str) -> anyhow::Result<(&str, [u8; 32])> {
    let mut it = line.split_whitespace();
    let (Some(name), Some(hash), None) = (it.next(), it.next(), it.next()) else {
        bail!("expected: name hash");
    };
    if !valid_name(name) {
        bail!("invalid name");
    }
    let hash = from_hex(hash).context("invalid hash")?;
    Ok((name, hash))
}

pub fn valid_name(name: &str) -> bool {
    (1..=32).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

pub fn to_hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn from_hex(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 || !s.is_ascii() {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

/// Holds an exclusive lock on `<path>.lock` until dropped.
pub fn lock_file(path: &Path) -> anyhow::Result<fs::File> {
    let f = open_lock(path)?;
    f.lock()
        .with_context(|| format!("{}.lock", path.display()))?;
    Ok(f)
}

/// Opens `<path>.lock` without locking it.
pub(crate) fn open_lock(path: &Path) -> anyhow::Result<fs::File> {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    let lock = Path::new(&name);
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(false);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    opts.open(lock).with_context(|| lock.display().to_string())
}

pub fn write_private(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    let mut f = opts.open(&tmp).with_context(|| tmp.display().to_string())?;
    f.write_all(data)?;
    f.sync_all()?;
    fs::rename(&tmp, path).with_context(|| path.display().to_string())?;
    Ok(())
}

fn read_or_empty(path: &Path) -> anyhow::Result<String> {
    match fs::read_to_string(path) {
        Ok(t) => Ok(t),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(e).with_context(|| path.display().to_string()),
    }
}

pub fn add_token(path: &Path, name: &str) -> anyhow::Result<[u8; 32]> {
    if !valid_name(name) {
        bail!("invalid name: expected [a-z0-9_-]{{1,32}}");
    }
    let _lock = lock_file(path)?;
    TokenStore::load(path)?;
    let mut text = read_or_empty(path)?;
    if text
        .lines()
        .any(|l| l.split_whitespace().next() == Some(name))
    {
        bail!("name already exists: {name}");
    }
    let mut token = [0u8; 32];
    SystemRandom::new()
        .fill(&mut token)
        .map_err(|_| anyhow::anyhow!("system RNG"))?;
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    text += &format!("{name} {}\n", to_hex(blake3::hash(&token).as_bytes()));
    write_private(path, text.as_bytes())?;
    Ok(token)
}

pub fn revoke_token(path: &Path, name: &str) -> anyhow::Result<bool> {
    let _lock = lock_file(path)?;
    let text = read_or_empty(path)?;
    let kept: Vec<&str> = text
        .lines()
        .filter(|l| l.split_whitespace().next() != Some(name))
        .collect();
    if kept.len() == text.lines().count() {
        return Ok(false);
    }
    let mut out = kept.join("\n");
    if !out.is_empty() {
        out.push('\n');
    }
    write_private(path, out.as_bytes())?;
    Ok(true)
}

#[cfg(test)]
pub(crate) fn tempdir() -> std::path::PathBuf {
    let mut b = [0u8; 8];
    SystemRandom::new().fill(&mut b).unwrap();
    let d = std::env::temp_dir().join(format!("p2ps-test-{}", to_hex(&b)));
    fs::create_dir_all(&d).unwrap();
    d
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_adds_are_all_kept() {
        let p = tempdir().join("tokens");
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let p = p.clone();
                std::thread::spawn(move || add_token(&p, &format!("t{i}")).unwrap())
            })
            .collect();
        let tokens: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let s = TokenStore::load(&p).unwrap();
        assert!(tokens.iter().all(|t| s.lookup(t).is_some()));
    }

    #[test]
    fn add_lookup_revoke() {
        let d = tempdir();
        let p = d.join("tokens");
        let t = add_token(&p, "ali").unwrap();
        let s = TokenStore::load(&p).unwrap();
        assert_eq!(s.lookup(&t), Some("ali"));
        assert_eq!(s.lookup(&[0; 32]), None);
        assert_eq!(s.names(), vec!["ali".to_string()]);
        assert!(!std::fs::read_to_string(&p).unwrap().contains(&to_hex(&t)));
        assert!(add_token(&p, "ali").is_err());
        assert!(revoke_token(&p, "ali").unwrap());
        assert!(!revoke_token(&p, "ali").unwrap());
        assert_eq!(TokenStore::load(&p).unwrap().lookup(&t), None);
    }

    #[cfg(unix)]
    #[test]
    fn tokens_file_is_0600() {
        use std::os::unix::fs::PermissionsExt;
        let p = tempdir().join("tokens");
        add_token(&p, "ali").unwrap();
        assert_eq!(
            std::fs::metadata(&p).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn malformed_line_is_error_not_panic() {
        let p = tempdir().join("tokens");
        std::fs::write(&p, "ali zz\n").unwrap();
        assert!(TokenStore::load(&p).is_err());
        std::fs::write(&p, format!("Ali {}\n", "00".repeat(32))).unwrap();
        assert!(TokenStore::load(&p).is_err());
    }

    #[test]
    fn missing_file_is_empty_store() {
        let p = tempdir().join("tokens");
        assert!(TokenStore::load(&p).unwrap().names().is_empty());
    }

    #[test]
    fn token_name_validated() {
        for bad in ["", "Ali", "a b", "a\nb", "ş", &"a".repeat(33)] {
            assert!(!valid_name(bad), "{bad:?}");
        }
        assert!(valid_name("ali_2-x"));
        let p = tempdir().join("tokens");
        add_token(&p, "ok").unwrap();
        let before = std::fs::read(&p).unwrap();
        assert!(add_token(&p, "a b").is_err());
        assert_eq!(std::fs::read(&p).unwrap(), before);
    }

    #[test]
    fn identity_persists() {
        let d = tempdir();
        let a = crate::cert::load_or_create_identity(&d).unwrap();
        let b = crate::cert::load_or_create_identity(&d).unwrap();
        assert_eq!(a.fp, b.fp);
    }
}
