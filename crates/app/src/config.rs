use std::{
    io::Write,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

const RMEM_WANTED: u64 = 7_340_032;

#[derive(Serialize, Deserialize, Default, Debug, Clone, PartialEq)]
pub struct Settings {
    pub invite: Option<String>,
    pub download_dir: Option<PathBuf>,
}

fn settings_path() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "", "p2ps").map(|d| d.config_dir().join("settings.bin"))
}

pub fn load() -> Settings {
    settings_path().map(|p| load_from(&p)).unwrap_or_default()
}

pub fn save(s: &Settings) -> anyhow::Result<()> {
    let p = settings_path().ok_or_else(|| anyhow::anyhow!("no config directory"))?;
    save_to(&p, s)
}

pub fn load_from(path: &Path) -> Settings {
    std::fs::read(path)
        .ok()
        .and_then(|b| postcard::from_bytes(&b).ok())
        .unwrap_or_default()
}

pub fn save_to(path: &Path, s: &Settings) -> anyhow::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let (tmp, mut f) = (0u32..)
        .map(|n| path.with_extension(format!("tmp.{}.{n}", std::process::id())))
        .find_map(|tmp| {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
            match opts.open(&tmp) {
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                r => Some(r.map(|f| (tmp, f))),
            }
        })
        .expect("unbounded search")?;
    let written = f
        .write_all(&postcard::to_stdvec(s)?)
        .and_then(|()| f.sync_all())
        .and_then(|()| std::fs::rename(&tmp, path));
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    Ok(written?)
}

pub fn rmem_hint() -> Option<&'static str> {
    let v: u64 = std::fs::read_to_string("/proc/sys/net/core/rmem_max")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (v < RMEM_WANTED).then_some(
        "Hız sınırlı olabilir: sudo sysctl -w net.core.rmem_max=7340032 net.core.wmem_max=7340032",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_roundtrip_and_corrupt_file() {
        let d = std::env::temp_dir().join(format!("p2ps-cfg-{}", std::process::id()));
        let p = d.join("sub").join("settings.bin");
        assert_eq!(load_from(&p), Settings::default());
        let s = Settings {
            invite: Some("p2ps1:ABC".into()),
            download_dir: Some(PathBuf::from("/tmp/İndir")),
        };
        save_to(&p, &s).unwrap();
        assert_eq!(load_from(&p), s);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&p).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        std::fs::write(&p, [0xff, 0xff, 0xff, 0x01, 0x02]).unwrap();
        assert_eq!(load_from(&p), Settings::default());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn concurrent_saves_never_publish_partial_files() {
        let d = std::env::temp_dir().join(format!("p2ps-cfg2-{}", std::process::id()));
        let p = d.join("settings.bin");
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let p = p.clone();
                std::thread::spawn(move || {
                    let s = Settings {
                        invite: Some(format!("p2ps1:{i}")),
                        download_dir: None,
                    };
                    for _ in 0..50 {
                        save_to(&p, &s).unwrap();
                    }
                })
            })
            .collect();
        handles.into_iter().for_each(|h| h.join().unwrap());
        assert!(load_from(&p).invite.is_some());
        assert_eq!(std::fs::read_dir(&d).unwrap().count(), 1);
        std::fs::remove_dir_all(&d).unwrap();
    }
}
