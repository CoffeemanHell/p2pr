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
    let tmp = path.with_extension("tmp");
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    let mut f = opts.open(&tmp)?;
    f.write_all(&postcard::to_stdvec(s)?)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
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
}
