use std::path::Path;

use p2ps_proto::Identity;

use anyhow::Context;

use crate::tokens::{lock_file, write_private};

pub fn load_or_create_identity(state_dir: &Path) -> anyhow::Result<Identity> {
    let path = state_dir.join("server.pem");
    if let Some(id) = read_identity(&path)? {
        return Ok(id);
    }
    std::fs::create_dir_all(state_dir).with_context(|| state_dir.display().to_string())?;
    let _lock = lock_file(&path)?;
    if let Some(id) = read_identity(&path)? {
        return Ok(id);
    }
    let id = Identity::generate()?;
    write_private(&path, id.to_pem().as_bytes())?;
    Ok(id)
}

fn read_identity(path: &Path) -> anyhow::Result<Option<Identity>> {
    match std::fs::read_to_string(path) {
        Ok(pem) => Identity::from_pem(&pem)
            .map(Some)
            .with_context(|| path.display().to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| path.display().to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_creation_yields_one_identity() {
        let d = crate::tokens::tempdir().join("state");
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let d = d.clone();
                std::thread::spawn(move || load_or_create_identity(&d).unwrap().fp)
            })
            .collect();
        let fps: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert!(fps.windows(2).all(|w| w[0] == w[1]));
    }
}
