use std::path::Path;

use p2ps_proto::Identity;

use anyhow::Context;

use crate::tokens::write_private;

pub fn load_or_create_identity(state_dir: &Path) -> anyhow::Result<Identity> {
    let path = state_dir.join("server.pem");
    match std::fs::read_to_string(&path) {
        Ok(pem) => Identity::from_pem(&pem).with_context(|| path.display().to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(state_dir).with_context(|| state_dir.display().to_string())?;
            let id = Identity::generate()?;
            write_private(&path, id.to_pem().as_bytes())?;
            Ok(id)
        }
        Err(e) => Err(e).with_context(|| path.display().to_string()),
    }
}
