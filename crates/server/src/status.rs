//! Local control socket: reports the live state and reloads the tokens.
use std::{
    net::{IpAddr, SocketAddr},
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::Path,
    time::Duration,
};

use anyhow::{Context, bail};
use p2ps_proto::{MAX_MSG, read_big, read_msg, write_big, write_msg};
use serde::{Deserialize, Serialize};
use tokio::net::{UnixListener, UnixStream};

const TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Serialize, Deserialize, Debug, Clone, Copy)]
pub enum Request {
    Status,
    Reload,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum Reply {
    Status(Status),
    /// The number of rooms closed because their token was revoked, or the error.
    Reload(Result<usize, String>),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Status {
    pub listen: SocketAddr,
    pub uptime: Duration,
    pub connections: usize,
    pub rooms: Vec<RoomInfo>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct RoomInfo {
    pub token: String,
    pub ip: IpAddr,
    pub admitted: u8,
    pub receivers: u8,
    pub per_ip: u8,
    pub age: Duration,
}

pub(crate) fn bind(path: &Path) -> anyhow::Result<UnixListener> {
    let inner = || {
        if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_socket()) {
            std::fs::remove_file(path)?;
        }
        let l = UnixListener::bind(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        Ok::<_, std::io::Error>(l)
    };
    inner().with_context(|| path.display().to_string())
}

/// Answers one request at a time.
pub(crate) async fn serve(listener: UnixListener, answer: impl Fn(Request) -> Reply) {
    loop {
        let Ok((mut s, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        let _ = tokio::time::timeout(TIMEOUT, async {
            let (req, _) = read_msg(&mut s, MAX_MSG).await?;
            write_big(&mut s, &answer(req)).await
        })
        .await;
    }
}

async fn ask(path: &Path, req: Request) -> anyhow::Result<Reply> {
    tokio::time::timeout(TIMEOUT, async {
        let mut s = UnixStream::connect(path).await?;
        write_msg(&mut s, &req, MAX_MSG).await?;
        read_big(&mut s).await
    })
    .await
    .context("timeout")?
}

pub async fn status(path: &Path) -> anyhow::Result<Status> {
    match ask(path, Request::Status).await? {
        Reply::Status(s) => Ok(s),
        r => bail!("unexpected reply: {r:?}"),
    }
}

pub async fn reload(path: &Path) -> anyhow::Result<usize> {
    match ask(path, Request::Reload).await? {
        Reply::Reload(r) => r.map_err(anyhow::Error::msg),
        r => bail!("unexpected reply: {r:?}"),
    }
}
