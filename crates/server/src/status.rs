//! Local control socket: reports the live state and reloads the tokens.
use std::{
    fs::File,
    io::ErrorKind,
    net::{IpAddr, SocketAddr},
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::Path,
    time::Duration,
};

use anyhow::{Context, bail};
use p2ps_proto::{MAX_MSG, read_big, read_msg, write_big, write_msg};
use serde::{Deserialize, Serialize};
use tokio::{
    fs,
    net::{UnixListener, UnixStream},
};

use crate::tokens::open_lock;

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

pub(crate) struct Socket {
    listener: UnixListener,
    /// Held while the socket is in use, so that two servers cannot replace it at the same time.
    _lock: File,
    owner: u32,
}

pub(crate) async fn bind(path: &Path) -> anyhow::Result<Socket> {
    let lock = open_lock(path)?;
    lock.try_lock()
        .with_context(|| format!("{} is in use", path.display()))?;
    let inner = async {
        if fs::symlink_metadata(path)
            .await
            .is_ok_and(|m| m.file_type().is_socket())
        {
            // Another program may listen here without our lock.
            match UnixStream::connect(path).await {
                Ok(_) => return Err(ErrorKind::AddrInUse.into()),
                Err(e) if e.kind() == ErrorKind::ConnectionRefused => fs::remove_file(path).await?,
                Err(e) => return Err(e),
            }
        }
        let l = UnixListener::bind(path)?;
        fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
        // Our own user, read from a socket pair because the path could be replaced.
        let owner = UnixStream::pair()?.0.peer_cred()?.uid();
        Ok::<_, std::io::Error>((l, owner))
    };
    let (listener, owner) = inner.await.with_context(|| path.display().to_string())?;
    Ok(Socket {
        listener,
        _lock: lock,
        owner,
    })
}

/// Answers one request at a time.
pub(crate) async fn serve(socket: Socket, answer: impl Fn(Request) -> Reply) {
    loop {
        let Ok((mut s, _)) = socket.listener.accept().await else {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        // The file mode is set after binding, so a client may have connected before it applied.
        if !s
            .peer_cred()
            .is_ok_and(|c| c.uid() == 0 || c.uid() == socket.owner)
        {
            continue;
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tokens::tempdir;

    #[tokio::test]
    async fn only_a_stale_socket_is_replaced() {
        let path = tempdir().join("s.sock");
        let first = bind(&path).await.unwrap();
        assert!(bind(&path).await.is_err());
        assert!(UnixStream::connect(&path).await.is_ok());
        drop(first);
        assert!(path.exists());
        bind(&path).await.unwrap();
    }

    #[tokio::test]
    async fn live_socket_of_another_program_is_kept() {
        let path = tempdir().join("s.sock");
        let _other = UnixListener::bind(&path).unwrap();
        assert!(bind(&path).await.is_err());
        assert!(UnixStream::connect(&path).await.is_ok());

        let mode = std::fs::Permissions::from_mode;
        std::fs::set_permissions(&path, mode(0)).unwrap();
        assert!(bind(&path).await.is_err());
        std::fs::set_permissions(&path, mode(0o600)).unwrap();
        assert!(UnixStream::connect(&path).await.is_ok());
    }

    #[tokio::test]
    async fn busy_socket_does_not_stall_startup() {
        let path = tempdir().join("s.sock");
        let other = tokio::net::UnixSocket::new_stream().unwrap();
        other.bind(&path).unwrap();
        let _other = other.listen(0).unwrap();
        let mut queue = Vec::new();
        while let Ok(s) = UnixStream::connect(&path).await {
            queue.push(s);
        }
        assert!(bind(&path).await.is_err());
        assert!(path.exists());
    }

    #[tokio::test]
    async fn other_users_get_no_answer() {
        let path = tempdir().join("s.sock");
        let mut socket = bind(&path).await.unwrap();
        if socket.owner == 0 {
            return;
        }
        socket.owner += 1;
        tokio::spawn(serve(socket, |_| Reply::Reload(Ok(0))));
        assert!(reload(&path).await.is_err());
    }
}
