use std::net::SocketAddr;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_MSG: usize = 4096;
pub const MAX_BIG: usize = 1 << 20;
pub const MAX_RECEIVERS: u8 = 10;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct PeerOffer {
    pub fp: [u8; 32],
    pub mac: [u8; 32],
    pub local_addrs: Vec<SocketAddr>,
}

/// An address the server saw a client use. The proof lets the client show it to the server again
/// from a connection over the other IP version.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Observed {
    pub addr: SocketAddr,
    pub proof: [u8; 32],
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum ClientMsg {
    /// Without a token the session may only join.
    Hello {
        version: u16,
        token: Option<[u8; 32]>,
    },
    /// `receivers` and `per_ip` are in `1..=MAX_RECEIVERS`, with `per_ip <= receivers`.
    Create {
        room: [u8; 32],
        offer: PeerOffer,
        receivers: u8,
        per_ip: u8,
    },
    Join {
        room: [u8; 32],
        offer: PeerOffer,
    },
    /// Another address of this client; may come once, before `Create` or `Join`.
    Also(Observed),
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum ServerMsg {
    Welcome {
        source_url: String,
        observed: Observed,
    },
    Waiting,
    Peer {
        /// Never empty.
        observed: Vec<SocketAddr>,
        offer: PeerOffer,
        peer_name: String,
    },
    /// No more receivers can join the room.
    Closed,
    Error(ErrorCode),
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    BadVersion,
    Denied,
    NoRoom,
    RateLimited,
    Busy,
    Full,
}

impl ErrorCode {
    pub fn user_text(&self) -> &'static str {
        match self {
            Self::BadVersion => "Uygulamayı güncelle.",
            Self::Denied => "Davet geçersiz veya iptal edilmiş.",
            Self::NoRoom => "Kod geçersiz veya süresi dolmuş.",
            Self::RateLimited => "Çok fazla deneme. Biraz sonra tekrar dene.",
            Self::Busy => "Sunucu meşgul. Biraz sonra tekrar dene.",
            Self::Full => "Oda dolu.",
        }
    }
}

pub async fn write_msg<T: Serialize>(
    w: &mut (impl AsyncWrite + Unpin),
    m: &T,
    max: usize,
) -> anyhow::Result<usize> {
    let body = postcard::to_stdvec(m)?;
    anyhow::ensure!(
        body.len() <= max.min(u16::MAX as usize),
        "message too large"
    );
    let mut buf = Vec::with_capacity(2 + body.len());
    buf.extend_from_slice(&(body.len() as u16).to_be_bytes());
    buf.extend_from_slice(&body);
    w.write_all(&buf).await?;
    Ok(buf.len())
}

pub async fn read_msg<T: DeserializeOwned>(
    r: &mut (impl AsyncRead + Unpin),
    max: usize,
) -> anyhow::Result<(T, usize)> {
    let len = r.read_u16().await? as usize;
    anyhow::ensure!(len <= max, "message too large");
    let mut body = vec![0; len];
    r.read_exact(&mut body).await?;
    Ok((postcard::from_bytes(&body)?, 2 + len))
}

pub async fn write_big<T: Serialize>(
    w: &mut (impl AsyncWrite + Unpin),
    m: &T,
) -> anyhow::Result<()> {
    let body = postcard::to_stdvec(m)?;
    anyhow::ensure!(body.len() <= MAX_BIG, "message too large");
    w.write_u32(body.len() as u32).await?;
    w.write_all(&body).await?;
    Ok(())
}

pub async fn read_big<T: DeserializeOwned>(r: &mut (impl AsyncRead + Unpin)) -> anyhow::Result<T> {
    let len = r.read_u32().await? as usize;
    anyhow::ensure!(len <= MAX_BIG, "message too large");
    let mut body = vec![0; len];
    r.read_exact(&mut body).await?;
    Ok(postcard::from_bytes(&body)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_roundtrip_and_cap() {
        let (mut a, mut b) = tokio::io::duplex(1 << 16);
        let m = ClientMsg::Hello {
            version: 1,
            token: Some([3; 32]),
        };
        let n = write_msg(&mut a, &m, MAX_MSG).await.unwrap();
        let (got, r): (ClientMsg, usize) = read_msg(&mut b, MAX_MSG).await.unwrap();
        assert_eq!((got, r), (m, n));
        a.write_all(&5000u16.to_be_bytes()).await.unwrap();
        assert!(read_msg::<ClientMsg>(&mut b, MAX_MSG).await.is_err());
    }

    #[tokio::test]
    async fn big_frame_roundtrip_and_cap() {
        let (mut a, mut b) = tokio::io::duplex(1 << 16);
        let v = vec![7u8; 100_000];
        let w = tokio::spawn(async move {
            write_big(&mut a, &v).await.unwrap();
            a.write_all(&(MAX_BIG as u32 + 1).to_be_bytes())
                .await
                .unwrap();
            a
        });
        let got: Vec<u8> = read_big(&mut b).await.unwrap();
        assert_eq!(got.len(), 100_000);
        let _a = w.await.unwrap();
        assert!(read_big::<Vec<u8>>(&mut b).await.is_err());
    }

    #[test]
    fn user_texts() {
        assert_eq!(
            ErrorCode::NoRoom.user_text(),
            "Kod geçersiz veya süresi dolmuş."
        );
        assert_eq!(ErrorCode::BadVersion.user_text(), "Uygulamayı güncelle.");
    }
}
