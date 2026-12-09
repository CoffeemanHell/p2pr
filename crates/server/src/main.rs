use std::path::PathBuf;

use anyhow::{Context, bail};
use p2ps_proto::Invite;
use p2ps_server::{
    ServerConfig,
    cert::load_or_create_identity,
    tokens::{TokenRole, TokenStore, add_token, revoke_token},
};

const USAGE: &str = "usage:
  p2ps-server run [--listen [::]:7700] [--state DIR] [--tokens FILE] [--source-url URL]
  p2ps-server token add <name> --role send|recv|both --public HOST:PORT [--state DIR] [--tokens FILE]
  p2ps-server token revoke <name> [--tokens FILE]
  p2ps-server token list [--tokens FILE]";

struct Args {
    positional: Vec<String>,
    flags: Vec<(String, String)>,
}

impl Args {
    fn parse(raw: impl Iterator<Item = String>) -> anyhow::Result<Self> {
        let mut positional = Vec::new();
        let mut flags = Vec::new();
        let mut it = raw;
        while let Some(a) = it.next() {
            if let Some(name) = a.strip_prefix("--") {
                let value = it
                    .next()
                    .with_context(|| format!("--{name} needs a value"))?;
                flags.push((name.to_string(), value));
            } else {
                positional.push(a);
            }
        }
        Ok(Self { positional, flags })
    }

    fn flag(&self, name: &str) -> Option<&str> {
        self.flags
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    fn path(&self, name: &str, default: &str) -> PathBuf {
        PathBuf::from(self.flag(name).unwrap_or(default))
    }
}

fn valid_public(p: &str) -> bool {
    p.len() <= 255
        && p
            .rsplit_once(':')
            .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok_and(|n| n > 0))
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse(std::env::args().skip(1))?;
    let pos: Vec<&str> = args.positional.iter().map(String::as_str).collect();
    let tokens = args.path("tokens", "/etc/p2ps/tokens");
    match pos.as_slice() {
        ["token", "add", name] => {
            let role = args
                .flag("role")
                .and_then(TokenRole::parse)
                .context("--role send|recv|both")?;
            let public = args
                .flag("public")
                .filter(|p| valid_public(p))
                .context("--public HOST:PORT")?;
            let id = load_or_create_identity(&args.path("state", "/var/lib/p2ps"))?;
            let token = add_token(&tokens, name, role)?;
            let invite = Invite {
                server: public.to_string(),
                pin: id.fp,
                token,
            };
            println!("{}", invite.encode());
            println!("Değişikliğin etkinleşmesi için: systemctl reload p2ps");
        }
        ["token", "revoke", name] => {
            if !revoke_token(&tokens, name)? {
                bail!("no such token: {name}");
            }
            println!("Değişikliğin etkinleşmesi için: systemctl reload p2ps");
        }
        ["run"] => {
            let cfg = ServerConfig {
                listen: args
                    .flag("listen")
                    .unwrap_or("[::]:7700")
                    .parse()
                    .context("--listen")?,
                state_dir: args.path("state", "/var/lib/p2ps"),
                tokens,
                source_url: args
                    .flag("source-url")
                    .unwrap_or(env!("CARGO_PKG_REPOSITORY"))
                    .to_string(),
            };
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_target(false)
                .init();
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(async { p2ps_server::run(cfg, Box::pin(sighup()?)).await })?;
        }
        ["token", "list"] => {
            for (name, role) in TokenStore::load(&tokens)?.names() {
                println!("{name} {}", role.as_str());
            }
        }
        _ => bail!("{USAGE}"),
    }
    Ok(())
}

#[cfg(unix)]
fn sighup() -> anyhow::Result<impl futures_util::Stream<Item = ()>> {
    let sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    Ok(futures_util::stream::unfold(sig, |mut s| async {
        s.recv().await.map(|v| (v, s))
    }))
}

#[cfg(not(unix))]
fn sighup() -> anyhow::Result<impl futures_util::Stream<Item = ()>> {
    Ok(futures_util::stream::pending())
}

#[cfg(test)]
mod tests {
    use super::valid_public;

    #[test]
    fn public_address_validated() {
        assert!(valid_public("p2p.example.org:7700"));
        assert!(valid_public("[2001:db8::1]:7700"));
        for bad in ["", ":7700", "host", "host:", "host:0", "host:70000"] {
            assert!(!valid_public(bad), "{bad}");
        }
    }
}
