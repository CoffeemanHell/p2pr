# Build and setup

Prebuilt binaries and their SHA-256 sums are attached to each [release](https://github.com/CoffeemanHell/p2pr/releases): the client for Linux and Windows (x86_64), the server for Linux (x86_64 and ARM64).

## Build

Requires Rust 1.95 or later.

```sh
cargo build --release -p p2ps          # client: target/release/p2ps
cargo build --release -p p2ps-server   # server: target/release/p2ps-server
```

## Server setup

```sh
sudo install -m 0755 target/release/p2ps-server /usr/local/bin/
sudo useradd --system --home-dir /var/lib/p2ps --shell /usr/sbin/nologin p2ps
sudo install -d -o p2ps -g p2ps -m 0700 /etc/p2ps /var/lib/p2ps
sudo install -m 0644 deploy/p2ps.service /etc/systemd/system/
sudo install -m 0644 deploy/logrotate-p2ps /etc/logrotate.d/p2ps
sudo install -m 0644 deploy/tmpfiles-p2ps.conf /etc/tmpfiles.d/p2ps.conf
sudo systemd-tmpfiles --create /etc/tmpfiles.d/p2ps.conf
sudo systemctl enable --now p2ps
```

The server listens on UDP 7700, which must be open in the firewall. `deploy/nftables-p2ps.nft` drops traffic above 200 packets per second per source address (per /64 for IPv6), with a shared limit of 2000 packets per second for sources it cannot track, and can be `include`d into an existing nftables configuration.

`run` options: `--listen [::]:7700`, `--state /var/lib/p2ps`, `--tokens /etc/p2ps/tokens`, `--source-url URL`, `--status /run/p2ps/status.sock`.

### Upgrade

Install the new binary and unit file, then restart. Reloading does not apply changes to either, and restarting closes the rooms that still wait for receivers.

```sh
sudo install -m 0755 target/release/p2ps-server /usr/local/bin/
sudo install -m 0644 deploy/p2ps.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl restart p2ps
```

## Token commands

```sh
sudo -u p2ps p2ps-server token add alice --public p2p.example.org:7700
sudo systemctl reload p2ps
sudo -u p2ps p2ps-server token list
```

To revoke a token:

```sh
sudo -u p2ps p2ps-server token revoke alice
sudo systemctl reload p2ps
```

`add` prints the invite line to hand to the sender; receivers need no token. The token file stores only the BLAKE3 digest of each token. `--public` is remembered in the state directory, so later `add` and `panel` commands can leave it out.

## Control panel

```sh
sudo p2ps-server panel
```

The panel shows the rooms that still wait for receivers, the invites and the recent log events, and adds or revokes invites without a separate reload. Adding invites needs the public address, given once with `--public p2p.example.org:7700`. Started by root, the panel and the token commands run as the owner of the state directory, so the files they write stay readable by the server. The panel reads the live state from the server's `--status` socket, which only that user and root can open. Transfers do not pass through the server, so the panel cannot show them.
