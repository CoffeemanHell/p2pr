# p2ps

A direct peer-to-peer file transfer application for Linux and Windows, with its pairing server. The server only introduces the two sides; files travel directly over QUIC, end-to-end encrypted. Connecting to the server requires an invite issued by its administrator.

## Limits

- File data never passes through the server; the server never sees file names, sizes or contents.
- If both sides are behind strict (symmetric) NAT, a direct connection cannot be established.

## Client

1. On first start, paste the invite received from the administrator and save it.
2. Sender: choose files with **Dosya gönder** (send files) or a folder with **Klasör gönder** (send folder), then pass the displayed code to the receiver.
3. Receiver: open **Al** (receive), paste the code and press **Başla** (start). Files are written to the download folder.

An interrupted transfer resumes where it stopped when the same files are sent again with a new code. Every received file is verified with BLAKE3.

## Build and server setup

See `INSTALL.md`.

## Privacy

- Peers see each other's public IP address and local network IPv4 address.
- The server logs the token name, IP address and time of each request; a pairing also records the token name of the other side.
- Logs are rotated daily and rotated files are deleted after 7 days.

## Contributing

- Documentation is neutral and to the point.
- Code comments state only a reason the code cannot show, in one line.
- `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` must pass.

## License

AGPL-3.0-or-later. See `LICENSE`.
