# p2ps

A direct peer-to-peer file transfer application for Linux and Windows, with its pairing server. The server only introduces the two sides; files travel directly over QUIC, end-to-end encrypted. Sending requires an invite issued by the server's administrator; receiving requires only a room code.

## Limits

- File data never passes through the server; the server never sees file names, sizes or contents.
- If both sides are behind strict (symmetric) NAT, a direct connection cannot be established.

## Client

1. Sender: paste the invite received from the administrator, set how many receivers the room admits in total (**Alıcı**) and per IP address (**IP başına**; IPv6 addresses in the same /64 count as one), then choose files with **Dosya seç…** or a folder with **Klasör seç…**. Pass the displayed room code to the receivers; the files are sent to each of them at the same time.
2. Receiver: paste the room code and press **Katıl** (join). The room code contains the server address, so nothing else is needed. Files are written to the download folder.

The application writes no settings to disk; the invite and the chosen download folder are forgotten when it closes. Within one session, an interrupted transfer resumes where it stopped when the same files are sent again in a new room; resume data is deleted on exit. Another client also deletes the resume data of interrupted transfers, in the default download folder when it starts and in the folders it received into when it closes; those transfers then start from the beginning. If the application is killed, the next start cleans only the default download folder; in any other folder, close every client that uses the folder, then delete its `.p2ps` directory by hand. Every received file is verified with BLAKE3.

## Build and server setup

See `INSTALL.md`.

## Privacy

- Peers see each other's public IP address and local network IPv4 address.
- The server logs the IP address and time of each request. Room creation and successful joins also record the sender's token name; a rejected join records none.
- Logs are rotated daily and rotated files are deleted after 7 days.

## Contributing

- Documentation is neutral and to the point.
- Code comments state only a reason the code cannot show, in one line.
- `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` must pass.

## License

AGPL-3.0-or-later. See `LICENSE`.
