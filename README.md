# EventsService

Listening sessions: keeps everyone in a room on the same song. Written in Rust.

Clients talk to it over a WebSocket at `/events`, with the small binary protocol described in [PROTOCOL.md](PROTOCOL.md).

```sh
PORT=4001 cargo run
cargo test
cargo clippy --all-targets
```

`PORT` defaults to 4001; the container image listens on 4000.
