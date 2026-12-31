# Harmony events protocol, version 1

Modelled on FNLB's `wire`. Not compatible with Socket.IO.

Binary WebSocket messages at `/events`, one frame each. The first byte is the opcode; text is UTF-8 JSON unless stated.

| Op | Name    | Direction        | Body |
|----|---------|------------------|------|
| 1  | HELLO   | client to server | `u8` version (1), then the auth object |
| 2  | WELCOME | server to client | `{"id": string, "pingIntervalMs": number, "pingTimeoutMs": number}` |
| 3  | REJECT  | server to client | error text (not JSON); the connection closes and the client must not retry |
| 4  | EVENT   | both             | `u8` event id, then a JSON array of arguments, or nothing when there are none |
| 5  | BYE     | client to server | empty: leaving on purpose |
| 6  | PING    | server to client | empty |
| 7  | PONG    | client to server | empty |

Auth object: `{roomId, name?, avatarURL?, reconnecting?, wasHost?, clientKey?}`. `reconnecting` and `wasHost` are what
the client was before its connection dropped. `clientKey` is a random string (up to 64 characters) that stays the same
across a client's reconnections, so the role the host gave it is kept.

An event's id is its position in this list, starting at 1. **Append only.** An unknown id is ignored; any other malformed
frame closes the connection. The list is in `src/wire.rs` and in the clients' `wire.ts`.

`ready`, `newHost`, `syncParticipants`, `syncMedia`, `syncPlaylist`, `seekTo`, `requestSyncMedia`, `addMediaToPlaylist`,
`promoteHost`, `syncSettings`, `control`, `setRole`, `setDefaultRole`

## Roles

The host does everything. Each guest has a role, sent with each participant as `role`: `listen`, `queue` (the default:
also add songs) or `control` (also play, pause, seek, skip and change the queue). `ready` carries `defaultRole`.

- `setRole {id, role}` (host): one person's role.
- `setDefaultRole role` (host): everyone's, including whoever joins later. The server answers `syncSettings
  {defaultRole}` and `syncParticipants`.
- `control {type, ...}` (guest): asks the host's player to do something. The server passes it to the host, adding `from`
  and `fromName`, if the guest's role allows it: `playNext` needs `queue`; `play`, `pause`, `seek`, `next`, `previous`,
  `playNow`, `playList`, `setOrder`, `remove`, `loop` and `automix` need `control`.
- `addMediaToPlaylist` needs `queue`.

## Session

1. The client opens the channel and sends HELLO within 10 seconds. The server answers WELCOME or REJECT.
2. The server sends PING every `pingIntervalMs`. Either side that hears nothing for `pingIntervalMs + pingTimeoutMs`
   treats the connection as dead.
3. A client that loses its connection retries with growing delays, sending a fresh HELLO each time. What it emits
   meanwhile is sent after WELCOME; of the `sync*` and `seekTo` events only the latest of each is kept.

FNLB's clients send the pings. Here the server does, because browsers slow down the timers of pages in the background (to
one a minute), and a listener who switched tabs would be dropped. Answering a message is not slowed down.
