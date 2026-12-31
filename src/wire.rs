//! Frames to bytes and back. No I/O and no state. See PROTOCOL.md.

use axum::body::Bytes;
use serde_json::{Map, Value, json};

pub const VERSION: u8 = 1;

const HELLO: u8 = 1;
const WELCOME: u8 = 2;
const REJECT: u8 = 3;
const EVENT: u8 = 4;
const BYE: u8 = 5;
const PING: u8 = 6;
const PONG: u8 = 7;

/// Every event. The number is its id on the wire: append only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Event {
    Ready = 1,
    NewHost,
    SyncParticipants,
    SyncMedia,
    SyncPlaylist,
    SeekTo,
    RequestSyncMedia,
    AddMediaToPlaylist,
    PromoteHost,
    SyncSettings,
    Control,
    SetRole,
    SetDefaultRole,
}

impl Event {
    const ALL: [Event; 13] = [
        Event::Ready,
        Event::NewHost,
        Event::SyncParticipants,
        Event::SyncMedia,
        Event::SyncPlaylist,
        Event::SeekTo,
        Event::RequestSyncMedia,
        Event::AddMediaToPlaylist,
        Event::PromoteHost,
        Event::SyncSettings,
        Event::Control,
        Event::SetRole,
        Event::SetDefaultRole,
    ];

    fn from_id(id: u8) -> Option<Event> {
        Self::ALL.get(usize::from(id).checked_sub(1)?).copied()
    }
}

/// What a client can send.
#[derive(Debug, PartialEq)]
pub enum Incoming {
    Hello {
        version: u8,
        auth: Map<String, Value>,
    },
    /// With its first argument, the only one any event has.
    Event {
        event: Event,
        data: Value,
    },
    Bye,
    Pong,
    /// An event newer than this server.
    Unknown,
}

#[derive(Debug, PartialEq)]
pub struct Malformed;

pub fn decode(frame: &[u8]) -> Result<Incoming, Malformed> {
    let (&op, body) = frame.split_first().ok_or(Malformed)?;
    match op {
        HELLO => {
            let (&version, auth) = body.split_first().ok_or(Malformed)?;
            Ok(Incoming::Hello { version, auth: serde_json::from_slice(auth).map_err(|_| Malformed)? })
        }
        EVENT => {
            let (&id, args) = body.split_first().ok_or(Malformed)?;
            let Some(event) = Event::from_id(id) else { return Ok(Incoming::Unknown) };
            let args: Vec<Value> =
                if args.is_empty() { Vec::new() } else { serde_json::from_slice(args).map_err(|_| Malformed)? };
            Ok(Incoming::Event { event, data: args.into_iter().next().unwrap_or_default() })
        }
        BYE => Ok(Incoming::Bye),
        PONG => Ok(Incoming::Pong),
        _ => Err(Malformed),
    }
}

fn frame(head: &[u8], body: &[u8]) -> Bytes {
    [head, body].concat().into()
}

pub fn welcome(id: &str, interval_ms: u128, timeout_ms: u128) -> Bytes {
    let body = json!({ "id": id, "pingIntervalMs": interval_ms as u64, "pingTimeoutMs": timeout_ms as u64 });
    frame(&[WELCOME], body.to_string().as_bytes())
}

pub fn reject(reason: &str) -> Bytes {
    frame(&[REJECT], reason.as_bytes())
}

pub fn event(event: Event, data: &Value) -> Bytes {
    frame(&[EVENT, event as u8], format!("[{data}]").as_bytes())
}

pub fn ping() -> Bytes {
    Bytes::from_static(&[PING])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_round_trip() {
        for (index, known) in Event::ALL.into_iter().enumerate() {
            assert_eq!(known as usize, index + 1);
            let data = json!({ "ñ": [1.5, null, "🎵"] });
            assert_eq!(decode(&event(known, &data)), Ok(Incoming::Event { event: known, data }));
        }
    }

    #[test]
    fn an_event_can_have_no_arguments() {
        assert_eq!(decode(&[EVENT, 7]), Ok(Incoming::Event { event: Event::RequestSyncMedia, data: Value::Null }));
    }

    #[test]
    fn newer_events_are_ignored_and_garbage_is_not() {
        assert_eq!(decode(&[EVENT, 200, 1, 2]), Ok(Incoming::Unknown));
        for bad in [&[][..], &[99], &[HELLO], &[HELLO, 1, b'['], &[EVENT], &[EVENT, 4, b'{', b'}'], &[EVENT, 4, 0xff]] {
            assert_eq!(decode(bad), Err(Malformed), "{bad:?}");
        }
    }
}
