//! Listening sessions: who is in each, who controls it, and what it is playing.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Instant,
};

use axum::body::Bytes;
use serde_json::{Map, Value, json};
use tokio::sync::{Notify, mpsc};

use crate::wire::{self, Event};

/// How to reach one connection.
#[derive(Clone)]
pub struct Peer {
    pub id: String,
    pub outbox: mpsc::Sender<Bytes>,
    /// Ends a connection too slow to take what it is sent. It comes back and is told where things are.
    pub kick: Arc<Notify>,
}

impl Peer {
    fn send(&self, frame: Bytes) {
        if self.outbox.try_send(frame).is_err() {
            self.kick.notify_one();
        }
    }
}

/// What a client says about itself on connecting.
pub struct Hello {
    pub room_id: String,
    name: Option<String>,
    avatar_url: Option<String>,
    /// Both are what it was before its connection dropped.
    reconnecting: bool,
    was_host: bool,
}

impl Hello {
    /// `None` without a room to join.
    pub fn read(auth: &Map<String, Value>) -> Option<Hello> {
        let text = |key| auth.get(key).and_then(Value::as_str).map(str::to_owned);
        let flag = |key| auth.get(key).and_then(Value::as_bool).unwrap_or(false);
        Some(Hello {
            room_id: text("roomId").filter(|id| !id.is_empty() && id.len() <= 256)?,
            name: text("name"),
            avatar_url: text("avatarURL"),
            reconnecting: flag("reconnecting"),
            was_host: flag("wasHost"),
        })
    }
}

struct Member {
    peer: Peer,
    name: Option<String>,
    avatar_url: Option<String>,
}

struct Room {
    /// In the order they joined.
    members: Vec<Member>,
    host_id: String,
    media: Value,
    controls: Value,
    playlist: Map<String, Value>,
    /// Where the host's player was, and when it said so.
    position: Option<(f64, Instant)>,
    /// The room was recreated by someone who was not its host, who may still come back for it.
    awaiting_host: bool,
}

impl Room {
    fn new(host_id: String, awaiting_host: bool) -> Room {
        Room {
            members: Vec::new(),
            host_id,
            media: Value::Null,
            controls: json!({ "isLooping": false, "isPlaying": false }),
            playlist: Map::new(),
            position: None,
            awaiting_host,
        }
    }

    fn participants(&self) -> Value {
        let entry = |member: &Member| {
            let mut entry = json!({ "id": member.peer.id });
            if let Some(name) = &member.name {
                entry["name"] = json!(name);
            }
            if let Some(url) = &member.avatar_url {
                entry["avatarURL"] = json!(url);
            }
            entry
        };
        self.members.iter().map(entry).collect()
    }

    /// The position was reported a while ago; while playing, it has moved on since.
    fn seconds(&self) -> f64 {
        let Some((seconds, at)) = self.position else { return 0.0 };
        let playing = self.controls["isPlaying"].as_bool().unwrap_or(false);
        if playing { seconds + at.elapsed().as_secs_f64() } else { seconds }
    }

    fn ready(&self, id: &str) -> Bytes {
        let state = json!({
            "id": id,
            "hostId": self.host_id,
            "currentMedia": self.media,
            "currentMediaControls": self.controls,
            "currentPlaylist": self.playlist,
            "currentSeconds": self.seconds(),
            "participants": self.participants(),
        });
        wire::event(Event::Ready, &state)
    }

    fn new_host(&self) -> Bytes {
        wire::event(Event::NewHost, &json!({ "hostId": self.host_id }))
    }

    fn send_to(&self, id: &str, frame: Bytes) {
        if let Some(member) = self.members.iter().find(|member| member.peer.id == id) {
            member.peer.send(frame);
        }
    }

    fn send_all(&self, frame: Bytes) {
        self.send_others("", frame);
    }

    fn send_others(&self, except: &str, frame: Bytes) {
        for member in self.members.iter().filter(|member| member.peer.id != except) {
            member.peer.send(frame.clone());
        }
    }
}

#[derive(Default)]
pub struct Rooms(Mutex<HashMap<String, Room>>);

impl Rooms {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Room>> {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn join(&self, hello: Hello, peer: Peer) {
        let mut rooms = self.lock();
        let id = peer.id.clone();
        let room =
            rooms.entry(hello.room_id).or_insert_with(|| Room::new(id.clone(), hello.reconnecting && !hello.was_host));

        // Whoever reconnected first only holds the role until the real host is back.
        let takes_over = room.awaiting_host && hello.was_host;
        if takes_over {
            room.host_id = id.clone();
            room.awaiting_host = false;
        }

        room.members.push(Member { peer: peer.clone(), name: hello.name, avatar_url: hello.avatar_url });
        peer.send(room.ready(&id));
        room.send_others(&id, wire::event(Event::SyncParticipants, &room.participants()));
        if takes_over {
            room.send_all(room.new_host());
        }
    }

    pub fn leave(&self, room_id: &str, id: &str) {
        let mut rooms = self.lock();
        let Some(room) = rooms.get_mut(room_id) else { return };
        room.members.retain(|member| member.peer.id != id);

        let Some(next) = room.members.first() else {
            rooms.remove(room_id);
            return;
        };
        if room.host_id == id {
            room.host_id = next.peer.id.clone();
            room.send_all(room.new_host());
        }
        room.send_all(wire::event(Event::SyncParticipants, &room.participants()));
    }

    /// Something a member sent. `frame` is how it arrived, which is also how it is passed on.
    pub fn receive(&self, room_id: &str, id: &str, event: Event, data: Value, frame: Bytes) {
        let mut rooms = self.lock();
        let Some(room) = rooms.get_mut(room_id) else { return };
        let is_host = room.host_id == id;

        match (event, data) {
            (Event::SyncMedia, Value::Object(mut data)) if is_host => {
                room.media = data.remove("currentMedia").unwrap_or_default();
                room.controls = data.remove("currentMediaControls").unwrap_or_default();
                room.position =
                    data.get("currentSeconds").and_then(Value::as_f64).map(|seconds| (seconds, Instant::now()));
                match data.get("requesterId").and_then(Value::as_str) {
                    Some(requester) => room.send_to(requester, frame),
                    None => room.send_others(id, frame),
                }
            }
            (Event::SyncPlaylist, Value::Object(mut data)) if is_host => {
                room.playlist = match data.remove("currentPlaylist") {
                    Some(Value::Object(playlist)) => playlist,
                    _ => Map::new(),
                };
                room.send_others(id, frame);
            }
            (Event::SeekTo, Value::Number(seconds)) if is_host => {
                room.position = seconds.as_f64().map(|seconds| (seconds, Instant::now()));
                room.send_others(id, frame);
            }
            (Event::PromoteHost, Value::String(chosen)) if is_host => {
                if room.members.iter().any(|member| member.peer.id == chosen) {
                    room.host_id = chosen;
                    room.send_all(room.new_host());
                }
            }
            (Event::AddMediaToPlaylist, media) => {
                let Some(media_id) = media["id"].as_str().map(str::to_owned) else { return };
                room.playlist.insert(media_id, media);
                let update = json!({ "currentPlaylist": room.playlist });
                room.send_others(id, wire::event(Event::SyncPlaylist, &update));
            }
            (Event::RequestSyncMedia, _) if !is_host => {
                room.send_to(&room.host_id, wire::event(Event::RequestSyncMedia, &json!({ "requesterId": id })));
            }
            _ => {}
        }
    }
}
