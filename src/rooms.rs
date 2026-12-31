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

/// What a guest may do, each one including those before it: only listen, also add songs to the queue, or control
/// playback like the host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    Listen,
    Queue,
    Control,
}

impl Role {
    fn read(value: &Value) -> Option<Role> {
        match value.as_str()? {
            "listen" => Some(Role::Listen),
            "queue" => Some(Role::Queue),
            "control" => Some(Role::Control),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Role::Listen => "listen",
            Role::Queue => "queue",
            Role::Control => "control",
        }
    }

    /// The role it takes to ask the host's player for this. `None` for what nobody can ask.
    fn needed_for(command: &str) -> Option<Role> {
        match command {
            "playNext" => Some(Role::Queue),
            "play" | "pause" | "seek" | "next" | "previous" | "playNow" | "playList" | "setOrder" | "remove"
            | "loop" | "automix" => Some(Role::Control),
            _ => None,
        }
    }
}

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
    /// The same across one client's reconnections. The role the host gave it is kept under this.
    client_key: Option<String>,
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
            client_key: text("clientKey").filter(|key| !key.is_empty() && key.len() <= 64),
            reconnecting: flag("reconnecting"),
            was_host: flag("wasHost"),
        })
    }
}

struct Member {
    peer: Peer,
    name: Option<String>,
    avatar_url: Option<String>,
    /// Never sent to the others: whoever knew it could take this member's role.
    key: String,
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
    /// What guests the host hasn't picked a role for may do.
    default_role: Role,
    /// The roles the host gave to particular people, by client key, so they survive a dropped connection.
    roles: HashMap<String, Role>,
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
            default_role: Role::Queue,
            roles: HashMap::new(),
        }
    }

    fn member(&self, id: &str) -> Option<&Member> {
        self.members.iter().find(|member| member.peer.id == id)
    }

    /// The host may do everything.
    fn role_of(&self, member: &Member) -> Role {
        if member.peer.id == self.host_id {
            return Role::Control;
        }
        self.roles.get(&member.key).copied().unwrap_or(self.default_role)
    }

    fn allows(&self, id: &str, needed: Role) -> bool {
        self.member(id).is_some_and(|member| self.role_of(member) >= needed)
    }

    fn participants(&self) -> Value {
        let entry = |member: &Member| {
            let mut entry = json!({ "id": member.peer.id, "role": self.role_of(member).name() });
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
            "defaultRole": self.default_role.name(),
        });
        wire::event(Event::Ready, &state)
    }

    fn new_host(&self) -> Bytes {
        wire::event(Event::NewHost, &json!({ "hostId": self.host_id }))
    }

    /// Tells everyone who is here and what each of them may do.
    fn send_participants(&self) {
        self.send_all(wire::event(Event::SyncParticipants, &self.participants()));
    }

    fn send_to(&self, id: &str, frame: Bytes) {
        if let Some(member) = self.member(id) {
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

        let key = hello.client_key.unwrap_or_else(|| id.clone());
        room.members.push(Member { peer: peer.clone(), name: hello.name, avatar_url: hello.avatar_url, key });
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
        room.send_participants();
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
                if room.member(&chosen).is_some() {
                    // Handing the session over doesn't take the old host's hands off it.
                    if let Some(key) = room.member(id).map(|member| member.key.clone()) {
                        room.roles.insert(key, Role::Control);
                    }
                    room.host_id = chosen;
                    room.send_all(room.new_host());
                    room.send_participants();
                }
            }
            (Event::SetRole, data) if is_host => {
                let (Some(chosen), Some(role)) = (data["id"].as_str(), Role::read(&data["role"])) else { return };
                let Some(key) = room.member(chosen).map(|member| member.key.clone()) else { return };
                if chosen != id {
                    room.roles.insert(key, role);
                    room.send_participants();
                }
            }
            (Event::SetDefaultRole, data) if is_host => {
                let Some(role) = Role::read(&data) else { return };
                room.default_role = role;
                // Choosing for everyone overrides what was picked for each person.
                room.roles.clear();
                room.send_all(wire::event(Event::SyncSettings, &json!({ "defaultRole": role.name() })));
                room.send_participants();
            }
            // A guest asking the host's player to do something. The host does it, and the room hears it from the host.
            (Event::Control, Value::Object(mut command)) if !is_host => {
                let needed = command.get("type").and_then(Value::as_str).and_then(Role::needed_for);
                if !needed.is_some_and(|needed| room.allows(id, needed)) {
                    return;
                }
                command.insert("from".into(), json!(id));
                // Who asked is what the server knows, not what the command claims.
                match room.member(id).and_then(|member| member.name.clone()) {
                    Some(name) => command.insert("fromName".into(), json!(name)),
                    None => command.remove("fromName"),
                };
                room.send_to(&room.host_id, wire::event(Event::Control, &Value::Object(command)));
            }
            (Event::AddMediaToPlaylist, media) if room.allows(id, Role::Queue) => {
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
