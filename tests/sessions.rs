//! Whole sessions, over real WebSockets.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use harmony_events::wire::Event;
use serde_json::{Value, json};
use tokio::{net::TcpListener, net::TcpStream, time::timeout};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

struct Client {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    id: String,
}

async fn server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, harmony_events::app()).await.unwrap() });
    format!("ws://{address}/events/")
}

async fn hello(url: &str, version: u8, auth: Value) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
    let (mut socket, _) = connect_async(url).await.unwrap();
    let frame = [&[1, version], auth.to_string().as_bytes()].concat();
    socket.send(Message::Binary(frame.into())).await.unwrap();
    socket
}

/// Joins, and gives the client with what `ready` told it.
async fn join(url: &str, auth: Value) -> (Client, Value) {
    let mut socket = hello(url, 1, auth).await;
    let welcome = socket.next().await.unwrap().unwrap().into_data();
    assert_eq!(welcome[0], 2);
    let welcome: Value = serde_json::from_slice(&welcome[1..]).unwrap();
    let mut client = Client { socket, id: welcome["id"].as_str().unwrap().to_owned() };
    let ready = client.expect(Event::Ready).await;
    assert_eq!(ready["id"], client.id.as_str());
    (client, ready)
}

impl Client {
    async fn emit(&mut self, event: Event, data: Value) {
        let frame = [&[4, event as u8], format!("[{data}]").as_bytes()].concat();
        self.socket.send(Message::Binary(frame.into())).await.unwrap();
    }

    /// The next event, answering pings meanwhile.
    async fn next(&mut self) -> (u8, Value) {
        loop {
            let frame = timeout(Duration::from_secs(5), self.socket.next())
                .await
                .expect("an event")
                .unwrap()
                .unwrap()
                .into_data();
            match frame[0] {
                6 => self.socket.send(Message::Binary(vec![7].into())).await.unwrap(),
                4 => {
                    let args: Vec<Value> = serde_json::from_slice(&frame[2..]).unwrap();
                    return (frame[1], args.into_iter().next().unwrap());
                }
                op => panic!("unexpected op {op}"),
            }
        }
    }

    async fn expect(&mut self, event: Event) -> Value {
        let (id, data) = self.next().await;
        assert_eq!(id, event as u8, "{data}");
        data
    }
}

fn state(id: &str, seconds: f64, playing: bool) -> Value {
    json!({ "currentMedia": { "id": id }, "currentMediaControls": { "isPlaying": playing, "isAutomix": true }, "currentSeconds": seconds })
}

#[tokio::test]
async fn a_guest_gets_what_the_host_plays() {
    let url = server().await;
    let (mut host, ready) = join(&url, json!({ "roomId": "r", "name": "Ana", "avatarURL": "a.png" })).await;
    assert_eq!(ready["hostId"], host.id.as_str());
    assert_eq!(ready["currentMedia"], Value::Null);
    assert_eq!(ready["currentPlaylist"], json!({}));

    host.emit(Event::SyncMedia, state("song", 10.0, true)).await;
    host.emit(
        Event::SyncPlaylist,
        json!({ "currentPlaylist": { "z": { "id": "z" }, "a": { "id": "a" } }, "upNext": [1] }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (mut guest, ready) = join(&url, json!({ "roomId": "r", "name": "Bo" })).await;
    assert_eq!(ready["hostId"], host.id.as_str());
    assert_eq!(ready["currentMedia"]["id"], "song");
    assert_eq!(ready["currentMediaControls"]["isAutomix"], true);
    assert_eq!(ready["currentPlaylist"].as_object().unwrap().keys().collect::<Vec<_>>(), ["z", "a"]);
    // It kept playing while nobody said so.
    let seconds = ready["currentSeconds"].as_f64().unwrap();
    assert!((10.2..12.0).contains(&seconds), "{seconds}");

    let expected = json!([
        { "id": host.id, "role": "control", "name": "Ana", "avatarURL": "a.png" },
        { "id": guest.id, "role": "queue", "name": "Bo" },
    ]);
    assert_eq!(ready["defaultRole"], "queue");
    assert_eq!(ready["participants"], expected);
    assert_eq!(host.expect(Event::SyncParticipants).await, expected);

    host.emit(Event::SeekTo, json!(42.5)).await;
    assert_eq!(guest.expect(Event::SeekTo).await, json!(42.5));
}

#[tokio::test]
async fn only_the_host_controls_but_anyone_adds_songs() {
    let url = server().await;
    let (mut host, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut guest, _) = join(&url, json!({ "roomId": "r" })).await;
    host.expect(Event::SyncParticipants).await;

    guest.emit(Event::SyncMedia, state("mine", 0.0, true)).await;
    guest.emit(Event::SeekTo, json!(1)).await;
    guest.emit(Event::SyncPlaylist, json!({ "currentPlaylist": {} })).await;
    guest.emit(Event::PromoteHost, json!(guest.id)).await;
    guest.emit(Event::AddMediaToPlaylist, json!({ "id": "added", "name": "x" })).await;
    // The first thing the host hears of is the song: the rest was refused.
    assert_eq!(
        host.expect(Event::SyncPlaylist).await,
        json!({ "currentPlaylist": { "added": { "id": "added", "name": "x" } } })
    );

    guest.emit(Event::RequestSyncMedia, Value::Null).await;
    assert_eq!(host.expect(Event::RequestSyncMedia).await, json!({ "requesterId": guest.id }));
}

#[tokio::test]
async fn an_answer_goes_only_to_who_asked() {
    let url = server().await;
    let (mut host, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut asker, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut other, _) = join(&url, json!({ "roomId": "r" })).await;
    asker.expect(Event::SyncParticipants).await;

    let mut answer = state("song", 5.0, false);
    answer["requesterId"] = json!(asker.id);
    host.emit(Event::SyncMedia, answer.clone()).await;
    host.emit(Event::SeekTo, json!(9)).await;
    assert_eq!(asker.expect(Event::SyncMedia).await, answer);
    assert_eq!(other.expect(Event::SeekTo).await, json!(9));
}

#[tokio::test]
async fn the_role_passes_on_when_given_or_when_the_host_leaves() {
    let url = server().await;
    let (mut a, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut b, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut c, _) = join(&url, json!({ "roomId": "r" })).await;
    b.expect(Event::SyncParticipants).await;

    a.emit(Event::PromoteHost, json!("nobody")).await;
    a.emit(Event::PromoteHost, json!(c.id)).await;
    assert_eq!(b.expect(Event::NewHost).await, json!({ "hostId": c.id }));
    assert_eq!(c.expect(Event::NewHost).await, json!({ "hostId": c.id }));
    // The one who handed it over keeps control.
    let expected = json!([
        { "id": a.id, "role": "control" },
        { "id": b.id, "role": "queue" },
        { "id": c.id, "role": "control" },
    ]);
    assert_eq!(b.expect(Event::SyncParticipants).await, expected);

    drop(c);
    a.expect(Event::SyncParticipants).await;
    a.expect(Event::SyncParticipants).await;
    assert_ne!(a.expect(Event::NewHost).await["hostId"], a.id.as_str());
    assert_eq!(a.expect(Event::SyncParticipants).await, expected);
    assert_eq!(a.expect(Event::NewHost).await, json!({ "hostId": a.id }));
    assert_eq!(
        a.expect(Event::SyncParticipants).await,
        json!([{ "id": a.id, "role": "control" }, { "id": b.id, "role": "queue" }])
    );
}

fn added(id: &str) -> Value {
    json!({ "id": id })
}

#[tokio::test]
async fn a_guest_asks_the_host_only_for_what_its_role_allows() {
    let url = server().await;
    let (mut host, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut guest, _) = join(&url, json!({ "roomId": "r", "name": "Bo" })).await;
    host.expect(Event::SyncParticipants).await;

    // By default a guest adds songs and puts them up next, but doesn't touch what is playing.
    guest.emit(Event::Control, json!({ "type": "pause" })).await;
    guest.emit(Event::Control, json!({ "type": "nonsense" })).await;
    guest.emit(Event::Control, json!({ "type": "playNext", "from": "forged", "fromName": "Ana" })).await;
    assert_eq!(host.expect(Event::Control).await, json!({ "type": "playNext", "from": guest.id, "fromName": "Bo" }));

    host.emit(Event::SetRole, json!({ "id": guest.id, "role": "control" })).await;
    let participants = guest.expect(Event::SyncParticipants).await;
    assert_eq!(participants[1]["role"], "control");
    host.expect(Event::SyncParticipants).await;
    guest.emit(Event::Control, json!({ "type": "seek", "seconds": 3 })).await;
    assert_eq!(host.expect(Event::Control).await["seconds"], 3);
}

#[tokio::test]
async fn a_listener_adds_nothing_and_only_the_host_gives_roles() {
    let url = server().await;
    let (mut host, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut guest, _) = join(&url, json!({ "roomId": "r" })).await;
    host.expect(Event::SyncParticipants).await;

    host.emit(Event::SetDefaultRole, json!("listen")).await;
    assert_eq!(guest.expect(Event::SyncSettings).await, json!({ "defaultRole": "listen" }));
    assert_eq!(guest.expect(Event::SyncParticipants).await[1]["role"], "listen");
    host.expect(Event::SyncSettings).await;
    host.expect(Event::SyncParticipants).await;

    guest.emit(Event::SetRole, json!({ "id": guest.id, "role": "control" })).await;
    guest.emit(Event::SetDefaultRole, json!("control")).await;
    guest.emit(Event::AddMediaToPlaylist, added("refused")).await;
    guest.emit(Event::Control, json!({ "type": "playNext" })).await;
    // Nothing of that reaches the host: the next it hears is the guest asking where the music is.
    guest.emit(Event::RequestSyncMedia, Value::Null).await;
    host.expect(Event::RequestSyncMedia).await;

    let (_, ready) = join(&url, json!({ "roomId": "r" })).await;
    assert_eq!(ready["defaultRole"], "listen");
    assert_eq!(ready["currentPlaylist"], json!({}));
}

#[tokio::test]
async fn a_role_is_kept_across_a_reconnection() {
    let url = server().await;
    let (mut host, _) = join(&url, json!({ "roomId": "r" })).await;
    let (guest, _) = join(&url, json!({ "roomId": "r", "clientKey": "tab-1" })).await;
    host.expect(Event::SyncParticipants).await;
    host.emit(Event::SetRole, json!({ "id": guest.id, "role": "control" })).await;
    host.expect(Event::SyncParticipants).await;
    drop(guest);
    host.expect(Event::SyncParticipants).await;

    let (_, ready) = join(&url, json!({ "roomId": "r", "clientKey": "tab-1" })).await;
    assert_eq!(ready["participants"][1]["role"], "control");
    assert!(!ready.to_string().contains("tab-1"));
}

#[tokio::test]
async fn a_returning_host_gets_its_room_back() {
    let url = server().await;
    let (mut guest, ready) = join(&url, json!({ "roomId": "r", "reconnecting": true, "wasHost": false })).await;
    assert_eq!(ready["hostId"], guest.id.as_str());

    let (mut host, ready) = join(&url, json!({ "roomId": "r", "reconnecting": true, "wasHost": true })).await;
    assert_eq!(ready["hostId"], host.id.as_str());
    host.expect(Event::NewHost).await;
    guest.expect(Event::SyncParticipants).await;
    assert_eq!(guest.expect(Event::NewHost).await, json!({ "hostId": host.id }));

    // Only once: nobody else can claim it after that.
    let (_, ready) = join(&url, json!({ "roomId": "r", "reconnecting": true, "wasHost": true })).await;
    assert_eq!(ready["hostId"], host.id.as_str());
}

#[tokio::test]
async fn an_empty_room_is_forgotten() {
    let url = server().await;
    let (mut a, _) = join(&url, json!({ "roomId": "r" })).await;
    a.emit(Event::SyncMedia, state("old", 5.0, false)).await;
    a.socket.send(Message::Binary(vec![5].into())).await.unwrap();
    while let Some(Ok(_)) = a.socket.next().await {}
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (_, ready) = join(&url, json!({ "roomId": "r" })).await;
    assert_eq!(ready["currentMedia"], Value::Null);
}

#[tokio::test]
async fn who_cannot_join_is_told_why() {
    let url = server().await;
    for (version, auth) in [(1, json!({})), (1, json!({ "roomId": 5 })), (9, json!({ "roomId": "r" }))] {
        let mut socket = hello(&url, version, auth).await;
        assert_eq!(socket.next().await.unwrap().unwrap().into_data()[0], 3);
    }
}

#[tokio::test]
async fn garbage_ends_only_its_own_connection() {
    let url = server().await;
    let (mut a, _) = join(&url, json!({ "roomId": "r" })).await;
    let (mut b, _) = join(&url, json!({ "roomId": "r" })).await;
    a.expect(Event::SyncParticipants).await;
    b.socket.send(Message::Binary(vec![4, 4, b'{'].into())).await.unwrap();
    assert_eq!(a.expect(Event::SyncParticipants).await, json!([{ "id": a.id, "role": "control" }]));
}
