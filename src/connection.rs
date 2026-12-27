//! One WebSocket, from its HELLO to its end.

use std::{sync::Arc, time::Duration};

use axum::{
    body::Bytes,
    extract::ws::{Message, WebSocket},
};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use tokio::{
    sync::{Notify, mpsc},
    time::{interval, timeout},
};
use uuid::Uuid;

use crate::{
    rooms::{Hello, Peer, Rooms},
    wire::{self, Incoming},
};

const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
const PING_INTERVAL: Duration = Duration::from_secs(3);
const PING_TIMEOUT: Duration = Duration::from_secs(20);
/// How far behind a connection may fall before it is ended.
const OUTBOX: usize = 256;

pub async fn serve(rooms: Arc<Rooms>, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();

    let hello = match timeout(HELLO_TIMEOUT, next_frame(&mut stream)).await {
        Ok(Some(frame)) => wire::decode(&frame),
        _ => return,
    };
    let hello = match hello {
        Ok(Incoming::Hello { version: wire::VERSION, auth }) => Hello::read(&auth).ok_or("A room is needed"),
        Ok(Incoming::Hello { .. }) => Err("This version of Harmony is not supported"),
        _ => return,
    };
    let hello = match hello {
        Ok(hello) => hello,
        Err(reason) => {
            let _ = sink.send(Message::Binary(wire::reject(reason))).await;
            let _ = sink.close().await;
            return;
        }
    };

    let id = Uuid::new_v4().simple().to_string();
    let room_id = hello.room_id.clone();
    let (outbox, queued) = mpsc::channel(OUTBOX);
    let kick = Arc::new(Notify::new());

    let _ = outbox.try_send(wire::welcome(&id, PING_INTERVAL.as_millis(), PING_TIMEOUT.as_millis()));
    rooms.join(hello, Peer { id: id.clone(), outbox, kick: kick.clone() });

    tokio::select! {
        _ = write(sink, queued) => {}
        _ = read(&rooms, &room_id, &id, &mut stream) => {}
        _ = kick.notified() => {}
    }
    rooms.leave(&room_id, &id);
}

/// The next binary message, or `None` once the connection is over.
async fn next_frame(stream: &mut SplitStream<WebSocket>) -> Option<Bytes> {
    loop {
        match stream.next().await?.ok()? {
            Message::Binary(frame) => return Some(frame),
            Message::Close(_) | Message::Text(_) => return None,
            Message::Ping(_) | Message::Pong(_) => {}
        }
    }
}

async fn read(rooms: &Rooms, room_id: &str, id: &str, stream: &mut SplitStream<WebSocket>) {
    while let Ok(Some(frame)) = timeout(PING_INTERVAL + PING_TIMEOUT, next_frame(stream)).await {
        match wire::decode(&frame) {
            Ok(Incoming::Event { event, data }) => rooms.receive(room_id, id, event, data, frame),
            Ok(Incoming::Pong | Incoming::Unknown) => {}
            Ok(Incoming::Bye | Incoming::Hello { .. }) | Err(_) => return,
        }
    }
}

async fn write(mut sink: SplitSink<WebSocket, Message>, mut queued: mpsc::Receiver<Bytes>) {
    let mut pings = interval(PING_INTERVAL);
    pings.tick().await;
    loop {
        let frame = tokio::select! {
            frame = queued.recv() => match frame {
                Some(frame) => frame,
                None => return,
            },
            _ = pings.tick() => wire::ping(),
        };
        if sink.send(Message::Binary(frame)).await.is_err() {
            return;
        }
    }
}
