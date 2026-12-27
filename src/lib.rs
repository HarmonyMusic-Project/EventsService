pub mod connection;
pub mod rooms;
pub mod wire;

use std::sync::Arc;

use axum::{
    Router,
    extract::{State, WebSocketUpgrade},
    response::Response,
    routing::get,
};
use rooms::Rooms;

/// Queues of a few thousand songs fit; anything larger is not a client of ours.
const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

pub fn app() -> Router {
    Router::new()
        .route("/events", get(upgrade))
        .route("/events/", get(upgrade))
        .route("/health", get(|| async {}))
        .with_state(Arc::new(Rooms::default()))
}

async fn upgrade(State(rooms): State<Arc<Rooms>>, socket: WebSocketUpgrade) -> Response {
    socket
        .max_message_size(MAX_MESSAGE_BYTES)
        .max_frame_size(MAX_MESSAGE_BYTES)
        .on_upgrade(move |socket| connection::serve(rooms, socket))
}
