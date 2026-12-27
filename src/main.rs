use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let port = std::env::var("PORT").ok().and_then(|port| port.parse().ok()).unwrap_or(4001u16);
    let listener = TcpListener::bind(("0.0.0.0", port)).await?;
    println!("Listening to port {port}");

    // Listeners reconnect by themselves, so there is nothing to wait for when stopping.
    tokio::select! {
        result = axum::serve(listener, harmony_events::app()) => result,
        _ = stopped() => Ok(()),
    }
}

/// As the first process of a container, nothing stops us on SIGTERM unless we listen for it.
async fn stopped() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("signal handler");
        tokio::select! {
            _ = terminate.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
