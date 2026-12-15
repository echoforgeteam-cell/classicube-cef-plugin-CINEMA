//! Optional WebSocket transport for Ham Cinema Director Mode.
//!
//! The connection is deliberately transport-only for now. Server messages are
//! validated as JSON and logged, but are not allowed to trigger browser actions
//! until the room membership and host-permission protocol is implemented.

use std::{cell::RefCell, env, time::Duration};

use classicube_helpers::async_manager;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};
use url::Url;

const ENDPOINT_ENV: &str = "HAM_CINEMA_WS_URL";
const PROTOCOL_VERSION: u64 = 1;
const INITIAL_RECONNECT_DELAY: Duration = Duration::from_secs(1);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);

thread_local!(
    static SHUTDOWN: RefCell<Option<watch::Sender<bool>>> = const { RefCell::new(None) };
);

/// Starts the optional Ham Cinema director connection.
///
/// Set `HAM_CINEMA_WS_URL` to a `ws://` or `wss://` endpoint before
/// launching ClassiCube. The endpoint is read once during plugin initialization.
pub fn initialize() {
    let endpoint = match env::var(ENDPOINT_ENV) {
        Ok(endpoint) => endpoint,
        Err(env::VarError::NotPresent) => {
            debug!(
                "Ham Cinema director connection disabled; set {} to enable it",
                ENDPOINT_ENV
            );
            return;
        }
        Err(error) => {
            warn!("couldn't read {}: {}", ENDPOINT_ENV, error);
            return;
        }
    };

    let url = match Url::parse(&endpoint) {
        Ok(url) if matches!(url.scheme(), "ws" | "wss") && url.host_str().is_some() => url,
        Ok(_) => {
            warn!("{} must be a valid ws:// or wss:// URL", ENDPOINT_ENV);
            return;
        }
        Err(error) => {
            warn!("invalid {} URL: {}", ENDPOINT_ENV, error);
            return;
        }
    };

    let endpoint = url.to_string();
    let host = url.host_str().unwrap_or_default().to_owned();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    SHUTDOWN.with(|cell| {
        *cell.borrow_mut() = Some(shutdown_tx);
    });

    async_manager::spawn(async move {
        connection_loop(endpoint, host, shutdown_rx).await;
    });
}

/// Requests the WebSocket task to close during plugin shutdown.
pub fn shutdown() {
    SHUTDOWN.with(|cell| {
        if let Some(shutdown_tx) = cell.borrow_mut().take() {
            let _ignore_error = shutdown_tx.send(true);
        }
    });
}

async fn connection_loop(
    endpoint: String,
    host: String,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut reconnect_delay = INITIAL_RECONNECT_DELAY;

    'connection: loop {
        if *shutdown.borrow() {
            break;
        }

        let connection = tokio::select! {
            result = connect_async(endpoint.as_str()) => result,
            _ = shutdown.changed() => break,
        };

        match connection {
            Ok((socket, response)) => {
                info!(
                    server_host = %host,
                    status = %response.status(),
                    "connected to Ham Cinema director server"
                );

                let connected_at = tokio::time::Instant::now();
                let (mut writer, mut reader) = socket.split();

                let hello = serde_json::json!({
                    "type": "client.hello",
                    "protocol_version": PROTOCOL_VERSION,
                    "client": "ham-cinema-cef",
                    "plugin_version": env!("CARGO_PKG_VERSION"),
                });

                if let Err(error) = writer
                    .send(Message::Text(hello.to_string().into()))
                    .await
                {
                    warn!("couldn't send director handshake: {}", error);
                } else {
                    'session: loop {
                        tokio::select! {
                            _ = shutdown.changed() => {
                                let _ignore_error = writer.send(Message::Close(None)).await;
                                break 'connection;
                            }
                            incoming = reader.next() => {
                                match incoming {
                                    Some(Ok(Message::Text(text))) => {
                                        handle_server_message(text.as_str());
                                    }
                                    Some(Ok(Message::Ping(payload))) => {
                                        if let Err(error) = writer.send(Message::Pong(payload)).await {
                                            warn!("couldn't reply to director ping: {}", error);
                                            break 'session;
                                        }
                                    }
                                    Some(Ok(Message::Close(frame))) => {
                                        debug!(?frame, "director server closed the WebSocket");
                                        let _ignore_error = writer.send(Message::Close(None)).await;
                                        break 'session;
                                    }
                                    Some(Ok(_)) => {}
                                    Some(Err(error)) => {
                                        warn!("director WebSocket error: {}", error);
                                        break 'session;
                                    }
                                    None => {
                                        warn!("director WebSocket stream ended");
                                        break 'session;
                                    }
                                }
                            }
                        }
                    }
                }

                if connected_at.elapsed() >= Duration::from_secs(30) {
                    reconnect_delay = INITIAL_RECONNECT_DELAY;
                }
            }
            Err(error) => {
                warn!("couldn't connect to Ham Cinema director server: {}", error);
            }
        }

        if *shutdown.borrow() {
            break;
        }

        debug!(
            retry_after_seconds = reconnect_delay.as_secs(),
            "reconnecting to Ham Cinema director server"
        );

        tokio::select! {
            () = tokio::time::sleep(reconnect_delay) => {}
            _ = shutdown.changed() => break,
        }

        reconnect_delay = (reconnect_delay * 2).min(MAX_RECONNECT_DELAY);
    }

    debug!("Ham Cinema director connection stopped");
}

fn handle_server_message(message: &str) {
    let value = match serde_json::from_str::<Value>(message) {
        Ok(value) => value,
        Err(error) => {
            warn!("ignored non-JSON director message: {}", error);
            return;
        }
    };

    let Some(message_type) = value.get("type").and_then(Value::as_str) else {
        warn!("ignored director message without a string type");
        return;
    };

    match message_type {
        "server.hello" => {
            let server_version = value
                .get("protocol_version")
                .and_then(Value::as_u64);

            if server_version.is_some_and(|version| version != PROTOCOL_VERSION) {
                warn!(
                    server_version = ?server_version,
                    client_version = PROTOCOL_VERSION,
                    "director protocol version mismatch"
                );
            } else {
                info!("Ham Cinema director handshake acknowledged");
            }
        }
        other => {
            // Incoming actions are intentionally not executed at this stage.
            // They will be dispatched only after room membership and host
            // permissions are defined and enforced by the server.
            debug!(message_type = other, "received Ham Cinema director message");
        }
    }
}
