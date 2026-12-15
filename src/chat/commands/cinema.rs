//! User-facing Ham Cinema room commands.

use std::env;

use clap::Subcommand;
use serde::Deserialize;
use url::Url;

use crate::{
    chat::Chat,
    director,
    error::{Result, bail},
};

const WS_ENDPOINT_ENV: &str = "HAM_CINEMA_WS_URL";

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Create a room and join it as the host
    Create {
        /// Viewer PIN (6 to 12 digits); share it only with invited viewers
        viewer_pin: String,
    },
    /// Join an existing room as a viewer
    Join {
        /// The 8-character room code
        room_code: String,
        /// Viewer PIN supplied by the room host
        viewer_pin: String,
    },
    /// Leave the current room
    Leave,
}

#[derive(Deserialize)]
struct CreateRoomResponse {
    room_code: String,
    host_token: String,
}

pub async fn run(command: Commands) -> Result<()> {
    match command {
        Commands::Create { viewer_pin } => create_room(&viewer_pin).await?,
        Commands::Join {
            room_code,
            viewer_pin,
        } => {
            validate_viewer_pin(&viewer_pin)?;
            if let Err(error) = director::join_room(&room_code, "viewer", &viewer_pin) {
                bail!("{error}");
            }
            Chat::print(format!(
                "Ham Cinema: join request queued for room {}.",
                room_code.to_ascii_uppercase()
            ));
        }
        Commands::Leave => {
            if let Err(error) = director::leave_room() {
                bail!("{error}");
            }
            Chat::print("Ham Cinema: leave request queued.");
        }
    }

    Ok(())
}

async fn create_room(viewer_pin: &str) -> Result<()> {
    validate_viewer_pin(viewer_pin)?;

    if !director::is_enabled() {
        bail!("Ham Cinema is disabled. Set HAM_CINEMA_WS_URL before launching ClassiCube.");
    }

    let configured_endpoint = match env::var(WS_ENDPOINT_ENV) {
        Ok(endpoint) => endpoint,
        Err(_) => bail!("HAM_CINEMA_WS_URL is not configured"),
    };
    let mut endpoint = Url::parse(&configured_endpoint)?;
    let http_scheme = match endpoint.scheme() {
        "ws" => "http",
        "wss" => "https",
        _ => bail!("HAM_CINEMA_WS_URL must use ws:// or wss://"),
    };
    if endpoint.set_scheme(http_scheme).is_err() {
        bail!("could not convert the Ham Cinema endpoint to HTTP");
    }
    endpoint.set_path("/api/rooms");
    endpoint.set_query(None);
    endpoint.set_fragment(None);

    let body = serde_json::json!({ "viewer_pin": viewer_pin }).to_string();
    let response = reqwest::Client::new()
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await?;
    let status = response.status();
    let response_body = response.text().await?;

    if !status.is_success() {
        bail!("Ham Cinema room creation failed ({status}): {response_body}");
    }

    let created: CreateRoomResponse = serde_json::from_str(&response_body)?;
    if let Err(error) = director::join_room(&created.room_code, "host", &created.host_token) {
        bail!("{error}");
    }

    Chat::print(format!(
        "Ham Cinema room created: {}. Viewer PIN: {}. Share both only with invited players.",
        created.room_code, viewer_pin
    ));

    Ok(())
}

fn validate_viewer_pin(viewer_pin: &str) -> Result<()> {
    if !(6..=12).contains(&viewer_pin.len())
        || !viewer_pin.bytes().all(|byte| byte.is_ascii_digit())
    {
        bail!("viewer PIN must contain 6 to 12 digits");
    }

    Ok(())
}
