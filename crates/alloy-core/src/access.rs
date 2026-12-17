//! How to reach and enter the cluster. `alloy-setup` creates these files.

use std::path::Path;

use crate::log::log;
use anyhow::{Context, Result};
use async_nats::{Client, ConnectOptions, Event};
use serde::{Deserialize, Serialize};

pub const ACCESS_FILE: &str = "cluster.toml";
/// Certificate that proves the identity of the NATS server.
pub const CA_FILE: &str = "ca.pem";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Access {
    pub url: String,
    /// Private key. It decides whether this is a master or a worker.
    pub key: String,
}

/// Connects with the files in `folder`.
pub async fn connect(folder: &Path) -> Result<Client> {
    let path = folder.join(ACCESS_FILE);
    let text = std::fs::read_to_string(&path).with_context(|| {
        format!(
            "could not read {}, which alloy-setup creates",
            path.display()
        )
    })?;
    let access: Access =
        toml::from_str(&text).with_context(|| format!("invalid file {}", path.display()))?;
    ConnectOptions::with_nkey(access.key)
        .add_root_certificates(folder.join(CA_FILE))
        .require_tls(true)
        .event_callback(|event| async move {
            match event {
                Event::Connected | Event::Closed => {}
                event => log(format!("alloy: {event}")),
            }
        })
        .connect(&access.url)
        .await
        .with_context(|| format!("could not connect to {}", access.url))
}
