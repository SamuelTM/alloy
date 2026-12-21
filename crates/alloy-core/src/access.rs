//! How to reach and enter the cluster. `alloy-setup` creates these files.

use std::path::Path;
use std::sync::{Arc, Mutex};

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
///
/// With `keep_trying`, a server that cannot be reached is not an error: the
/// connection is made when the server shows up.
pub async fn connect(folder: &Path, keep_trying: bool) -> Result<Client> {
    connect_with(folder, keep_trying, |options| options).await
}

/// Like `connect`, for a program that needs other options too.
pub async fn connect_with(
    folder: &Path,
    keep_trying: bool,
    change: impl FnOnce(ConnectOptions) -> ConnectOptions,
) -> Result<Client> {
    let path = folder.join(ACCESS_FILE);
    let text = std::fs::read_to_string(&path).with_context(|| {
        format!(
            "could not read {}, which alloy-setup creates",
            path.display()
        )
    })?;
    let access: Access =
        toml::from_str(&text).with_context(|| format!("invalid file {}", path.display()))?;
    let last = Arc::new(Mutex::new(None));
    let mut options = change(ConnectOptions::with_nkey(access.key));
    if keep_trying {
        options = options.retry_on_initial_connect();
    }
    options
        .add_root_certificates(folder.join(CA_FILE))
        .require_tls(true)
        .event_callback(move |event| {
            let last = last.clone();
            async move {
                let mut last = last.lock().unwrap();
                match event {
                    Event::Connected => *last = None,
                    Event::Closed => {}
                    // While the server is away, the same error comes many times.
                    event if last.as_ref() != Some(&event.to_string()) => {
                        log(format!("alloy: {event}"));
                        *last = Some(event.to_string());
                    }
                    _ => {}
                }
            }
        })
        .connect(&access.url)
        .await
        .with_context(|| format!("could not connect to {}", access.url))
}
