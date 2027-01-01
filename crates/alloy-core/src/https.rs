//! A small HTTPS server for the pages of alloy.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::log::log;
use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

const REQUEST_WAIT: Duration = Duration::from_secs(10);
/// How long to wait after a connection that could not be taken.
const ACCEPT_PAUSE: Duration = Duration::from_secs(1);
const MAX_REQUEST_BYTES: u64 = 16 * 1024;

/// Answers every request with the bytes that `respond` gives for its path.
///
/// `folder` has the certificate of the NATS server, so a device that trusts that
/// server trusts the page too. `page` is what the log calls it.
pub async fn serve(
    folder: &Path,
    address: &str,
    page: &str,
    respond: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static,
) -> Result<()> {
    let certificate = folder.join("server.pem");
    let read = || format!("could not read {}", certificate.display());
    let certificates = CertificateDer::pem_file_iter(&certificate)
        .with_context(read)?
        .collect::<Result<Vec<_>, _>>()
        .with_context(read)?;
    let key = folder.join("server-key.pem");
    let key = PrivateKeyDer::from_pem_file(&key)
        .with_context(|| format!("could not read {}", key.display()))?;
    // The provider that replaces this one needs a C compiler wherever alloy is
    // built. This is also the one that the NATS client uses.
    #[allow(deprecated)]
    let provider = tokio_rustls::rustls::crypto::ring::default_provider();
    let config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certificates, key)?;
    let acceptor = TlsAcceptor::from(Arc::new(config));

    let listener = TcpListener::bind(address).await;
    let listener = listener.with_context(|| format!("could not listen on {address}"))?;
    let port = listener.local_addr()?.port();
    log(format!(
        "the {page} page is at https://THIS-MACHINE:{port}, with the name or address that \
         alloy-setup got"
    ));
    let respond = Arc::new(respond);
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            // For example, too many open connections. Some of them close soon.
            Err(error) => {
                log(format!("could not take a connection: {error}"));
                tokio::time::sleep(ACCEPT_PAUSE).await;
                continue;
            }
        };
        let (acceptor, respond) = (acceptor.clone(), respond.clone());
        tokio::spawn(async move {
            // Browsers open connections that they do not use, so errors are not news.
            let _ = tokio::time::timeout(REQUEST_WAIT, answer(acceptor, stream, &*respond)).await;
        });
    }
}

/// Answers one request, and closes the connection.
async fn answer(
    acceptor: TlsAcceptor,
    stream: TcpStream,
    respond: &(impl Fn(&str) -> Vec<u8> + Sync),
) -> Result<()> {
    let stream = acceptor.accept(stream).await?;
    let mut stream = BufReader::new(stream.take(MAX_REQUEST_BYTES));
    let mut request = String::new();
    stream.read_line(&mut request).await?;
    // Closing before the browser sent everything would cut the answer short.
    let mut header = String::new();
    while stream.read_line(&mut header).await? > 2 {
        header.clear();
    }
    let path = request.split(' ').nth(1).unwrap_or_default();
    let mut stream = stream.into_inner().into_inner();
    stream.write_all(&respond(path)).await?;
    stream.shutdown().await?;
    Ok(())
}
