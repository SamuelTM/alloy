//! Serves the page that turns a browser into a worker.
//!
//! A browser only lets a page keep the screen on, and see the memory of a job
//! while it runs, when the page comes over HTTPS with the headers below. The
//! certificate is the one of the NATS server, so a device that trusts one trusts
//! the other.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alloy_core::log::log;
use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

const SCRIPT: &str = "text/javascript";
/// The whole page, by path.
const FILES: [(&str, &str, &[u8]); 5] = [
    (
        "/",
        "text/html; charset=utf-8",
        include_bytes!("../../../../web/index.html"),
    ),
    (
        "/worker.js",
        SCRIPT,
        include_bytes!("../../../../web/worker.js"),
    ),
    ("/job.js", SCRIPT, include_bytes!("../../../../web/job.js")),
    (
        "/wasm.js",
        SCRIPT,
        include_bytes!("../../../../web/wasm.js"),
    ),
    (
        "/nats.js",
        SCRIPT,
        include_bytes!("../../../../web/nats.js"),
    ),
];

const REQUEST_WAIT: Duration = Duration::from_secs(10);
const MAX_REQUEST_BYTES: u64 = 16 * 1024;

#[tokio::main]
async fn main() -> Result<()> {
    let mut arguments = std::env::args().skip(1);
    let folder = arguments.next().unwrap_or("cluster/server".into());
    let address = arguments.next().unwrap_or("0.0.0.0:8443".into());
    if folder.starts_with('-') {
        eprintln!(
            "Usage: alloy-web [FOLDER] [ADDRESS]\n\n\
             Serves the page that turns a browser into a worker. FOLDER has the certificate\n\
             of the server, and is `cluster/server` if left out. ADDRESS is where to listen,\n\
             and is `0.0.0.0:8443` if left out."
        );
        std::process::exit(2);
    }
    let folder = PathBuf::from(folder);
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

    let listener = TcpListener::bind(&address).await;
    let listener = listener.with_context(|| format!("could not listen on {address}"))?;
    let port = listener.local_addr()?.port();
    log(format!(
        "the worker page is at https://THIS-MACHINE:{port}, with the name or address that \
         alloy-setup got"
    ));
    loop {
        let (stream, _) = listener.accept().await?;
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            // Browsers open connections that they do not use, so errors are not news.
            let _ = tokio::time::timeout(REQUEST_WAIT, answer(acceptor, stream)).await;
        });
    }
}

/// Answers one request, and closes the connection.
async fn answer(acceptor: TlsAcceptor, stream: TcpStream) -> Result<()> {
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

fn respond(path: &str) -> Vec<u8> {
    let path = path.split('?').next().unwrap_or_default();
    let (status, kind, body) = match FILES.iter().find(|(name, ..)| *name == path) {
        Some((_, kind, body)) => ("200 OK", *kind, *body),
        None => ("404 Not Found", "text/plain", &b"not found"[..]),
    };
    // The two policies let the page share memory between its threads. Without a
    // cache, a new version of the page arrives as soon as this program has it.
    let mut response = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: {kind}\r\n\
         Content-Length: {}\r\n\
         Cache-Control: no-cache\r\n\
         Cross-Origin-Opener-Policy: same-origin\r\n\
         Cross-Origin-Embedder-Policy: require-corp\r\n\
         Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_comes_with_what_lets_it_share_memory() {
        let page = String::from_utf8(respond("/?from=a-link")).unwrap();
        assert!(page.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(page.contains("Cross-Origin-Embedder-Policy: require-corp\r\n"));
        // A checkout on Windows may end the lines in another way.
        assert!(page.trim_end().ends_with("</html>"));
        let missing = String::from_utf8(respond("/cluster.toml")).unwrap();
        assert!(missing.starts_with("HTTP/1.1 404 "));
    }
}
