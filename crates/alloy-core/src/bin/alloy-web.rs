//! Serves the page that turns a browser into a worker.
//!
//! A browser only lets a page keep the screen on, and see the memory of a job
//! while it runs, when the page comes over HTTPS with the headers below. The
//! certificate is the one of the NATS server, so a device that trusts one trusts
//! the other.

use std::path::Path;

use alloy_core::https::serve;
use anyhow::Result;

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
    serve(Path::new(&folder), &address, "worker", respond).await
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
