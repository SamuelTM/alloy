//! The Python packages that a job needs, as files of a uv project.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use tokio::process::Command;

/// Files that decide what gets installed, by name.
const FILES: [(&str, bool); 3] = [
    ("pyproject.toml", true),
    ("uv.lock", true),
    (".python-version", false),
];

#[derive(Clone, Debug)]
pub struct Environment {
    pub bundle: Vec<u8>,
    pub hash: String,
}

impl Environment {
    /// Reads the project of a `pyproject.toml`, whose `uv.lock` must be up to date.
    pub async fn load(pyproject: &Path) -> Result<Self> {
        let folder = std::path::absolute(pyproject)?;
        let folder = folder.parent().context("invalid path to pyproject.toml")?;
        let check = Command::new("uv")
            .args(["lock", "--check", "--project"])
            .arg(folder)
            .output()
            .await
            .context("could not start uv, which is needed to use env")?;
        ensure!(
            check.status.success(),
            "uv.lock is missing or outdated, run `uv lock` in {}\n{}",
            folder.display(),
            String::from_utf8_lossy(&check.stderr).trim()
        );

        let mut files = BTreeMap::new();
        for (name, required) in FILES {
            match std::fs::read_to_string(folder.join(name)) {
                Ok(text) => {
                    files.insert(name, text);
                }
                Err(error) if required => {
                    return Err(error).with_context(|| format!("could not read {name}"));
                }
                Err(_) => {}
            }
        }
        let bundle = serde_json::to_vec(&files)?;
        let hash = hash(&bundle);
        Ok(Self { bundle, hash })
    }
}

/// Writes the files of a bundle to `folder`, after checking its hash.
pub fn unpack(bundle: &[u8], expected_hash: &str, folder: &Path) -> Result<()> {
    ensure!(
        hash(bundle) == expected_hash,
        "the environment does not match its hash"
    );
    let files: BTreeMap<String, String> = serde_json::from_slice(bundle)?;
    for (name, text) in files {
        // Other names could point outside the folder.
        ensure!(
            FILES.iter().any(|(known, _)| *known == name),
            "unexpected file {name} in the environment"
        );
        std::fs::write(folder.join(name), text)?;
    }
    Ok(())
}

pub fn hash(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
