//! Isolated Python environments, created with uv and reused between jobs.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use alloy_core::environment::unpack;
use alloy_core::log::log;
use anyhow::{Context, Result, bail, ensure};
use tokio::process::Command;
use uuid::Uuid;

use crate::process::{MAX_ERROR_CHARS, last_chars};

/// Exists in environments that are complete. Its date tells when they were last used.
const READY_FILE: &str = ".ready";

type Users = Arc<tokio::sync::Mutex<()>>;

pub struct Environments {
    dir: PathBuf,
    python_dir: PathBuf,
    timeout: Duration,
    max_mb: u64,
    /// One entry per environment. Extra references mean that jobs are using it.
    users: Mutex<HashMap<String, Users>>,
}

/// Keeps the environment from being deleted while a job uses it.
pub struct InUse {
    pub python: PathBuf,
    _users: Users,
}

impl Environments {
    pub fn open(data_dir: &Path, timeout: Duration, max_mb: u64) -> Result<Self> {
        let dir = data_dir.join("envs");
        std::fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            python_dir: data_dir.join("python"),
            timeout,
            max_mb,
            users: Mutex::default(),
        })
    }

    /// Returns the environment with this hash, creating it if needed.
    /// `bundle` downloads its files, and `job_disk_mb` is the space the job needs.
    pub async fn prepare(
        &self,
        hash: &str,
        job_disk_mb: u64,
        bundle: impl Future<Output = Result<Vec<u8>>>,
    ) -> Result<InUse> {
        // The hash becomes a folder name.
        ensure!(
            hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "invalid environment hash"
        );
        let users = self
            .users
            .lock()
            .unwrap()
            .entry(hash.into())
            .or_default()
            .clone();
        let folder = self.dir.join(hash);
        {
            // Other jobs that need the same environment wait here.
            let _building = users.lock().await;
            if !folder.join(READY_FILE).exists() {
                self.make_room(job_disk_mb)?;
                self.create(&folder, hash, &bundle.await?).await?;
            }
            std::fs::write(folder.join(READY_FILE), "")?;
        }
        let python = if cfg!(windows) {
            ".venv/Scripts/python.exe"
        } else {
            ".venv/bin/python"
        };
        Ok(InUse {
            python: folder.join(python),
            _users: users,
        })
    }

    async fn create(&self, folder: &Path, hash: &str, bundle: &[u8]) -> Result<()> {
        // Left behind by an installation that did not finish.
        if folder.exists() {
            std::fs::remove_dir_all(folder)?;
        }
        std::fs::create_dir(folder)?;
        unpack(bundle, hash, folder)?;

        log(format!("creating environment {hash}"));
        let mut command = Command::new("uv");
        command
            .args(["sync", "--frozen", "--no-dev", "--no-install-project"])
            // The cache of uv would use disk space that nobody accounts for.
            .args(["--no-cache", "--no-progress"])
            .current_dir(folder)
            .env("UV_PYTHON_INSTALL_DIR", &self.python_dir)
            .env("UV_PROJECT_ENVIRONMENT", folder.join(".venv"))
            .env_remove("VIRTUAL_ENV")
            .kill_on_drop(true);
        let output = tokio::time::timeout(self.timeout, command.output())
            .await
            .with_context(|| format!("took more than {:?}", self.timeout))?
            .context("could not start uv")?;
        if !output.status.success() {
            let error = String::from_utf8_lossy(&output.stderr);
            bail!("{}", last_chars(error.trim(), MAX_ERROR_CHARS));
        }
        Ok(())
    }

    /// Deletes the environments used the longest ago, until `needed_mb` fit.
    // shortcut: ignores the disk reserved by other running jobs,
    // subtract it if nodes go over their storage limit.
    fn make_room(&self, needed_mb: u64) -> Result<()> {
        let mut environments = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let path = entry?.path();
            let used = std::fs::metadata(path.join(READY_FILE)).and_then(|file| file.modified());
            environments.push((
                used.unwrap_or(SystemTime::UNIX_EPOCH),
                size_mb(&path)?,
                path,
            ));
        }
        environments.sort();

        let mut total: u64 = environments.iter().map(|(_, size, _)| size).sum();
        for (_, size, path) in environments {
            if total + needed_mb <= self.max_mb {
                break;
            }
            let hash = path.file_name().unwrap_or_default().to_string_lossy();
            let trash = self.dir.join(format!("trash-{}", Uuid::new_v4()));
            {
                let mut users = self.users.lock().unwrap();
                if users
                    .get(&*hash)
                    .is_some_and(|users| Arc::strong_count(users) > 1)
                {
                    continue;
                }
                users.remove(&*hash);
                // Out of the way at once, since deleting can take long.
                std::fs::rename(&path, &trash)?;
            }
            std::fs::remove_dir_all(&trash)?;
            total -= size;
        }
        Ok(())
    }
}

fn size_mb(path: &Path) -> Result<u64> {
    let mut bytes = 0;
    let mut stack = vec![path.to_path_buf()];
    while let Some(folder) = stack.pop() {
        for entry in std::fs::read_dir(folder)? {
            let entry = entry?;
            // Does not follow links.
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                stack.push(entry.path());
            } else {
                bytes += metadata.len();
            }
        }
    }
    Ok(bytes.div_ceil(1024 * 1024))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn makes_room_by_deleting_the_oldest_unused_environments() {
        let folder = tempfile::tempdir().unwrap();
        let environments = Environments::open(folder.path(), Duration::ZERO, 4).unwrap();
        for name in ["oldest", "middle", "newest"] {
            let path = environments.dir.join(name);
            std::fs::create_dir(&path).unwrap();
            std::fs::write(path.join("data"), vec![0; 1024 * 1024]).unwrap();
            std::fs::write(path.join(READY_FILE), "").unwrap();
            std::thread::sleep(Duration::from_millis(20));
        }
        let users = Users::default();
        let _job = users.clone();
        environments
            .users
            .lock()
            .unwrap()
            .insert("oldest".into(), users);

        environments.make_room(1).unwrap();
        assert!(environments.dir.join("middle").exists());
        environments.make_room(2).unwrap();
        assert!(environments.dir.join("oldest").exists());
        assert!(!environments.dir.join("middle").exists());
        assert!(environments.dir.join("newest").exists());
    }
}
