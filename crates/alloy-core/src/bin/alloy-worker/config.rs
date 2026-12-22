//! The `node-config.toml` file, where the owner sets what the machine gives.

use std::path::{Path, PathBuf};

use alloy_core::protocol::{Engine, FIRST_PRIORITY, Resources, usual_priority};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub node: Node,
    pub limits: Limits,
    pub engines: Engines,
    /// Where the file is. The access to the cluster is next to it.
    #[serde(skip)]
    pub folder: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub name: String,
    /// Where jobs run. A relative path starts at the folder of the config file.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// With 1, the node copies the jobs of nodes with 2 as soon as it is idle.
    #[serde(default = "usual_priority")]
    pub priority: u8,
}

fn default_data_dir() -> PathBuf {
    "alloy-data".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub cpu: Cpu,
    pub ram: Megabytes,
    /// Without it, the GPU is not given, and jobs do not see it.
    #[serde(default)]
    pub gpu: Gpu,
    pub storage: Megabytes,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cpu {
    pub max_threads: u32,
    #[serde(default)]
    pub priority: Priority,
}

#[derive(Clone, Copy, Default, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    #[default]
    Low,
    Normal,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gpu {
    pub max_vram_mb: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Megabytes {
    pub max_mb: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Engines {
    pub native: Native,
    /// Files older than this engine do not have it.
    #[serde(default)]
    pub wasm: Wasm,
}

/// WebAssembly jobs run in a sandbox, so they are safe to accept by default.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Wasm {
    pub enabled: bool,
}

impl Default for Wasm {
    fn default() -> Self {
        Self { enabled: true }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Native {
    pub enabled: bool,
    /// Interpreter for jobs.
    #[serde(default = "default_python")]
    pub python: PathBuf,
    /// Lets jobs bring packages, which go to isolated environments.
    #[serde(default)]
    pub allow_install: bool,
    #[serde(default = "default_install_timeout")]
    pub install_timeout_s: u64,
}

fn default_install_timeout() -> u64 {
    900
}

fn default_python() -> PathBuf {
    // Windows has no python3, only a shortcut to the Microsoft Store.
    if cfg!(windows) { "python" } else { "python3" }.into()
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let read = || -> Result<Self> { Ok(toml::from_str(&std::fs::read_to_string(path)?)?) };
        let mut config = read().with_context(|| format!("could not load {}", path.display()))?;
        ensure!(
            !config.engines().is_empty(),
            "no engine is enabled. Set enabled = true in [engines.wasm], or in \
             [engines.native] if you trust whoever sends jobs"
        );
        ensure!(
            config.limits.cpu.max_threads > 0,
            "max_threads must be at least 1"
        );
        ensure!(
            (FIRST_PRIORITY..=usual_priority()).contains(&config.node.priority),
            "priority in [node] must be 1 or 2"
        );
        // Jobs run in other folders, so the path cannot stay relative.
        let folder = std::path::absolute(path)?;
        let folder = folder.parent().context("the config file has no folder")?;
        config.node.data_dir = folder.join(&config.node.data_dir);
        config.folder = folder.into();
        Ok(config)
    }

    /// What this node runs.
    pub fn engines(&self) -> Vec<Engine> {
        let engines = [
            (self.engines.native.enabled, Engine::Native),
            (self.engines.wasm.enabled, Engine::Wasm),
        ];
        let enabled = engines.iter().filter(|(enabled, _)| *enabled);
        enabled.map(|(_, engine)| *engine).collect()
    }

    pub fn resources(&self) -> Resources {
        Resources {
            threads: self.limits.cpu.max_threads,
            ram_mb: self.limits.ram.max_mb,
            vram_mb: self.limits.gpu.max_vram_mb,
            disk_mb: self.limits.storage.max_mb,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_is_valid() {
        let example = include_str!("../../../../../node-config.example.toml");
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("node-config.toml");

        // Python has no sandbox, so the owner has to turn it on.
        std::fs::write(&path, example).unwrap();
        let config = Config::load(&path).unwrap();
        assert_eq!(config.engines(), [Engine::Wasm]);
        assert_eq!(config.node.data_dir, folder.path().join("alloy-data"));
        assert_eq!(config.node.priority, 2);

        std::fs::write(&path, example.replace("# priority = 1", "priority = 1")).unwrap();
        assert_eq!(Config::load(&path).unwrap().node.priority, 1);
        std::fs::write(&path, example.replace("# priority = 1", "priority = 3")).unwrap();
        let error = Config::load(&path).err().unwrap();
        assert!(error.to_string().contains("must be 1 or 2"));

        std::fs::write(&path, example.replace("enabled = false", "enabled = true")).unwrap();
        let config = Config::load(&path).unwrap();
        assert_eq!(config.engines(), [Engine::Native, Engine::Wasm]);

        std::fs::write(&path, example.replace("enabled = true", "enabled = false")).unwrap();
        let error = Config::load(&path).err().unwrap();
        assert!(error.to_string().contains("no engine is enabled"));
    }
}
