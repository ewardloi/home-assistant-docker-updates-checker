use std::{collections::HashSet, path::{Path, PathBuf}, str::FromStr};

use anyhow::{bail, Context, Result};
use croner::Cron;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub mqtt: Mqtt,
    #[serde(default)]
    pub schedule: Schedule,
    #[serde(default = "default_base")]
    pub base_topic: String,
    #[serde(default = "default_discovery")]
    pub discovery_prefix: String,
    #[serde(default = "default_state_file")]
    pub state_file: PathBuf,
    pub apps: Vec<AppConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mqtt {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default = "default_keep_alive")]
    pub keep_alive: u64,
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Schedule {
    pub check: String,
    pub check_on_start: bool,
}

impl Default for Schedule {
    fn default() -> Self {
        Self { check: "0 */6 * * *".into(), check_on_start: true }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    pub name: String,
    pub path: PathBuf,
}

fn default_port() -> u16 { 1883 }
fn default_keep_alive() -> u64 { 300 }
fn default_base() -> String { "ha_docker_updates_checker".into() }
fn default_discovery() -> String { "homeassistant".into() }
fn default_state_file() -> PathBuf { "/var/lib/ha-docker-updates-checker/state.json".into() }

pub fn app_id(name: &str) -> String {
    let slug: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' })
        .collect();
    if name.is_ascii() {
        return slug;
    }

    let hash = name.bytes().fold(0x811c9dc5_u32, |h, b| (h ^ u32::from(b)).wrapping_mul(0x01000193));
    format!("{slug}_{hash:08x}")
}

pub fn parse_cron(expr: &str) -> Result<Cron> {
    Cron::from_str(expr).with_context(|| format!("invalid cron expression '{expr}'"))
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read {}", path.display()))?;
        let config: Config = serde_json::from_str(&text)
            .with_context(|| format!("invalid config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        parse_cron(&self.schedule.check)?;
        if self.mqtt.keep_alive != 0 && !(5..=65535).contains(&self.mqtt.keep_alive) {
            bail!("mqtt.keep_alive must be 0 (off) or between 5 and 65535 seconds");
        }
        if self.apps.is_empty() {
            bail!("no apps in the config");
        }
        let mut ids = HashSet::new();
        for app in &self.apps {
            if app.name.trim().is_empty() || !ids.insert(app_id(&app.name)) {
                bail!("app name '{}' is empty or duplicates another one", app.name);
            }
        }
        Ok(())
    }
}
