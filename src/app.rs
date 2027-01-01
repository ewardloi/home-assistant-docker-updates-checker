use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
};

use anyhow::Result;
use rumqttc::{AsyncClient, QoS};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::{
    config::{app_id, Config},
    docker::{self, Service},
    netns,
    progress::Layers,
};

const DEVICE_ID: &str = "ha_docker_updates_checker";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Pending {
    image_id: String,
    old: String,
    new: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Saved {
    apps: BTreeMap<String, BTreeMap<String, Pending>>,
}

#[derive(Debug, Clone, PartialEq)]
struct Versions {
    installed: String,
    latest: String,
    summary: String,
}

#[derive(Default)]
struct Runtime {
    saved: Saved,
    versions: HashMap<String, Versions>,
    installing: HashMap<String, u8>,
}

pub struct App {
    pub config: Config,
    client: AsyncClient,
    dirs: BTreeMap<String, (String, PathBuf)>,
    state: Mutex<Runtime>,
    checking: Mutex<()>,
}

fn short(digest: &str) -> String {
    let hex = digest.rsplit("sha256:").next().unwrap_or(digest);
    hex.chars().take(12).collect()
}

fn combine(values: &[String]) -> String {
    match values {
        [one] => one.clone(),
        many => {
            let hash = many.iter().flat_map(|v| v.bytes().chain(*b" "))
                .fold(0xcbf29ce484222325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100000001b3));
            format!("{hash:016x}")[..12].to_string()
        }
    }
}

impl App {
    pub fn new(config: Config, client: AsyncClient) -> Self {
        let dirs = config.apps.iter()
            .map(|a| (app_id(&a.name), (a.name.clone(), a.path.clone())))
            .collect();
        let saved = std::fs::read_to_string(&config.state_file)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default();
        let state = Mutex::new(Runtime { saved, ..Default::default() });
        Self { config, client, dirs, state, checking: Mutex::new(()) }
    }

    pub fn status_topic(base: &str) -> String {
        format!("{base}/status")
    }

    async fn publish(&self, topic: String, payload: impl Into<Vec<u8>>) {
        if let Err(e) = self.client.publish(&topic, QoS::AtLeastOnce, true, payload.into()).await {
            eprintln!("publish to {topic} failed: {e}");
        }
    }

    fn save(&self, state: &Runtime) {
        let path = &self.config.state_file;
        let tmp = path.with_extension("tmp");
        let result = serde_json::to_vec_pretty(&state.saved)
            .map_err(std::io::Error::other)
            .and_then(|data| {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&tmp, data)?;
                std::fs::rename(&tmp, path)
            });
        if let Err(e) = result {
            eprintln!("cannot save {}: {e}", path.display());
        }
    }

    fn discovery_topic(&self, component: &str, id: &str) -> String {
        format!("{}/{component}/{id}/config", self.config.discovery_prefix)
    }

    pub async fn remove_unlisted(&self) {
        let gone: Vec<String> = {
            let mut state = self.state.lock().await;
            let gone: Vec<String> = state.saved.apps.keys()
                .filter(|id| !self.dirs.contains_key(*id))
                .cloned()
                .collect();
            gone.iter().for_each(|id| { state.saved.apps.remove(id); });
            self.save(&state);
            gone
        };
        for id in gone {
            self.publish(self.discovery_topic("update", &format!("hduc_{id}")), "").await;
        }
    }

    async fn announce(&self) {
        let base = &self.config.base_topic;
        self.publish(Self::status_topic(base), "online").await;
        let button = json!({
            "name": "Check for updates",
            "unique_id": "hduc_check",
            "command_topic": format!("{base}/check"),
            "availability_topic": Self::status_topic(base),
            "device": {"identifiers": [DEVICE_ID], "name": "Docker updates"},
        });
        self.publish(self.discovery_topic("button", "hduc_check"), button.to_string()).await;
    }

    pub async fn republish(&self) {
        self.announce().await;
        for id in self.dirs.keys() {
            if let Err(e) = self.publish_app(id).await {
                eprintln!("{}: {e:#}", self.dirs[id].0);
            }
        }
    }

    async fn publish_app(&self, id: &str) -> Result<()> {
        let (name, dir) = &self.dirs[id];
        let services = docker::services(dir).await?;
        if services.is_empty() {
            return Ok(());
        }
        let mut digests = Vec::new();
        for s in &services {
            let repo = docker::repo_digests(&s.image_id).await?;
            digests.push(short(repo.first().unwrap_or(&s.image_id)));
        }
        let versions = {
            let mut state = self.state.lock().await;
            let pending = state.saved.apps.entry(id.to_string()).or_default();

            pending.retain(|service, p| {
                services.iter().any(|s| &s.name == service && s.image_id == p.image_id)
            });
            let lines: Vec<String> = pending.iter()
                .map(|(s, p)| format!("- {s}: {} -> {}", p.old, p.new))
                .collect();
            let olds: Vec<String> = pending.values().map(|p| p.old.clone()).collect();
            let news: Vec<String> = pending.values().map(|p| p.new.clone()).collect();
            let all = combine(&digests);
            let installed = if olds.len() == 1 { olds[0].clone() } else { all.clone() };
            let latest = if news.is_empty() { installed.clone() } else { combine(&news) };
            // Home Assistant limits release_summary to 255 characters
            let summary = lines.join("\n").chars().take(255).collect();
            let versions = Versions { installed, latest, summary };
            state.versions.insert(id.to_string(), versions.clone());
            self.save(&state);
            versions
        };

        let base = &self.config.base_topic;
        let entity = format!("hduc_{id}");
        let discovery = json!({
            "name": name,
            "title": name,
            "unique_id": entity,
            "state_topic": format!("{base}/{id}/state"),
            "command_topic": format!("{base}/{id}/set"),
            "payload_install": "install",
            "availability_topic": Self::status_topic(base),
            "device": {"identifiers": [DEVICE_ID], "name": "Docker updates"},
        });
        self.publish(self.discovery_topic("update", &entity), discovery.to_string()).await;
        self.publish_state(id, &versions).await;
        Ok(())
    }

    async fn publish_state(&self, id: &str, v: &Versions) {
        let percent = self.state.lock().await.installing.get(id).copied();
        let payload = json!({
            "installed_version": v.installed,
            "latest_version": v.latest,
            "release_summary": v.summary,
            "in_progress": percent.is_some(),
            "update_percentage": percent.map_or(Value::Null, Value::from),
        });
        let topic = format!("{}/{id}/state", self.config.base_topic);
        self.publish(topic, payload.to_string()).await;
    }

    async fn set_progress(&self, id: &str, percent: u8) {
        let versions = {
            let mut state = self.state.lock().await;
            state.installing.insert(id.to_string(), percent);
            state.versions.get(id).cloned()
        };
        if let Some(versions) = versions {
            self.publish_state(id, &versions).await;
        }
    }

    pub async fn check(&self) {
        let Ok(_guard) = self.checking.try_lock() else {
            eprintln!("check skipped: another check is running");
            return;
        };
        eprintln!("checking for updates");
        self.announce().await;
        let mut registry: HashMap<String, Option<String>> = HashMap::new();
        for (id, (name, dir)) in &self.dirs {
            if self.state.lock().await.installing.contains_key(id) {
                continue;
            }
            let services = match docker::services(dir).await {
                Ok(services) => services,
                Err(e) => {
                    eprintln!("{name}: {e:#}");
                    continue;
                }
            };
            for service in &services {
                if let Err(e) = self.check_service(id, service, &mut registry).await {
                    eprintln!("{name}/{}: {e:#}", service.name);
                }
            }
            if let Err(e) = self.publish_app(id).await {
                eprintln!("{name}: {e:#}");
            }
        }
        eprintln!("check done");
    }

    async fn check_service(
        &self,
        id: &str,
        service: &Service,
        registry: &mut HashMap<String, Option<String>>,
    ) -> Result<()> {
        if service.image.contains('@') {
            return Ok(());
        }

        let local = docker::repo_digests(&service.image_id).await?;
        let Some(first) = local.first() else {
            return Ok(());
        };

        if !registry.contains_key(&service.image) {
            let digest = docker::registry_digest(&service.image).await;
            if let Err(e) = &digest {
                eprintln!("{e:#}");
            }
            registry.insert(service.image.clone(), digest.ok());
        }

        let Some(remote) = &registry[&service.image] else {
            return Ok(());
        };
        let mut state = self.state.lock().await;
        let pending = state.saved.apps.entry(id.to_string()).or_default();
        if local.iter().any(|d| d.ends_with(remote.as_str())) {
            pending.remove(&service.name);
        } else {
            eprintln!("update: {}/{}", self.dirs[id].0, service.name);
            let update = Pending {
                image_id: service.image_id.clone(),
                old: short(first),
                new: short(remote),
            };
            pending.insert(service.name.clone(), update);
        }
        self.save(&state);
        Ok(())
    }

    pub async fn install(&self, id: &str) {
        let Some((name, _)) = self.dirs.get(id) else { return };
        let (todo, versions) = {
            let mut state = self.state.lock().await;
            if state.installing.contains_key(id) {
                return;
            }
            let todo: Vec<String> = state.saved.apps.get(id)
                .map(|p| p.keys().cloned().collect())
                .unwrap_or_default();
            if todo.is_empty() {
                return;
            }
            state.installing.insert(id.to_string(), 0);
            (todo, state.versions.get(id).cloned())
        };

        if let Some(versions) = versions {
            self.publish_state(id, &versions).await;
        }

        eprintln!("installing {name}: {}", todo.join(" "));

        let result = self.pull_and_up(id, &todo).await;
        {
            let mut state = self.state.lock().await;
            state.installing.remove(id);
            if result.is_ok() {
                if let Some(pending) = state.saved.apps.get_mut(id) {
                    let done: HashSet<&String> = todo.iter().collect();
                    pending.retain(|service, _| !done.contains(service));
                }
                self.save(&state);
            }
        }
        match result {
            Ok(()) => eprintln!("done: {name}"),
            Err(e) => eprintln!("FAILED: {name}: {e:#}"),
        }
        if let Err(e) = self.publish_app(id).await {
            eprintln!("{name}: {e:#}");
        }
    }

    async fn pull_and_up(&self, id: &str, todo: &[String]) -> Result<()> {
        let dir = &self.dirs[id].1;
        let total = todo.len();
        for (i, service) in todo.iter().enumerate() {
            let (from, to) = ((90 * i / total) as u8, (90 * (i + 1) / total) as u8);
            let mut layers = Layers::new(from, to);
            let mut pull = docker::Compose::start(dir, &["--progress", "plain", "pull", service])?;
            while let Some(line) = pull.next_line().await {
                if let Some(percent) = layers.update(&line) {
                    self.set_progress(id, percent).await;
                }
            }
            pull.finish().await?;
            self.set_progress(id, to).await;
        }
        self.set_progress(id, 95).await;
        let mut args = vec!["up", "-d", "--no-deps"];
        args.extend(todo.iter().map(String::as_str));
        let before = netns::snapshot(dir).await?;
        let up = docker::Compose::start(dir, &args)?.finish().await;
        // Even a failed `up` may have recreated some of the containers
        let network = netns::reattach(&before).await;
        up.and(network)
    }
}
