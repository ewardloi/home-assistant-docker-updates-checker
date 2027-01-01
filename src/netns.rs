//! Containers with `network_mode: service:x` or `container:x` live in x's network
//! namespace. Once x is recreated they are left without a network, so they have to
//! rejoin it.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, FixedOffset};

use crate::docker;

const PROJECT: &str = "com.docker.compose.project";
const SERVICE: &str = "com.docker.compose.service";
const WORKING_DIR: &str = "com.docker.compose.project.working_dir";
const CONFIG_FILES: &str = "com.docker.compose.project.config_files";
const ENV_FILES: &str = "com.docker.compose.project.environment_file";
const ONEOFF: &str = "com.docker.compose.oneoff";

/// A dependent of a dependent becomes stale only after the first one is fixed.
const PASSES: usize = 5;

struct Container {
    id: String,
    name: String,
    running: bool,
    started: DateTime<FixedOffset>,
    network_mode: String,
    labels: HashMap<String, String>,
}

impl Container {
    fn parse(line: &str) -> Result<Self> {
        let mut parts = line.splitn(6, '\t');
        let mut next = || parts.next().context("unexpected docker inspect output");
        Ok(Self {
            id: next()?.into(),
            name: next()?.trim_start_matches('/').into(),
            running: next()? == "true",
            started: DateTime::parse_from_rfc3339(next()?)?,
            network_mode: next()?.into(),
            labels: serde_json::from_str::<Option<_>>(next()?)?.unwrap_or_default(),
        })
    }

    fn label(&self, key: &str) -> Option<&str> {
        self.labels.get(key).map(String::as_str).filter(|v| !v.is_empty())
    }

    /// The id or name of the container whose network this one uses.
    fn parent(&self) -> Option<&str> {
        self.network_mode.strip_prefix("container:")
    }

    fn is(&self, reference: &str) -> bool {
        self.id == reference || self.name == reference
    }
}

async fn containers() -> Result<Vec<Container>> {
    let ids = docker::output(None, &["ps", "-aq", "--no-trunc"], 60).await?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let format = "{{.Id}}\t{{.Name}}\t{{.State.Running}}\t{{.State.StartedAt}}\t\
                  {{.HostConfig.NetworkMode}}\t{{json .Config.Labels}}";
    let mut args = vec!["inspect", "--format", format];
    args.extend(ids.split_whitespace());
    docker::output(None, &args, 60).await?.lines().map(Container::parse).collect()
}

/// What the app consisted of before `up`.
pub struct Before {
    project: HashSet<String>,
    refs: HashSet<String>,
}

pub async fn snapshot(dir: &Path) -> Result<Before> {
    let ids = docker::output(Some(dir), &["compose", "ps", "-a", "-q", "--no-trunc"], 60).await?;
    let ids: HashSet<&str> = ids.split_whitespace().collect();
    let mut before = Before { project: HashSet::new(), refs: HashSet::new() };
    for c in containers().await?.into_iter().filter(|c| ids.contains(c.id.as_str())) {
        before.project.extend(c.label(PROJECT).map(str::to_string));
        before.refs.extend([c.id, c.name]);
    }
    Ok(before)
}

/// Running containers that are cut off from the network they are supposed to share.
fn stale<'a>(all: &'a [Container], before: &Before) -> Vec<&'a Container> {
    let in_app = |c: &Container| c.label(PROJECT).is_some_and(|p| before.project.contains(p));
    all.iter()
        .filter(|c| c.running)
        .filter(|c| {
            let Some(reference) = c.parent() else { return false };
            match all.iter().find(|p| p.is(reference)) {
                // The parent started later, so its namespace is newer than ours
                Some(parent) => {
                    (in_app(parent) || before.refs.contains(reference))
                        && parent.running
                        && parent.started > c.started
                }
                None => in_app(c) || before.refs.contains(reference),
            }
        })
        .collect()
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Project {
    name: String,
    dir: PathBuf,
    files: String,
    env_files: String,
}

async fn recreate(project: &Project, services: &[&str]) -> Result<()> {
    let dir = project.dir.to_string_lossy();
    let mut args = vec!["--project-name", &project.name, "--project-directory", &dir];
    for file in project.files.split(',') {
        args.extend(["--file", file]);
    }
    for file in project.env_files.split(',').filter(|f| !f.is_empty()) {
        args.extend(["--env-file", file]);
    }
    args.extend(["up", "-d", "--no-deps", "--force-recreate"]);
    args.extend(services);
    docker::Compose::start(&project.dir, &args)?.finish().await
}

/// A name reference survives a restart. An id reference to a removed container does
/// not, so such a container has to be recreated by its compose project.
async fn rejoin(all: &[Container], stale: &[&Container]) -> Result<()> {
    let mut projects: BTreeMap<Project, Vec<&str>> = BTreeMap::new();
    let mut errors = Vec::new();
    for c in stale {
        let reference = c.parent().unwrap_or_default();
        eprintln!("reconnecting {} to the network of {reference:.12}", c.name);
        if all.iter().any(|p| p.is(reference)) {
            if let Err(e) = docker::output(None, &["restart", &c.name], 120).await {
                errors.push(format!("{e:#}"));
            }
            continue;
        }
        let compose = (|| {
            if c.label(ONEOFF) == Some("True") {
                return None;
            }
            let project = Project {
                name: c.label(PROJECT)?.into(),
                dir: c.label(WORKING_DIR)?.into(),
                files: c.label(CONFIG_FILES)?.into(),
                env_files: c.label(ENV_FILES).unwrap_or_default().into(),
            };
            Some((project, c.label(SERVICE)?))
        })();
        match compose {
            Some((project, service)) => projects.entry(project).or_default().push(service),
            None => errors.push(format!("{} is not managed by compose, recreate it manually", c.name)),
        }
    }
    for (project, mut services) in projects {
        services.sort();
        services.dedup();
        if let Err(e) = recreate(&project, &services).await {
            errors.push(format!("{}: {e:#}", project.name));
        }
    }
    if !errors.is_empty() {
        bail!("cannot restore the network: {}", errors.join("; "));
    }
    Ok(())
}

pub async fn reattach(before: &Before) -> Result<()> {
    for _ in 0..PASSES {
        let all = containers().await?;
        let stale = stale(&all, before);
        if stale.is_empty() {
            return Ok(());
        }
        rejoin(&all, &stale).await?;
    }
    bail!("containers are still without a network after {PASSES} attempts")
}
