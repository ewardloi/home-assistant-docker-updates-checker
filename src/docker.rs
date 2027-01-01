use std::{path::Path, process::Stdio, time::Duration};

use anyhow::{bail, Context, Result};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, BufReader},
    process::{Child, Command},
    sync::mpsc,
};

#[derive(Debug, Clone)]
pub struct Service {
    pub name: String,
    pub image: String,
    pub image_id: String,
}

pub async fn output(dir: Option<&Path>, args: &[&str], limit: u64) -> Result<String> {
    let mut cmd = Command::new("docker");
    cmd.args(args).stdin(Stdio::null()).kill_on_drop(true);
    if let Some(dir) = dir {
        cmd.current_dir(dir);
    }
    let out = tokio::time::timeout(Duration::from_secs(limit), cmd.output())
        .await
        .with_context(|| format!("docker {} timed out", args.join(" ")))?
        .with_context(|| format!("cannot run docker {}", args.join(" ")))?;
    if !out.status.success() {
        bail!("docker {}: {}", args.join(" "), String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub async fn services(dir: &Path) -> Result<Vec<Service>> {
    let ids = output(Some(dir), &["compose", "ps", "-q"], 60).await?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }

    let format = r#"{{index .Config.Labels "com.docker.compose.service"}} {{.Config.Image}} {{.Image}}"#;
    let mut args = vec!["inspect", "--format", format];
    args.extend(ids.split_whitespace());
    let mut services: Vec<Service> = output(None, &args, 60)
        .await?
        .lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            Some(Service {
                name: parts.next()?.into(),
                image: parts.next()?.into(),
                image_id: parts.next()?.into(),
            })
        })
        .collect();
    services.sort_by(|a, b| a.name.cmp(&b.name));
    services.dedup_by(|a, b| a.name == b.name);
    Ok(services)
}

pub async fn repo_digests(image_id: &str) -> Result<Vec<String>> {
    let format = "{{range .RepoDigests}}{{println .}}{{end}}";
    let text = output(None, &["image", "inspect", image_id, "--format", format], 60).await?;
    Ok(text.split_whitespace().map(str::to_string).collect())
}

pub async fn registry_digest(image: &str) -> Result<String> {
    let args = ["buildx", "imagetools", "inspect", image, "--format", "{{.Manifest.Digest}}"];
    let digest = output(None, &args, 60).await?;
    if !digest.starts_with("sha256:") {
        bail!("unexpected registry answer for {image}: {digest}");
    }
    Ok(digest)
}

async fn forward(stream: impl AsyncRead + Unpin, tx: mpsc::Sender<String>) {
    let mut lines = BufReader::new(stream).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if tx.send(line).await.is_err() {
            break;
        }
    }
}

pub struct Compose {
    child: Child,
    lines: mpsc::Receiver<String>,
    command: String,
}

impl Compose {
    pub fn start(dir: &Path, args: &[&str]) -> Result<Self> {
        let mut child = Command::new("docker")
            .arg("compose")
            .args(args)
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("cannot run docker compose")?;
        let (tx, lines) = mpsc::channel(64);
        tokio::spawn(forward(child.stdout.take().context("no stdout")?, tx.clone()));
        tokio::spawn(forward(child.stderr.take().context("no stderr")?, tx));
        Ok(Self { child, lines, command: args.join(" ") })
    }

    pub async fn next_line(&mut self) -> Option<String> {
        let line = self.lines.recv().await?;
        eprintln!("{line}");
        Some(line)
    }

    pub async fn finish(mut self) -> Result<()> {
        while self.next_line().await.is_some() {}
        let status = self.child.wait().await?;
        if !status.success() {
            bail!("docker compose {} failed: {status}", self.command);
        }
        Ok(())
    }
}
