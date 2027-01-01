mod app;
mod config;
mod docker;
mod netns;
mod progress;
mod schedule;

use std::{path::PathBuf, sync::Arc, time::Duration};

use anyhow::Result;
use chrono::Local;
use clap::Parser;
use rumqttc::{AsyncClient, Event, EventLoop, LastWill, MqttOptions, Packet, Publish, QoS};
use tokio::signal::unix::{signal, SignalKind};

use crate::{app::App, config::Config};

#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    validate: bool,
}

fn handle(app: &Arc<App>, message: Publish) {
    if message.retain {
        return;
    }

    let base = &app.config.base_topic;
    let Some(rest) = message.topic.strip_prefix(&format!("{base}/")) else {
        return;
    };

    let app = app.clone();
    if rest == "check" {
        tokio::spawn(async move { app.check().await });
    } else if let Some(id) = rest.strip_suffix("/set")
        && message.payload.as_ref() == b"install" {
            let id = id.to_string();
            tokio::spawn(async move { app.install(&id).await });
        }
}

async fn run(app: Arc<App>, client: AsyncClient, mut events: EventLoop) -> Result<()> {
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let base = app.config.base_topic.clone();
    let topics = [format!("{base}/check"), format!("{base}/+/set")];
    let mut first = true;
    loop {
        tokio::select! {
            _ = terminate.recv() => break,
            _ = interrupt.recv() => break,
            event = events.poll() => match event {
                Ok(Event::Incoming(Packet::ConnAck(_))) => {
                    eprintln!("connected to MQTT");
                    let (app, client, topics) = (app.clone(), client.clone(), topics.clone());
                    let startup = std::mem::take(&mut first);
                    tokio::spawn(async move {
                        for topic in topics {
                            if let Err(e) = client.subscribe(topic, QoS::AtLeastOnce).await {
                                eprintln!("subscribe failed: {e}");
                            }
                        }
                        if startup {
                            app.remove_unlisted().await;
                        }

                        if startup && app.config.schedule.check_on_start {
                            app.check().await;
                        } else {
                            app.republish().await;
                        }
                    });
                }
                Ok(Event::Incoming(Packet::Publish(message))) => handle(&app, message),
                Ok(_) => {}
                Err(e) => {
                    eprintln!("MQTT error: {e}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }

    let _ = client.try_publish(App::status_topic(&base), QoS::AtLeastOnce, true, "offline");
    let _ = client.try_disconnect();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while events.poll().await.is_ok() {}
    })
    .await;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    let config = Config::load(&args.config)?;
    if args.validate {
        let expr = &config.schedule.check;
            let next = config::parse_cron(expr)?.find_next_occurrence(&Local::now(), false)?;
            println!("check: '{expr}', next run {}", next.format("%Y-%m-%d %H:%M %Z"));
        println!("config is valid, {} apps", config.apps.len());
        return Ok(());
    }

    let mqtt = &config.mqtt;
    let client_id = format!("ha-docker-updates-checker-{}", std::process::id());
    let mut options = MqttOptions::new(client_id, &mqtt.host, mqtt.port);
    options.set_keep_alive(Duration::from_secs(mqtt.keep_alive));
    options.set_max_packet_size(256 * 1024, 256 * 1024);
    if !mqtt.username.is_empty() {
        options.set_credentials(&mqtt.username, &mqtt.password);
    }
    let status = App::status_topic(&config.base_topic);
    options.set_last_will(LastWill::new(status, "offline", QoS::AtLeastOnce, true));

    let (client, events) = AsyncClient::new(options, 128);
    let cron = config::parse_cron(&config.schedule.check)?;
    let app = Arc::new(App::new(config, client.clone()));

    let checker = app.clone();
    let timer = schedule::every(cron, move || {
        let app = checker.clone();
        async move { app.check().await }
    });
    tokio::spawn(async move {
        if let Err(e) = timer.await {
            eprintln!("scheduler stopped: {e:#}");
            std::process::exit(1);
        }
    });

    run(app, client, events).await
}
