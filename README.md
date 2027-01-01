# ha-docker-updates-checker

Shows Docker Compose image updates in Home Assistant over MQTT, and installs them on request.

- One `update` entity per app in your config, listing the outdated services by digest
- **Install** runs `docker compose pull` and `up -d --no-deps` for those services, with a progress bar
- Containers that share the network of an updated one (`network_mode: service:x` or `container:x`) are reconnected, including those from other compose projects
- **Check for updates** button for an immediate check
- Checks on a cron schedule, and sleeps in between

## Requirements

- Debian with Docker, the Compose plugin and the Buildx plugin (`docker buildx version`)
- MQTT broker, and the MQTT integration in Home Assistant

## 1. Build

No Rust installation is needed. Run this in the project folder:

```bash
docker run --rm -v "$PWD":/src -w /src rust:1-bookworm cargo build --release
```

With Rust already installed (rustup, current stable), `cargo build --release` works too.

## 2. Install

```bash
sudo install -m 755 target/release/ha-docker-updates-checker /usr/local/bin/
sudo install -d -m 700 /etc/ha-docker-updates-checker
sudo install -m 600 config.example.json /etc/ha-docker-updates-checker/config.json
sudo nano /etc/ha-docker-updates-checker/config.json    # set the password, check the apps
sudo ha-docker-updates-checker --config /etc/ha-docker-updates-checker/config.json --validate
sudo cp ha-docker-updates-checker.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now ha-docker-updates-checker
journalctl -u ha-docker-updates-checker -f
```

The service runs as root, so it can use Docker and root's `docker login` for private registries.

## Configuration

```json
{
  "mqtt": { "host": "mqtt.lan", "port": 1883, "username": "mqtt", "password": "CHANGE_ME" },
  "schedule": { "check": "0 */6 * * *", "check_on_start": true },
  "apps": [
    { "name": "Home Assistant", "path": "/mnt/disks/nvme0/applications/homeassistant" }
  ]
}
```

| Field | Default | Meaning |
|---|---|---|
| `mqtt.host` | required | Broker address |
| `mqtt.port` | `1883` | Broker port (plain MQTT, no TLS) |
| `mqtt.username`, `mqtt.password` | empty | Broker login |
| `mqtt.keep_alive` | `300` | Seconds between MQTT pings, `0` turns them off |
| `schedule.check` | `0 */6 * * *` | When to ask the registries for new images |
| `schedule.check_on_start` | `true` | Also check when the service starts |
| `apps[].name` | required | Name in Home Assistant |
| `apps[].path` | required | Folder with the compose file |
| `base_topic` | `ha_docker_updates_checker` | Prefix for MQTT topics |
| `discovery_prefix` | `homeassistant` | Home Assistant discovery prefix |
| `state_file` | `/var/lib/ha-docker-updates-checker/state.json` | Pending updates |

Restart after changes: `sudo systemctl restart ha-docker-updates-checker`.

### Schedule format

Five cron fields in the server's local time: `minute hour day month weekday`.

| Expression | Runs |
|---|---|
| `0 */6 * * *` | Every 6 hours |
| `30 4 * * *` | Daily at 04:30 |
| `0 3 * * 1` | Mondays at 03:00 |
| `0 9,21 * * *` | At 09:00 and 21:00 |

`--validate` prints the next run.

## Notes

- Reconnecting usually recreates the dependent from its compose files, so pending edits there are applied too. A restart is enough only if Docker kept the parent's name rather than its ID.
- A dependent started by plain `docker run` usually cannot be reconnected; the log names it.
- Stopped dependents are left alone.
- A manual `docker compose pull && up -d` shows up in Home Assistant after the next check. Press **Check for updates** to see it at once.
- While idle, the process wakes only for the MQTT ping. The schedule uses a Linux `timerfd`, so it follows clock changes and suspend without polling.
- With `keep_alive: 0` there are no periodic wakeups at all. A silently lost connection (broker power cut, network failure) may then go unnoticed, and buttons stop working until the service is restarted.
- An app appears only while it has running containers.
- With several services, the installed and latest versions are combined hashes.
- Home Assistant cuts the update list at 255 characters.
- Updates stay within the tag in the compose file.
- Locally built images and images pinned by digest are not checked.
- The progress bar counts image layers (0-90%), then shows 95% while containers are recreated.
- Registry checks may count toward Docker Hub rate limits, so avoid very frequent schedules.
- Anyone who can publish to the broker can trigger an update, so require a password.
