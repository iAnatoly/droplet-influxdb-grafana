# Hydrific Droplet Water Monitoring (Local WebSockets → InfluxDB → Grafana)

A lightweight Python 3 telemetry pipeline that streams real-time water flow rate, delta/cumulative water usage (stored in native metric **and** US customary units), ultrasonic signal quality, cloud connectivity, and high/unusual flow leak alerts from a local **Hydrific Droplet** smart water sensor over its local TLS WebSocket API (`pydroplet`), writes them to **InfluxDB** (v1, v2, or v3 via the v2 compatibility write API), replicates them one-way to a cloud host, and visualizes them in **Grafana**.

Designed as a sibling to [`iAnatoly/enphase-influxdb-grafana`](https://github.com/iAnatoly/enphase-influxdb-grafana) for an outbound-only home LAN → edge InfluxDB → cloud Grafana architecture (or standalone via Docker Compose).

---

## Architecture

Telemetry stays **outbound-only** from the home LAN to your cloud host — no inbound firewall ports are opened on the home router:

```mermaid
flowchart LR
    subgraph HomeLAN["Home LAN (192.168.1.0/24 — No Inbound Ports)"]
        Droplet["Hydrific Droplet<br/>Local TLS WebSocket (:443/ws)<br/>'Home Assistant Core' API"]
        Collector["Collector Host (e.g. Raspberry Pi)<br/>droplet-collector.service<br/>pydroplet + Line Protocol, 10s flush"]
        Edge["Edge InfluxDB Host (192.168.1.10)<br/>InfluxDB 1.8 (droplet DB)<br/>Local Grafana + subscription"]
    end

    subgraph Cloud["Cloud Host (metrics.example.com)"]
        Nginx["Nginx Reverse Proxy<br/>TLS + IP-allowlisted POST /write"]
        CloudDB["InfluxDB 1.x<br/>127.0.0.1:8086 (droplet DB)"]
        Grafana["Grafana<br/>127.0.0.1:3000 -> /grafana/"]
    end

    Droplet -- "WSS :443/ws<br/>Authorization: <pairing code>" --> Collector
    Collector -- "POST /write (Line Protocol)<br/>user: droplet_write" --> Edge
    Edge -- "InfluxDB Subscription<br/>HTTPS POST https://metrics.example.com/write<br/>user: replicator" --> Nginx
    Nginx -- "Proxy POST /write" --> CloudDB
    Grafana -- "InfluxQL (read-only)<br/>user: droplet_grafana" --> CloudDB
```

---

## Design Choices & Rationale

### 1. Local WebSockets (`pydroplet` / "Home Assistant Core" Mode)
- **No MQTT broker needed:** Enabling **Home Assistant** in the Droplet mobile app starts a local TLS WebSocket server on port `443` authenticated with a pairing token (supporting up to 2 simultaneous clients, so it can coexist with Home Assistant if ever added).
- **Offline resilience:** Core flow rate, volume, and ultrasonic signal telemetry work strictly over LAN even if the internet drops (firmware `>= v1.4.4` requires no NTP or cloud access; high/unusual leak alert flags require Hydrific cloud connectivity and firmware `>= v1.4.0`).
- **Non-blocking InfluxDB flushes:** Droplet sends WebSocket PINGs every 10 seconds and closes the connection if no PONG arrives within 10 seconds. All HTTP POST writes to InfluxDB run via `asyncio.to_thread(...)` so a slow InfluxDB write never stalls WebSocket keepalives.

### 2. Ultrasonic Jitter Cancellation, Odometer Persistence & Buffering
- **Signed jitter carry-over:** Droplet reports incremental `volume` deltas in `mL` which can be tiny negative values (`±0.2 mL`) during zero-flow ultrasonic noise. `VolumeState.apply_delta()` absorbs small signed jitter in a bounded carry buffer (`MIN_CARRY_FLOOR_ML = -50.0 mL`) so idle oscillations cancel naturally without creating phantom positive drift or negative bars in Grafana, while still preserving the exact raw delta in `volume_delta_raw_ml`.
- **Persisted odometer:** Cumulative water usage (`volume_total_l`, `volume_total_gal`) is persisted atomically (`0600`) to `/var/lib/droplet-collector/state.json` every `STATE_SAVE_INTERVAL_SECONDS` (default `60s`) and on clean shutdown.
- **Transient outage buffer:** Up to `MAX_BUFFERED_POINTS` (default `1000` points ≈ ~2.7 hours at `10s` flush intervals) are retained in memory if the edge InfluxDB host reboots and flushed chronologically once InfluxDB recovers.
- **Urgent leak alert flushes:** Any transition in `high_leak` or `low_leak` bypasses the flush timer and writes immediately.
- **SD card / journal longevity:** Benign `pydroplet` idle `"Read timeout"` warnings are filtered out so idle overnight periods produce zero journal spam on the collector host.

### 3. Dual Units (Metric Native + US Customary)
Every online `droplet_water` point stores native metric fields (`flow_lpm`, `flow_max_lpm`, `volume_delta_ml`, `volume_delta_l`, `volume_total_l`) alongside exact US customary equivalents (`flow_gpm`, `flow_max_gpm`, `volume_delta_gal`, `volume_total_gal`, using `1 US gal = 3.785411784 L`). Both Grafana dashboards display US and metric units simultaneously with zero InfluxQL math workarounds.

---

## Collected Metrics Schema

Measurement: **`droplet_water`** (tag: `device`, e.g., `Droplet-ABCD`)

| Field | Type | Description |
|---|---|---|
| `flow_lpm` | float | Mean water flow rate over flush window (`L/min`, native) |
| `flow_max_lpm` | float | Peak water flow rate within flush window (`L/min`) |
| `flow_gpm` | float | Mean water flow rate (`US GPM`) |
| `flow_max_gpm` | float | Peak water flow rate (`US GPM`) |
| `volume_delta_ml` | float | Net non-negative water volume used in flush window (`mL`) |
| `volume_delta_raw_ml` | float | Raw signed delta reported by Droplet (`mL`) |
| `volume_delta_l` | float | Net water volume used in flush window (`L`) |
| `volume_delta_gal` | float | Net water volume used in flush window (`US gal`) |
| `volume_total_l` | float | Persisted cumulative odometer (`L`) |
| `volume_total_gal` | float | Persisted cumulative odometer (`US gal`) |
| `signal_quality` | string | `no_signal`, `initializing`, `weak_signal`, `strong_signal` |
| `signal_quality_code` | int | `0` = No Signal, `1` = Initializing, `2` = Weak, `3` = Strong |
| `server_status` | string | `connected`, `connecting`, `disconnected` |
| `server_connected` | int | `1` if connected to Hydrific servers, else `0` |
| `high_leak` | int | `1` if high-flow threshold exceeded, `0` if off (omitted if unknown) |
| `low_leak` | int | `1` if unusual/slow leak detected, `0` if off (omitted if unknown) |
| `leak_any` | int | `1` if either `high_leak` or `low_leak` is active, else `0` |
| `available` | int | `1` when Droplet WebSocket is connected, `0` on offline heartbeat |

---

## Deployment Guide

### Option A: Home LAN (Collector → Edge InfluxDB → Cloud Grafana)

#### 1. Enable Local WebSocket Access on Your Hydrific Droplet
1. Assign your Droplet a **static DHCP IP reservation** on your router (`192.168.1.1`) so its LAN IP never drifts.
2. In the **Droplet mobile app**, open **Menu → Droplet Settings → Smart Home Integrations → Home Assistant**.
3. Enable the integration and copy the **pairing code** (used as `DROPLET_TOKEN`).

#### 2. Provision the `droplet` Database & Replication (Cloud Host, then Edge Host)
Configure Nginx on your cloud host using [`deploy/nginx/influx-replication.conf`](deploy/nginx/influx-replication.conf) (if your cloud host already exposes `POST https://metrics.example.com/write` for other InfluxDB databases, no Nginx changes are needed — just create the `droplet` database, grant `replicator` write access, and add the edge subscription):

```bash
# On the cloud host (preserves an existing `replicator` password if already present;
# set REPLICATOR_PW as well if creating `replicator` for the first time):
read -rsp "Influx admin pw: " INFLUX_ADMIN_PW; echo
read -rsp "droplet_grafana pw: " GRAFANA_READ_PW; echo
export INFLUX_ADMIN_PW GRAFANA_READ_PW
./deploy/influxdb/setup-replication.sh cloud
unset INFLUX_ADMIN_PW GRAFANA_READ_PW

# On the edge InfluxDB host (pass the cloud host's `replicator` password):
read -rsp "Influx admin pw: " INFLUX_ADMIN_PW; echo
read -rsp "droplet_write pw: " DROPLET_WRITE_PW; echo
read -rsp "droplet_read pw: " DROPLET_READ_PW; echo
read -rsp "Replicator pw: " REPLICATOR_PW; echo
export INFLUX_ADMIN_PW DROPLET_WRITE_PW DROPLET_READ_PW REPLICATOR_PW
export CLOUD_DOMAIN="metrics.example.com"
./deploy/influxdb/setup-replication.sh edge
unset INFLUX_ADMIN_PW DROPLET_WRITE_PW DROPLET_READ_PW REPLICATOR_PW
```

#### 3. Install `droplet-collector.service` on Your Collector Host
```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin droplet
sudo install -d -m 0755 /opt/droplet-collector
sudo install -m 0755 collector/droplet_collector.py /opt/droplet-collector/droplet_collector.py
sudo install -m 0644 collector/requirements.txt /opt/droplet-collector/requirements.txt

# Create isolated Python venv with pydroplet
sudo python3 -m venv /opt/droplet-collector/venv
sudo /opt/droplet-collector/venv/bin/pip install --no-cache-dir -r /opt/droplet-collector/requirements.txt

# Configure secrets (0600 root:root)
sudo install -d -m 0750 -o root -g root /etc/droplet-collector
sudo cp .env.example /etc/droplet-collector/env
sudo chown root:root /etc/droplet-collector/env
sudo chmod 0600 /etc/droplet-collector/env
# Edit /etc/droplet-collector/env:
#   DROPLET_HOST=<DROPLET_STATIC_IP>
#   DROPLET_TOKEN=<PAIRING_CODE>
#   INFLUXDB_VERSION=1
#   INFLUXDB_URL=http://192.168.1.10:8086
#   INFLUXDB_DB=droplet
#   INFLUXDB_USERNAME=droplet_write
#   INFLUXDB_PASSWORD=<DROPLET_WRITE_PW>

sudo cp deploy/systemd/droplet-collector.service /etc/systemd/system/droplet-collector.service
sudo systemctl daemon-reload
sudo systemctl enable --now droplet-collector.service
sudo journalctl -u droplet-collector.service -f
```

#### 4. Provision the Datasource & Dashboard in Grafana (Cloud & Optional Local Edge)
```bash
# On the cloud host:
sudo cp grafana/provisioning/datasources/influxdb-v1-influxql.yaml.example \
  /etc/grafana/provisioning/datasources/droplet.yaml
# Replace REPLACE_WITH_DROPLET_GRAFANA_PASSWORD inside droplet.yaml
sudo chown root:grafana /etc/grafana/provisioning/datasources/droplet.yaml
sudo chmod 0640 /etc/grafana/provisioning/datasources/droplet.yaml

sudo install -d -m 0750 -o root -g grafana /var/lib/grafana/dashboards
sudo install -m 0640 -o root -g grafana grafana/dashboards/droplet-water-influxql.json \
  /var/lib/grafana/dashboards/droplet-water.json

# Optional: provision Unified Alerting rules (high/slow leak, continuous flow, signal quality, offline/stale)
sudo install -m 0640 -o root -g grafana grafana/provisioning/alerting/droplet-alerts.yaml.example \
  /etc/grafana/provisioning/alerting/droplet.yaml

sudo systemctl restart grafana-server
```

*(Alternatively, import [`grafana/dashboards/droplet-water-influxql.json`](grafana/dashboards/droplet-water-influxql.json) via **Dashboards → New → Import** in Grafana and select the `droplet` datasource and your local IANA timezone, e.g. `America/Los_Angeles` or `UTC`.)*

---

### Option B: Docker Compose (Standalone Collector or Local InfluxDB v2 + Grafana)

1. Copy `.env.example` to `.env` and fill in `DROPLET_HOST`, `DROPLET_TOKEN`, and your InfluxDB settings.
2. Run just the collector against an existing InfluxDB:
   ```bash
   docker compose up -d --build droplet-collector
   ```
   Or start a self-contained local InfluxDB 2.7 + Grafana 11.4 stack (set `INFLUXDB_VERSION=2`, `INFLUXDB_URL=http://influxdb:8086`, and passwords in `.env`):
   ```bash
   docker compose --profile full-stack up -d --build
   ```

---

## Development & Testing

```bash
python3 -m venv .venv
.venv/bin/pip install -r collector/requirements.txt
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=collector .venv/bin/python -m unittest discover -s collector -v
python3 -m json.tool grafana/dashboards/droplet-water-influxql.json >/dev/null
python3 -m json.tool grafana/dashboards/droplet-water-flux.json >/dev/null
bash -n deploy/influxdb/setup-replication.sh
```

---

## License

[MIT](LICENSE)
