#!/usr/bin/env python3
"""Hydrific Droplet -> InfluxDB collector (local WebSockets via pydroplet).

Connects to a local Hydrific Droplet smart water sensor over its local TLS
WebSocket API ("Home Assistant Core" mode on port 443) using `pydroplet`,
tracks real-time flow rate, delta/cumulative volume in both metric (L/min, mL,
L) and US customary (GPM, gal) units, ultrasonic signal quality, Hydrific
server connectivity, and high/unusual flow leak alerts, and writes points to
InfluxDB (v1, v2, or v3 via the v2 write API) using native Line Protocol.
"""

from __future__ import annotations

import asyncio
import base64
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import signal
import ssl
import sys
import tempfile
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

import aiohttp
from pydroplet import droplet as pydroplet_mod

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("droplet-collector")

LITERS_PER_US_GALLON = 3.785411784
MAX_HTTP_RESPONSE_BYTES = 10 * 1024 * 1024  # 10 MiB safety cap
MIN_CARRY_FLOOR_ML = -50.0  # Prevents large negative glitches from masking future real usage

SIGNAL_QUALITY_CODES: dict[str, int] = {
    "no_signal": 0,
    "initializing": 1,
    "weak_signal": 2,
    "strong_signal": 3,
}


class _PydropletNoiseFilter(logging.Filter):
    """Suppress benign idle read-timeout warnings from pydroplet to protect Pi SD cards."""

    def filter(self, record: logging.LogRecord) -> bool:
        return "Read timeout" not in record.getMessage()


def _normalize_host(raw: str) -> str:
    """Normalize DROPLET_HOST to hostname or IP (stripping optional scheme/slash)."""
    host = raw.strip()
    if "://" in host:
        parsed = urllib.parse.urlparse(host)
        if parsed.scheme not in ("http", "https", "ws", "wss") or not parsed.hostname:
            raise ValueError(f"Invalid DROPLET_HOST URL: {raw!r}")
        host = parsed.hostname
    else:
        host = host.rstrip("/")
        if host.startswith("[") and host.endswith("]"):
            host = host[1:-1]
    if not host or any(c in host for c in (" ", "\t", "\r", "\n", "/", "?", "#", "@")):
        raise ValueError(f"Invalid DROPLET_HOST value: {raw!r}")
    return host


def _validate_http_url(raw: str, name: str) -> str:
    url = raw.strip().rstrip("/")
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"{name} must be a valid http:// or https:// URL")
    return url


def _sanitize_url_for_log(url: str) -> str:
    """Strip any embedded username/password from a URL before logging."""
    parsed = urllib.parse.urlsplit(url)
    if parsed.username or parsed.password:
        host = parsed.hostname or ""
        if ":" in host:
            host = f"[{host}]"
        netloc = f"{host}:{parsed.port}" if parsed.port else host
        return urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
    return url


@dataclass
class Config:
    droplet_host: str
    droplet_token: str
    droplet_port: int = 443
    droplet_device_id: str = ""

    flush_interval_seconds: int = 10
    reconnect_delay_seconds: int = 5
    ws_read_timeout_seconds: int = 60
    request_timeout_seconds: int = 10
    state_path: str = "/var/lib/droplet-collector/state.json"
    state_save_interval_seconds: int = 60
    max_buffered_points: int = 1000
    emit_offline_heartbeats: bool = True

    influx_version: int = 1
    influx_url: str = "http://localhost:8086"
    # InfluxDB v2 / v3 (v2 compatibility write API) settings
    influx_token: str = ""
    influx_org: str = "home"
    influx_bucket: str = "water"
    # InfluxDB v1 settings
    influx_db: str = "droplet"
    influx_username: str = ""
    influx_password: str = ""

    def __post_init__(self) -> None:
        self.droplet_host = _normalize_host(self.droplet_host)
        if not self.droplet_token:
            raise ValueError("DROPLET_TOKEN is required (pairing code from the Droplet app)")
        if not (1 <= self.droplet_port <= 65535):
            raise ValueError("DROPLET_PORT must be between 1 and 65535")
        self.influx_url = _validate_http_url(self.influx_url, "INFLUXDB_URL")
        if self.flush_interval_seconds < 1:
            raise ValueError("FLUSH_INTERVAL_SECONDS must be >= 1")
        if self.reconnect_delay_seconds < 1:
            raise ValueError("RECONNECT_DELAY_SECONDS must be >= 1")
        if self.ws_read_timeout_seconds < 5:
            raise ValueError("WS_READ_TIMEOUT_SECONDS must be >= 5")
        if self.request_timeout_seconds < 1:
            raise ValueError("REQUEST_TIMEOUT_SECONDS must be >= 1")
        if self.state_save_interval_seconds < 1:
            raise ValueError("STATE_SAVE_INTERVAL_SECONDS must be >= 1")
        if self.max_buffered_points < 1:
            raise ValueError("MAX_BUFFERED_POINTS must be >= 1")

    @classmethod
    def from_env(cls) -> "Config":
        droplet_host = os.getenv("DROPLET_HOST", "").strip()
        if not droplet_host:
            raise ValueError("DROPLET_HOST is required (e.g. 192.168.1.xxx)")
        droplet_token = os.getenv("DROPLET_TOKEN", "").strip()
        if not droplet_token:
            raise ValueError("DROPLET_TOKEN is required (pairing code from Droplet mobile app)")

        return cls(
            droplet_host=droplet_host,
            droplet_token=droplet_token,
            droplet_port=int(os.getenv("DROPLET_PORT", "443")),
            droplet_device_id=os.getenv("DROPLET_DEVICE_ID", "").strip(),
            flush_interval_seconds=int(os.getenv("FLUSH_INTERVAL_SECONDS", "10")),
            reconnect_delay_seconds=int(os.getenv("RECONNECT_DELAY_SECONDS", "5")),
            ws_read_timeout_seconds=int(os.getenv("WS_READ_TIMEOUT_SECONDS", "60")),
            request_timeout_seconds=int(os.getenv("REQUEST_TIMEOUT_SECONDS", "10")),
            state_path=os.getenv(
                "STATE_PATH", "/var/lib/droplet-collector/state.json"
            ).strip(),
            state_save_interval_seconds=int(os.getenv("STATE_SAVE_INTERVAL_SECONDS", "60")),
            max_buffered_points=int(os.getenv("MAX_BUFFERED_POINTS", "1000")),
            emit_offline_heartbeats=os.getenv("EMIT_OFFLINE_HEARTBEATS", "true").lower()
            in ("1", "true", "yes"),
            influx_version=int(os.getenv("INFLUXDB_VERSION", "1")),
            influx_url=os.getenv("INFLUXDB_URL", "http://localhost:8086"),
            influx_token=os.getenv("INFLUXDB_TOKEN", "").strip(),
            influx_org=os.getenv("INFLUXDB_ORG", "home").strip(),
            influx_bucket=os.getenv("INFLUXDB_BUCKET", "water").strip(),
            influx_db=os.getenv("INFLUXDB_DB", "droplet").strip(),
            influx_username=os.getenv("INFLUXDB_USERNAME", "").strip(),
            influx_password=os.getenv("INFLUXDB_PASSWORD", "").strip(),
        )


def _http_request(
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    data: bytes | None = None,
    timeout: int = 10,
    verify_ssl: bool = True,
    max_bytes: int = MAX_HTTP_RESPONSE_BYTES,
) -> tuple[int, bytes]:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"Unsupported URL scheme: {parsed.scheme!r}")
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    context: ssl.SSLContext | None = None
    if parsed.scheme == "https" and not verify_ssl:
        context = ssl._create_unverified_context()
    with urllib.request.urlopen(req, timeout=timeout, context=context) as resp:
        body = resp.read(max_bytes + 1)
        if len(body) > max_bytes:
            raise RuntimeError(f"HTTP response exceeded {max_bytes} byte limit")
        return resp.status, body


def _strip_newlines_and_trailing_backslash(value: str) -> str:
    cleaned = value.replace("\r", "").replace("\n", "")
    return cleaned.rstrip("\\")


def _escape_measurement(name: str) -> str:
    cleaned = _strip_newlines_and_trailing_backslash(name)
    if not cleaned:
        raise ValueError("Measurement name cannot be empty")
    return cleaned.replace(",", "\\,").replace(" ", "\\ ")


def _escape_key_or_tag(value: str) -> str:
    cleaned = _strip_newlines_and_trailing_backslash(value)
    return cleaned.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def _format_field_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return f"{value}i"
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Non-finite float value cannot be serialized: {value!r}")
        return repr(value)
    escaped = (
        str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\r", "")
        .replace("\n", "\\n")
    )
    return f'"{escaped}"'


@dataclass
class MetricRecord:
    measurement: str
    tags: dict[str, str] = field(default_factory=dict)
    fields: dict[str, float | int | str] = field(default_factory=dict)
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def to_line_protocol(self) -> str:
        if not self.fields:
            raise ValueError(f"MetricRecord {self.measurement!r} has no fields to serialize")
        meas = _escape_measurement(self.measurement)
        if self.tags:
            tag_items: list[str] = []
            for k, v in sorted(self.tags.items()):
                ek = _escape_key_or_tag(str(k))
                ev = _escape_key_or_tag(str(v))
                if ek and ev:
                    tag_items.append(f"{ek}={ev}")
            header = f"{meas},{','.join(tag_items)}" if tag_items else meas
        else:
            header = meas

        field_part = ",".join(
            f"{_escape_key_or_tag(k)}={_format_field_value(v)}"
            for k, v in sorted(self.fields.items())
        )
        epoch_sec = int(self.timestamp.timestamp())
        return f"{header} {field_part} {epoch_sec}"


class InfluxWriter:
    """Writes MetricRecords to InfluxDB v2/v3 (v2 write API) or InfluxDB v1 over HTTP Line Protocol."""

    def __init__(self, config: Config) -> None:
        self.config = config
        if config.influx_version in (2, 3):
            if not config.influx_token:
                raise ValueError("INFLUXDB_TOKEN is required when INFLUXDB_VERSION is 2 or 3")
        elif config.influx_version == 1:
            if not config.influx_db:
                raise ValueError("INFLUXDB_DB is required when INFLUXDB_VERSION=1")
        else:
            raise ValueError(
                f"Unsupported INFLUXDB_VERSION: {config.influx_version} (expected 1, 2, or 3)"
            )

    def write(self, records: list[MetricRecord]) -> None:
        if not records:
            return
        lines = [r.to_line_protocol() for r in records if r.fields]
        if not lines:
            return
        payload = "\n".join(lines).encode("utf-8")

        headers = {"Content-Type": "text/plain; charset=utf-8"}
        if self.config.influx_version in (2, 3):
            query = urllib.parse.urlencode(
                {
                    "org": self.config.influx_org,
                    "bucket": self.config.influx_bucket,
                    "precision": "s",
                }
            )
            url = f"{self.config.influx_url}/api/v2/write?{query}"
            headers["Authorization"] = f"Token {self.config.influx_token}"
        else:
            query = urllib.parse.urlencode({"db": self.config.influx_db, "precision": "s"})
            url = f"{self.config.influx_url}/write?{query}"
            if self.config.influx_username:
                raw_auth = f"{self.config.influx_username}:{self.config.influx_password}".encode(
                    "utf-8"
                )
                headers["Authorization"] = f"Basic {base64.b64encode(raw_auth).decode('ascii')}"

        try:
            _http_request(
                url,
                method="POST",
                headers=headers,
                data=payload,
                timeout=self.config.request_timeout_seconds,
                verify_ssl=True,
            )
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read(512).decode("utf-8", errors="replace").strip()
            except Exception:
                pass
            raise RuntimeError(
                f"InfluxDB write failed (HTTP {exc.code}): {detail or exc.reason}"
            ) from exc

    def close(self) -> None:
        pass


@dataclass
class VolumeState:
    """Persisted cumulative volume odometer and signed jitter carry-over buffer."""

    total_volume_ml: float = 0.0
    carry_ml: float = 0.0
    device_id: str = ""

    @classmethod
    def load(cls, path: str) -> "VolumeState":
        state_file = Path(path)
        if not state_file.is_file() or state_file.is_symlink():
            return cls()
        try:
            raw = json.loads(state_file.read_text(encoding="utf-8"))
            total_ml = float(raw.get("total_volume_ml", 0.0))
            carry_ml = float(raw.get("carry_ml", 0.0))
            device_id = str(raw.get("device_id", "")).strip()
            if not math.isfinite(total_ml) or total_ml < 0.0:
                total_ml = 0.0
            if not math.isfinite(carry_ml):
                carry_ml = 0.0
            return cls(total_volume_ml=total_ml, carry_ml=carry_ml, device_id=device_id)
        except Exception as exc:
            logger.warning("Could not load state from %s (%s); starting fresh.", path, exc)
            return cls()

    def save(self, path: str) -> None:
        """Atomically persist state JSON with 0600 permissions."""
        if not path:
            return
        tmp_path: str | None = None
        try:
            state_file = Path(path)
            state_file.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps(
                {
                    "total_volume_ml": round(self.total_volume_ml, 3),
                    "carry_ml": round(self.carry_ml, 3),
                    "device_id": self.device_id,
                    "updated_utc": datetime.now(timezone.utc).isoformat(),
                },
                indent=2,
            )
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=str(state_file.parent),
                prefix=".droplet_state_",
                suffix=".tmp",
                delete=False,
            ) as fh:
                tmp_path = fh.name
                os.chmod(tmp_path, 0o600)
                fh.write(payload)
            os.replace(tmp_path, state_file)
            os.chmod(state_file, 0o600)
        except OSError as exc:
            logger.warning("Could not save state to %s: %s", path, exc)
            if tmp_path:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    def apply_delta(self, raw_delta_ml: float) -> float:
        """Apply a raw signed mL delta and return the net non-negative volume emitted.

        Ultrasonic flow sensors can report tiny +/- jitter (e.g. +0.2 mL / -0.2 mL)
        at zero flow. Accumulating into `carry_ml` lets jitter cancel naturally
        without creating phantom positive consumption or negative usage bars.
        """
        if not math.isfinite(raw_delta_ml):
            return 0.0

        combined = self.carry_ml + raw_delta_ml
        if combined > 0.0:
            emitted_ml = combined
            self.carry_ml = 0.0
            self.total_volume_ml += emitted_ml
            return emitted_ml

        self.carry_ml = max(MIN_CARRY_FLOOR_ML, combined)
        return 0.0


def build_water_record(
    *,
    device_tag: str,
    available: bool,
    flow_lpm: float | None,
    flow_max_lpm: float | None,
    volume_delta_ml: float,
    volume_delta_raw_ml: float,
    volume_total_ml: float,
    signal_quality: str | None,
    server_status: str | None,
    high_leak: bool | None,
    low_leak: bool | None,
    now: datetime | None = None,
) -> MetricRecord:
    """Build a normalized `droplet_water` MetricRecord with both metric and US units."""
    ts = now or datetime.now(timezone.utc)
    fields: dict[str, float | int | str] = {
        "available": 1 if available else 0,
    }

    if available:
        safe_flow = max(0.0, float(flow_lpm)) if flow_lpm is not None and math.isfinite(flow_lpm) else 0.0
        safe_max = (
            max(safe_flow, float(flow_max_lpm))
            if flow_max_lpm is not None and math.isfinite(flow_max_lpm)
            else safe_flow
        )

        delta_ml = max(0.0, float(volume_delta_ml)) if math.isfinite(volume_delta_ml) else 0.0
        raw_ml = float(volume_delta_raw_ml) if math.isfinite(volume_delta_raw_ml) else 0.0
        total_ml = max(0.0, float(volume_total_ml)) if math.isfinite(volume_total_ml) else 0.0

        delta_l = delta_ml / 1000.0
        total_l = total_ml / 1000.0

        fields["flow_lpm"] = round(safe_flow, 4)
        fields["flow_max_lpm"] = round(safe_max, 4)
        fields["flow_gpm"] = round(safe_flow / LITERS_PER_US_GALLON, 4)
        fields["flow_max_gpm"] = round(safe_max / LITERS_PER_US_GALLON, 4)

        fields["volume_delta_ml"] = round(delta_ml, 3)
        fields["volume_delta_raw_ml"] = round(raw_ml, 3)
        fields["volume_delta_l"] = round(delta_l, 6)
        fields["volume_delta_gal"] = round(delta_l / LITERS_PER_US_GALLON, 6)

        fields["volume_total_l"] = round(total_l, 4)
        fields["volume_total_gal"] = round(total_l / LITERS_PER_US_GALLON, 4)

        if signal_quality:
            fields["signal_quality"] = signal_quality
            if signal_quality in SIGNAL_QUALITY_CODES:
                fields["signal_quality_code"] = SIGNAL_QUALITY_CODES[signal_quality]

        if server_status:
            fields["server_status"] = server_status
            fields["server_connected"] = 1 if server_status == "connected" else 0

        if high_leak is not None:
            fields["high_leak"] = 1 if high_leak else 0
        if low_leak is not None:
            fields["low_leak"] = 1 if low_leak else 0
        if high_leak is not None or low_leak is not None:
            fields["leak_any"] = 1 if (bool(high_leak) or bool(low_leak)) else 0

    return MetricRecord(
        measurement="droplet_water",
        tags={"device": device_tag},
        fields=fields,
        timestamp=ts,
    )


class DropletCollector:
    """Streams telemetry from a local Hydrific Droplet and flushes batches to InfluxDB."""

    def __init__(self, config: Config, writer: InfluxWriter) -> None:
        self.config = config
        self.writer = writer
        self.state = VolumeState.load(config.state_path)
        self._flow_samples: list[float] = []
        self._last_leak_state: tuple[bool | None, bool | None] = (None, None)
        self._urgent_flush = asyncio.Event()
        self._buffer: deque[MetricRecord] = deque(maxlen=config.max_buffered_points)
        self._last_state_save = time.monotonic()
        self._logged_metadata = False
        self._last_available: bool | None = None

    def resolve_device_tag(self, dev: pydroplet_mod.Droplet) -> str:
        if self.config.droplet_device_id:
            return self.config.droplet_device_id
        discovered = dev.get_device_id().strip()
        if discovered:
            self.state.device_id = discovered
            return discovered
        if self.state.device_id:
            return self.state.device_id
        return self.config.droplet_host

    def on_droplet_update(self, dev: pydroplet_mod.Droplet) -> None:
        """Synchronous callback invoked by pydroplet on state/availability changes."""
        available = dev.get_availability()
        if available != self._last_available:
            self._last_available = available
            if available:
                logger.info("Connected to Hydrific Droplet at %s:%d", self.config.droplet_host, self.config.droplet_port)
            else:
                logger.warning("Hydrific Droplet at %s:%d became unavailable.", self.config.droplet_host, self.config.droplet_port)
                self._urgent_flush.set()

        if not self._logged_metadata and dev.version_info_available():
            self._logged_metadata = True
            logger.info(
                "Droplet metadata: id=%s model=%s firmware=%s serial=%s",
                dev.get_device_id(),
                dev.get_model(),
                dev.get_fw_version(),
                dev.get_sn(),
            )

        if available:
            flow = dev.get_flow_rate()
            if isinstance(flow, (int, float)) and math.isfinite(flow):
                self._flow_samples.append(max(0.0, float(flow)))

            leak_state = (dev.get_high_leak(), dev.get_low_leak())
            if leak_state != self._last_leak_state:
                if self._last_leak_state != (None, None):
                    logger.warning(
                        "Droplet leak alert state changed: high_leak=%s low_leak=%s",
                        leak_state[0],
                        leak_state[1],
                    )
                    self._urgent_flush.set()
                self._last_leak_state = leak_state

    def snapshot_record(
        self,
        dev: pydroplet_mod.Droplet,
        now: datetime | None = None,
    ) -> MetricRecord | None:
        """Drain current flush-window samples and construct the next MetricRecord."""
        available = dev.get_availability()
        device_tag = self.resolve_device_tag(dev)

        if not available:
            self._flow_samples.clear()
            if not self.config.emit_offline_heartbeats:
                return None
            return build_water_record(
                device_tag=device_tag,
                available=False,
                flow_lpm=None,
                flow_max_lpm=None,
                volume_delta_ml=0.0,
                volume_delta_raw_ml=0.0,
                volume_total_ml=self.state.total_volume_ml,
                signal_quality=None,
                server_status=None,
                high_leak=None,
                low_leak=None,
                now=now,
            )

        raw_delta_ml = float(dev.get_volume_delta())
        emitted_delta_ml = self.state.apply_delta(raw_delta_ml)

        if self._flow_samples:
            flow_lpm = sum(self._flow_samples) / len(self._flow_samples)
            flow_max_lpm = max(self._flow_samples)
            self._flow_samples.clear()
        else:
            current_flow = max(0.0, float(dev.get_flow_rate()))
            flow_lpm = current_flow
            flow_max_lpm = current_flow

        return build_water_record(
            device_tag=device_tag,
            available=True,
            flow_lpm=flow_lpm,
            flow_max_lpm=flow_max_lpm,
            volume_delta_ml=emitted_delta_ml,
            volume_delta_raw_ml=raw_delta_ml,
            volume_total_ml=self.state.total_volume_ml,
            signal_quality=dev.get_signal_quality(),
            server_status=dev.get_server_status(),
            high_leak=dev.get_high_leak(),
            low_leak=dev.get_low_leak(),
            now=now,
        )

    async def flush_once(self, dev: pydroplet_mod.Droplet) -> int:
        """Snapshot telemetry and flush buffered + current points to InfluxDB off the event loop."""
        record = self.snapshot_record(dev)
        if record is not None:
            self._buffer.append(record)

        if not self._buffer:
            return 0

        batch = list(self._buffer)
        try:
            # Offload blocking HTTP POST so the asyncio loop always responds to Droplet PINGs
            await asyncio.to_thread(self.writer.write, batch)
            self._buffer.clear()
        except Exception as exc:
            logger.error(
                "InfluxDB write failed (%s); retaining %d buffered point(s).",
                exc,
                len(self._buffer),
            )
            return 0

        now_mono = time.monotonic()
        if (now_mono - self._last_state_save) >= self.config.state_save_interval_seconds:
            self.state.save(self.config.state_path)
            self._last_state_save = now_mono

        return len(batch)

    async def run(self, stop_event: asyncio.Event) -> None:
        pydroplet_logger = logging.getLogger("pydroplet")
        pydroplet_logger.addFilter(_PydropletNoiseFilter())

        logger.info(
            "Starting Hydrific Droplet collector: wss://%s:%d/ws -> InfluxDB v%s (%s) flush=%ss",
            self.config.droplet_host,
            self.config.droplet_port,
            self.config.influx_version,
            _sanitize_url_for_log(self.config.influx_url),
            self.config.flush_interval_seconds,
        )

        async with aiohttp.ClientSession() as session:
            dev = pydroplet_mod.Droplet(
                host=self.config.droplet_host,
                session=session,
                token=self.config.droplet_token,
                port=self.config.droplet_port,
                logger=pydroplet_logger,
            )
            dev.timeout = float(self.config.ws_read_timeout_seconds)

            listen_task = asyncio.create_task(
                dev.listen_forever(
                    self.config.reconnect_delay_seconds,
                    lambda _arg: self.on_droplet_update(dev),
                )
            )
            try:
                while not stop_event.is_set():
                    stop_waiter = asyncio.create_task(stop_event.wait())
                    urgent_waiter = asyncio.create_task(self._urgent_flush.wait())
                    done, pending = await asyncio.wait(
                        {stop_waiter, urgent_waiter},
                        timeout=self.config.flush_interval_seconds,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    self._urgent_flush.clear()

                    if stop_event.is_set():
                        break

                    count = await self.flush_once(dev)
                    if count > 0:
                        logger.debug("Flushed %d record(s) to InfluxDB.", count)
            finally:
                logger.info("Flushing final telemetry and stopping Droplet listener...")
                # Best-effort final flush while still online so no last-second volume delta is lost
                try:
                    if dev.get_availability():
                        await self.flush_once(dev)
                except Exception as exc:
                    logger.warning("Final flush failed during shutdown: %s", exc)
                await dev.stop_listening()
                listen_task.cancel()
                try:
                    await listen_task
                except asyncio.CancelledError:
                    pass
                self.state.save(self.config.state_path)
                self.writer.close()
                logger.info("Collector stopped.")


async def _async_main() -> int:
    config = Config.from_env()
    writer = InfluxWriter(config)
    collector = DropletCollector(config, writer)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handle_stop(signum: int) -> None:
        logger.info("Received signal %s, shutting down...", signum)
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_stop, sig)
        except NotImplementedError:
            signal.signal(sig, lambda s, _f: _handle_stop(s))

    await collector.run(stop_event)
    return 0


def main() -> int:
    try:
        return asyncio.run(_async_main())
    except KeyboardInterrupt:
        return 0
    except Exception as exc:
        logger.error("Fatal error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
