"""Unit and mock TLS WebSocket integration tests for droplet_collector.py."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import ssl
import subprocess
import tempfile
import unittest
from unittest import mock

import aiohttp
from aiohttp import web

import droplet_collector as dc


class TestConfigAndValidation(unittest.TestCase):
    def test_normalize_host_strips_scheme_and_slashes(self) -> None:
        self.assertEqual(dc._normalize_host("192.168.1.42"), "192.168.1.42")
        self.assertEqual(dc._normalize_host("wss://192.168.1.42:443/ws"), "192.168.1.42")
        self.assertEqual(dc._normalize_host("https://droplet.local/"), "droplet.local")
        with self.assertRaises(ValueError):
            dc._normalize_host("bad host/path")

    def test_config_requires_host_and_token(self) -> None:
        with mock.patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(ValueError):
                dc.Config.from_env()
        with mock.patch.dict("os.environ", {"DROPLET_HOST": "192.168.1.42"}, clear=True):
            with self.assertRaises(ValueError):
                dc.Config.from_env()

    def test_sanitize_url_for_log(self) -> None:
        self.assertEqual(
            dc._sanitize_url_for_log("https://user:secret@metrics.example.com:8086/write"),
            "https://metrics.example.com:8086/write",
        )


class TestVolumeStateAndLineProtocol(unittest.TestCase):
    def test_carry_over_cancels_ultrasonic_jitter(self) -> None:
        state = dc.VolumeState()
        # Small negative noise followed by matching positive noise cancels out cleanly
        self.assertEqual(state.apply_delta(-0.3), 0.0)
        self.assertAlmostEqual(state.carry_ml, -0.3)
        self.assertEqual(state.apply_delta(0.3), 0.0)
        self.assertAlmostEqual(state.carry_ml, 0.0)
        self.assertEqual(state.total_volume_ml, 0.0)

        # Real positive flow adds to odometer
        emitted = state.apply_delta(3785.411784)
        self.assertAlmostEqual(emitted, 3785.411784, places=4)
        self.assertAlmostEqual(state.total_volume_ml, 3785.411784, places=4)

    def test_carry_floor_prevents_large_negative_masking(self) -> None:
        state = dc.VolumeState()
        self.assertEqual(state.apply_delta(-500.0), 0.0)
        self.assertEqual(state.carry_ml, dc.MIN_CARRY_FLOOR_ML)
        # Future 100 mL real draw still emits 50 mL rather than staying stuck at -400
        self.assertAlmostEqual(state.apply_delta(100.0), 50.0)

    def test_state_atomic_save_and_reload(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            path = str(Path(tmpdir) / "state.json")
            state = dc.VolumeState(total_volume_ml=12345.6, carry_ml=-0.25, device_id="Droplet-F674")
            state.save(path)

            reloaded = dc.VolumeState.load(path)
            self.assertAlmostEqual(reloaded.total_volume_ml, 12345.6, places=2)
            self.assertAlmostEqual(reloaded.carry_ml, -0.25, places=2)
            self.assertEqual(reloaded.device_id, "Droplet-F674")
            mode = Path(path).stat().st_mode & 0o777
            self.assertEqual(mode, 0o600)

    def test_build_water_record_dual_units_and_line_protocol(self) -> None:
        ts = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
        rec = dc.build_water_record(
            device_tag="Droplet-ABCD",
            available=True,
            flow_lpm=3.785411784,
            flow_max_lpm=7.570823568,
            volume_delta_ml=3785.411784,
            volume_delta_raw_ml=3785.411784,
            volume_total_ml=37854.11784,
            signal_quality="strong_signal",
            server_status="connected",
            high_leak=False,
            low_leak=True,
            now=ts,
        )
        self.assertAlmostEqual(rec.fields["flow_gpm"], 1.0, places=4)
        self.assertAlmostEqual(rec.fields["flow_max_gpm"], 2.0, places=4)
        self.assertAlmostEqual(rec.fields["volume_delta_l"], 3.785412, places=5)
        self.assertAlmostEqual(rec.fields["volume_delta_gal"], 1.0, places=5)
        self.assertAlmostEqual(rec.fields["volume_total_gal"], 10.0, places=4)
        self.assertEqual(rec.fields["signal_quality_code"], 3)
        self.assertEqual(rec.fields["server_connected"], 1)
        self.assertEqual(rec.fields["high_leak"], 0)
        self.assertEqual(rec.fields["low_leak"], 1)
        self.assertEqual(rec.fields["leak_any"], 1)

        lp = rec.to_line_protocol()
        self.assertTrue(lp.startswith("droplet_water,device=Droplet-ABCD "))
        self.assertIn("flow_gpm=1.0", lp)
        self.assertIn("signal_quality=\"strong_signal\"", lp)
        self.assertIn("signal_quality_code=3i", lp)
        self.assertIn("leak_any=1i", lp)
        self.assertTrue(lp.endswith(f" {int(ts.timestamp())}"))

    def test_build_offline_record(self) -> None:
        ts = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
        rec = dc.build_water_record(
            device_tag="Droplet-ABCD",
            available=False,
            flow_lpm=None,
            flow_max_lpm=None,
            volume_delta_ml=0.0,
            volume_delta_raw_ml=0.0,
            volume_total_ml=1000.0,
            signal_quality=None,
            server_status=None,
            high_leak=None,
            low_leak=None,
            now=ts,
        )
        self.assertEqual(rec.fields, {"available": 0})
        self.assertEqual(rec.to_line_protocol(), f"droplet_water,device=Droplet-ABCD available=0i {int(ts.timestamp())}")


class TestInfluxWriter(unittest.TestCase):
    def _sample_record(self) -> dc.MetricRecord:
        return dc.MetricRecord(
            measurement="droplet_water",
            tags={"device": "Droplet-F674"},
            fields={"available": 1, "flow_lpm": 2.5},
            timestamp=datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc),
        )

    def test_influx_v1_write_request(self) -> None:
        cfg = dc.Config(
            droplet_host="192.168.1.42",
            droplet_token="PAIR123",
            influx_version=1,
            influx_url="http://192.168.1.10:8086",
            influx_db="droplet",
            influx_username="droplet_write",
            influx_password="secret",
        )
        writer = dc.InfluxWriter(cfg)
        with mock.patch.object(dc, "_http_request", return_value=(204, b"")) as m_req:
            writer.write([self._sample_record()])
        m_req.assert_called_once()
        args, kwargs = m_req.call_args
        self.assertEqual(args[0], "http://192.168.1.10:8086/write?db=droplet&precision=s")
        self.assertEqual(kwargs["method"], "POST")
        self.assertTrue(kwargs["headers"]["Authorization"].startswith("Basic "))
        self.assertIn(b"droplet_water,device=Droplet-F674", kwargs["data"])

    def test_influx_v2_and_v3_write_request(self) -> None:
        for version in (2, 3):
            cfg = dc.Config(
                droplet_host="192.168.1.42",
                droplet_token="PAIR123",
                influx_version=version,
                influx_url="https://influx.example.com",
                influx_org="home",
                influx_bucket="water",
                influx_token="tok-abc",
            )
            writer = dc.InfluxWriter(cfg)
            with mock.patch.object(dc, "_http_request", return_value=(204, b"")) as m_req:
                writer.write([self._sample_record()])
            args, kwargs = m_req.call_args
            self.assertEqual(
                args[0],
                "https://influx.example.com/api/v2/write?org=home&bucket=water&precision=s",
            )
            self.assertEqual(kwargs["headers"]["Authorization"], "Token tok-abc")


class TestMockDropletEndToEnd(unittest.IsolatedAsyncioTestCase):
    """End-to-end integration test against a real local TLS WebSocket mock Droplet."""

    async def test_pydroplet_websocket_stream_and_influx_buffer_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cert_file = Path(tmpdir) / "cert.pem"
            key_file = Path(tmpdir) / "key.pem"
            state_file = Path(tmpdir) / "state.json"

            # Generate ephemeral self-signed cert mimicking Droplet's LAN TLS server
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-keyout",
                    str(key_file),
                    "-out",
                    str(cert_file),
                    "-days",
                    "1",
                    "-nodes",
                    "-subj",
                    "/CN=droplet.local",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

            expected_token = "TEST-PAIRING-TOKEN"
            auth_seen: list[str | None] = []

            async def ws_handler(request: web.Request) -> web.WebSocketResponse:
                auth_seen.append(request.headers.get("Authorization"))
                if request.headers.get("Authorization") != expected_token:
                    raise web.HTTPUnauthorized()
                ws = web.WebSocketResponse()
                await ws.prepare(request)
                await ws.send_json(
                    {
                        "ids": "Droplet-F674",
                        "mf": "Hydrific, part of LIXIL",
                        "mdl": "Droplet 1.0",
                        "sw": "v1.4.4",
                        "sn": "F674",
                    }
                )
                await ws.send_json(
                    {
                        "server": "Connected",
                        "signal": "Strong Signal",
                        "flow": 7.570823568,
                        "volume": 1892.705892,
                    }
                )
                await ws.send_json({"high_leak": "OFF", "low_leak": "ON"})
                # Keep socket open until client closes
                async for _ in ws:
                    pass
                return ws

            app = web.Application()
            app.router.add_get("/ws", ws_handler)
            runner = web.AppRunner(app)
            await runner.setup()

            server_ssl = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_ssl.load_cert_chain(str(cert_file), str(key_file))
            site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=server_ssl)
            await site.start()
            port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

            written_batches: list[list[dc.MetricRecord]] = []
            fail_first = {"should_fail": True}

            class FakeWriter(dc.InfluxWriter):
                def __init__(self, cfg: dc.Config) -> None:
                    super().__init__(cfg)

                def write(self, records: list[dc.MetricRecord]) -> None:
                    if fail_first["should_fail"]:
                        fail_first["should_fail"] = False
                        raise RuntimeError("transient edge reboot")
                    written_batches.append(list(records))

            cfg = dc.Config(
                droplet_host="127.0.0.1",
                droplet_port=port,
                droplet_token=expected_token,
                flush_interval_seconds=1,
                reconnect_delay_seconds=1,
                state_path=str(state_file),
                state_save_interval_seconds=1,
                influx_version=1,
                influx_url="http://127.0.0.1:8086",
                influx_db="droplet",
            )
            writer = FakeWriter(cfg)
            collector = dc.DropletCollector(cfg, writer)
            stop_event = asyncio.Event()

            run_task = asyncio.create_task(collector.run(stop_event))
            try:
                # Wait until at least one successful flush arrives after the transient failure
                for _ in range(40):
                    if written_batches:
                        break
                    await asyncio.sleep(0.1)
                stop_event.set()
                await asyncio.wait_for(run_task, timeout=5.0)
            finally:
                await runner.cleanup()

            self.assertIn(expected_token, auth_seen)
            self.assertGreaterEqual(len(written_batches), 1)

            all_records = [r for batch in written_batches for r in batch]
            online_records = [r for r in all_records if r.fields.get("available") == 1]
            self.assertGreaterEqual(len(online_records), 1)

            # Verify buffer replay recovered the failed write + dual units + leak flag
            latest = online_records[-1]
            self.assertEqual(latest.tags["device"], "Droplet-F674")
            self.assertEqual(latest.fields["signal_quality"], "strong_signal")
            self.assertEqual(latest.fields["signal_quality_code"], 3)
            self.assertEqual(latest.fields["server_connected"], 1)
            self.assertEqual(latest.fields["low_leak"], 1)
            self.assertEqual(latest.fields["high_leak"], 0)
            self.assertEqual(latest.fields["leak_any"], 1)

            total_gal = sum(float(r.fields.get("volume_delta_gal", 0.0)) for r in online_records)
            self.assertAlmostEqual(total_gal, 0.5, places=4)
            self.assertAlmostEqual(latest.fields["volume_total_gal"], 0.5, places=4)

            # Verify odometer persisted on shutdown
            reloaded = dc.VolumeState.load(str(state_file))
            self.assertAlmostEqual(reloaded.total_volume_ml, 1892.706, places=2)
            self.assertEqual(reloaded.device_id, "Droplet-F674")


if __name__ == "__main__":
    unittest.main()
