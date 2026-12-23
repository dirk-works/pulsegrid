"""
PULSEGRID — Broadcast Telemetry, Patchbay & Studio Signal Matrix
FastAPI + asyncio backend for Yellowtec Litt 5-segment towers, Studio On-Air Lights
(NotABotYet ON-AIR 85 / Titus BPL), Axia xNodes & Consoles (LWRP TCP port 93),
Livewire RTP UDP Multicast & LWRP LVL Audio Metering, Telos VX Call Control,
Memory Slots, Timers & Drag-and-Drop Calendar Scheduling, and UDP Syslog.
"""

import asyncio
import json
import math
import os
import re
import socket
import struct
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration & Persistence Paths
# ---------------------------------------------------------------------------
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
STATE_FILE = DATA_DIR / "pulsegrid_state.json"

ONAIR85_MODES: Dict[str, Tuple[str, List[bool]]] = {
    "off":             ("Off (Standby)",    [False, False, False, False]),
    "steady_on":       ("Steady On",        [True,  False, False, False]),
    "flashing":        ("Flashing",         [False, True,  False, False]),
    "triple_flash":    ("Triple Flash",     [True,  True,  False, False]),
    "fast_flash":      ("Fast Flash",       [False, False, True,  False]),
    "triple_strobe":   ("Triple Strobe",    [True,  False, True,  False]),
    "half_brightness": ("Half Brightness",  [False, True,  True,  False]),
    "quarter_bright":  ("25% Brightness",   [True,  True,  True,  False]),
    "pulse":           ("Pulse",            [False, False, False, True]),
    "heartbeat":       ("Heartbeat",        [True,  False, False, True]),
    "double_pulse":    ("Double Pulse",     [False, True,  False, True]),
    "around_world":    ("Around the World", [True,  True,  False, True]),
    "slow_flash":      ("Slow Flash",       [False, False, True,  True]),
    "blink":           ("Blink",            [True,  False, True,  True]),
    "crazy_flash":     ("Crazy Flash",      [False, True,  True,  True]),
    "sos":             ("SOS",              [True,  True,  True,  True]),
}


def default_state() -> Dict[str, Any]:
    return {
        "devices": [],
        "patch_views": ["All Patches", "Studios", "On-Air Tallies"],
        "flows": [],
        "memory_slots": [],
        "timers": [],
        "sched_resources": [],
        "sched_templates": [],
        "sched_calendars": [
            {
                "id": "cal-default",
                "name": "AirChains",
                "description": "Primary broadcast airchain & studio schedule",
                "resource_ids": [],
                "template_ids": [],
            }
        ],
        "syslog": {"enabled": False, "host": "", "port": 514},
    }


def load_state() -> Dict[str, Any]:
    if STATE_FILE.exists():
        try:
            raw = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            base = default_state()
            base.update(raw)
            return base
        except Exception:
            pass
    return default_state()


def save_state(state: Dict[str, Any]) -> None:
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)


# ---------------------------------------------------------------------------
# Helpers: Livewire Channel -> Multicast IP & Local NIC Resolution
# ---------------------------------------------------------------------------
def livewire_channel_to_multicast(channel_or_ip: str) -> Optional[str]:
    val = (channel_or_ip or "").strip()
    if not val:
        return None
    if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", val):
        return val
    try:
        ch = int(val)
        if 1 <= ch <= 65535:
            hi = (ch >> 8) & 0xFF
            lo = ch & 0xFF
            return f"239.192.{hi}.{lo}"
    except ValueError:
        pass
    return None


def get_local_interface_ip(target_host: str) -> str:
    """Resolve the local NIC IP used to reach the Livewire/studio subnet."""
    if not target_host:
        return "0.0.0.0"
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((target_host, 93))
        local_ip = s.getsockname()[0]
        s.close()
        return local_ip
    except Exception:
        return "0.0.0.0"


# ---------------------------------------------------------------------------
# Circular Event Logger + Optional UDP Syslog Forwarder
# ---------------------------------------------------------------------------
class EventLogger:
    def __init__(self, max_entries: int = 1000):
        self.entries: List[Dict[str, str]] = []
        self.max_entries = max_entries
        self._udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def log(self, category: str, message: str, level: str = "INFO", syslog_cfg: Optional[Dict[str, Any]] = None) -> None:
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]
        entry = {"ts": ts, "level": level, "category": category, "message": message}
        self.entries.append(entry)
        if len(self.entries) > self.max_entries:
            self.entries.pop(0)
        if syslog_cfg and syslog_cfg.get("enabled") and syslog_cfg.get("host"):
            self.send_syslog(syslog_cfg["host"], int(syslog_cfg.get("port", 514)), f"[{level}] [{category}] {message}")

    def send_syslog(self, host: str, port: int, text: str) -> None:
        try:
            iso_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            pkt = f"<14>1 {iso_ts} pulsegrid - - - {text}".encode("utf-8", errors="replace")
            self._udp_sock.sendto(pkt, (host, port))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Axia LWRP Connection Manager (TCP Port 93 — GPIO + LVL Audio Metering)
# ---------------------------------------------------------------------------
class LwrpManager:
    def __init__(self, controller: "PulseGridController"):
        self.ctrl = controller
        self.connections: Dict[str, asyncio.Task] = {}
        self.lwcp_connections: Dict[str, asyncio.Task] = {}
        self.writers: Dict[str, asyncio.StreamWriter] = {}
        self.last_gpo_mask: Dict[Tuple[str, str], str] = {}

    def sync_connections(self) -> None:
        devices = self.ctrl.state.get("devices", [])
        wanted_ids = {d["id"] for d in devices}
        for dev_id in list(self.connections.keys()):
            if dev_id not in wanted_ids:
                self.connections[dev_id].cancel()
                del self.connections[dev_id]
                self.writers.pop(dev_id, None)
        for dev_id in list(self.lwcp_connections.keys()):
            if dev_id not in wanted_ids:
                self.lwcp_connections[dev_id].cancel()
                del self.lwcp_connections[dev_id]
        for dev in devices:
            dev_id = dev["id"]
            if dev.get("parent_device_id"):
                # Fixtures linked to a parent xNode share the parent's LWRP connection
                continue
            if dev_id not in self.connections or self.connections[dev_id].done():
                self.connections[dev_id] = asyncio.create_task(self._device_loop(dev_id))
            if dev.get("device_type") == "axia_console" and (dev_id not in self.lwcp_connections or self.lwcp_connections[dev_id].done()):
                self.lwcp_connections[dev_id] = asyncio.create_task(self._lwcp_fader_loop(dev_id))

    async def _lwcp_fader_loop(self, dev_id: str) -> None:
        """Connect to Axia Console LWCP (TCP port 4010) to subscribe to FaCH#1..24 ON_State."""
        while True:
            dev = next((d for d in self.ctrl.state.get("devices", []) if d["id"] == dev_id), None)
            if not dev:
                return
            host = dev.get("host", "").strip()
            if not host:
                await asyncio.sleep(5)
                continue
            writer = None
            logged_raw = 0
            try:
                reader, writer = await asyncio.wait_for(asyncio.open_connection(host, 4010), timeout=4.0)
                self.ctrl.logger.log("LWCP", f"Connected to {dev['name']} ({host}:4010) for console faders", "INFO", self.ctrl.state.get("syslog"))
                cmds = []
                for ch in range(1, 25):
                    cmds.append(f"SUB FaCH#{ch}")
                    cmds.append(f"GET FaCH#{ch}")
                writer.write(("\r\n".join(cmds) + "\r\n").encode("utf-8"))
                await writer.drain()
                while True:
                    raw = await reader.readline()
                    if not raw:
                        break
                    line = raw.decode("utf-8", errors="ignore").strip()
                    if not line:
                        continue
                    if logged_raw < 5:
                        logged_raw += 1
                        self.ctrl.logger.log("LWCP", f"[{dev['name']}] RX: {line}", "INFO", self.ctrl.state.get("syslog"))
                    # Match: INDI FaCH#1 ... ON_State=ON  or  FACH 1 ON_State:ON
                    m_fach = re.search(r"FaCH#?\s*(\d+)\b(.*)$", line, re.IGNORECASE)
                    if m_fach:
                        ch_num = int(m_fach.group(1))
                        rest = m_fach.group(2)
                        m_on = re.search(r"\b(?:ON_State|ON|STATE)\s*[:=]\s*(ON|OFF|1|0|TRUE|FALSE)\b", rest, re.IGNORECASE)
                        if m_on:
                            is_on = m_on.group(1).upper() in ("ON", "1", "TRUE")
                            host_faders = self.ctrl.fader_cache.setdefault(host, {})
                            if host_faders.get(ch_num) != is_on:
                                host_faders[ch_num] = is_on
                                self.ctrl.logger.log("LWCP", f"[{dev['name']}] Fader {ch_num} -> {'ON' if is_on else 'OFF'}", "INFO", self.ctrl.state.get("syslog"))
                                await self.ctrl.evaluate_and_apply()
            except Exception as exc:
                self.ctrl.logger.log("LWCP", f"LWCP error on {dev['name']} ({host}:4010): {type(exc).__name__} {exc}", "WARN", self.ctrl.state.get("syslog"))
            finally:
                if writer:
                    try:
                        writer.close()
                    except Exception:
                        pass
            await asyncio.sleep(5.0)

    async def _device_loop(self, dev_id: str) -> None:
        while True:
            dev = next((d for d in self.ctrl.state.get("devices", []) if d["id"] == dev_id), None)
            if not dev:
                return
            host = dev.get("host", "").strip()
            port = int(dev.get("port", 93))
            if not host:
                dev["connected"] = False
                await asyncio.sleep(3)
                continue

            reader = None
            writer = None
            try:
                reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=4.0)
                self.writers[dev_id] = writer
                if not dev.get("connected"):
                    dev["connected"] = True
                    self.ctrl.logger.log("LWRP", f"Connected to {dev['name']} ({host}:{port})", "INFO", self.ctrl.state.get("syslog"))
                # Authenticate & subscribe to GPI/GPO state changes + Console Faders + Source/Dest tables + Audio Meters
                writer.write(b"LOGIN\r\nADD GPI\r\nADD GPO\r\nADD FACH\r\nADD MTR\r\nADD LVL\r\nSRC\r\nDST\r\nFACH\r\n")
                await writer.drain()
                self.last_gpo_mask = {k: v for k, v in self.last_gpo_mask.items() if k[0] != dev_id}

                poll_task = asyncio.create_task(self._lvl_poll_loop(dev_id, writer))
                try:
                    while True:
                        raw = await reader.readline()
                        if not raw:
                            break
                        line = raw.decode("utf-8", errors="ignore").strip()
                        if line:
                            await self._handle_lwrp_line(dev, line)
                finally:
                    poll_task.cancel()
            except Exception as exc:
                if dev.get("connected", True):
                    dev["connected"] = False
                    self.ctrl.logger.log("LWRP", f"Disconnected from {dev['name']} ({host}:{port}): {exc}", "WARN", self.ctrl.state.get("syslog"))
            finally:
                self.writers.pop(dev_id, None)
                if writer:
                    try:
                        writer.close()
                    except Exception:
                        pass
            await asyncio.sleep(4.0)

    async def _lvl_poll_loop(self, dev_id: str, writer: asyncio.StreamWriter) -> None:
        """Poll LWRP MTR & LVL meters for the matched SRC/DST port (or ports 1..8) over TCP 93."""
        try:
            while True:
                dev = next((d for d in self.ctrl.state.get("devices", []) if d["id"] == dev_id), None)
                if dev and dev.get("enable_audio"):
                    m_dir = dev.get("_lwrp_matched_dir")
                    m_port = dev.get("_lwrp_matched_port")
                    if m_dir and m_port:
                        writer.write(f"MTR {m_dir} {m_port}\r\nLVL {m_dir} {m_port}\r\n".encode("utf-8"))
                    else:
                        cmds = ["SRC", "DST"]
                        for ch in range(1, 9):
                            cmds.append(f"MTR SRC {ch}")
                            cmds.append(f"LVL SRC {ch}")
                        writer.write(("\r\n".join(cmds) + "\r\n").encode("utf-8"))
                    await writer.drain()
                await asyncio.sleep(0.25)
        except asyncio.CancelledError:
            return
        except Exception:
            return

    async def _handle_lwrp_line(self, dev: Dict[str, Any], line: str) -> None:
        # Parse GPI <port> <5-char mask> (e.g., GPI 1 lHHHH)
        m_gpi = re.match(r"^GPI\s+(\S+)\s+([lLhHxX]{5})", line)
        if m_gpi:
            port_str, mask = m_gpi.group(1), m_gpi.group(2)
            active_low = dev.get("active_low", True)
            gpi_states = dev.setdefault("gpi_states", {str(i): False for i in range(1, 6)})
            new_map = {}
            for idx, ch in enumerate(mask, start=1):
                is_active = (ch == "l") if active_low else (ch == "H")
                gpi_states[str(idx)] = is_active
                new_map[idx] = is_active
            prev_map = self.ctrl.gpi_cache.get((dev["host"], str(port_str)))
            if prev_map != new_map:
                self.ctrl.logger.log("LWRP", f"[{dev['name']}] GPI Port {port_str} -> {mask}", "INFO", self.ctrl.state.get("syslog"))
            self.ctrl.gpi_cache[(dev["host"], str(port_str))] = new_map
            await self.ctrl.evaluate_and_apply()
            return

        # Parse Console Fader state: FACH <ch> ... ON_State:ON / ON_State:OFF
        m_fach = re.match(r"^FACH\s+(\d+)\b(.*)$", line, re.IGNORECASE)
        if m_fach:
            ch_num = int(m_fach.group(1))
            rest = m_fach.group(2)
            m_on = re.search(r"\b(?:ON_State|STATE)\s*:\s*(ON|OFF|1|0|TRUE|FALSE)\b", rest, re.IGNORECASE)
            if m_on:
                is_on = m_on.group(1).upper() in ("ON", "1", "TRUE")
                host_faders = self.ctrl.fader_cache.setdefault(dev["host"], {})
                if host_faders.get(ch_num) != is_on:
                    host_faders[ch_num] = is_on
                    await self.ctrl.evaluate_and_apply()
            return

        # Map Livewire channel (e.g. 18114 or 239.192.70.194) to xNode SRC/DST port number
        m_port = re.match(r"^(SRC|DST)\s+(\d+)\b(.*)$", line, re.IGNORECASE)
        if m_port and dev.get("lw_channel"):
            direction = m_port.group(1).upper()
            port_num = m_port.group(2)
            rest = m_port.group(3)
            wanted_ch = str(dev.get("lw_channel", "")).strip()
            wanted_mcast = livewire_channel_to_multicast(wanted_ch) or ""
            matched_ch = wanted_ch and (
                re.search(rf"\b(?:LWCH|CH|RTPA)\s*[:=]\s*\"?{re.escape(wanted_ch)}\b", rest, re.IGNORECASE)
                or f":{wanted_ch}" in rest
                or f" {wanted_ch}" in rest
            )
            matched_ip = wanted_mcast and (wanted_mcast in rest)
            if matched_ch or matched_ip:
                if dev.get("_lwrp_lvl_cmd") != f"MTR {direction} {port_num}":
                    self.ctrl.logger.log("AUDIO", f"[{dev['name']}] Mapped CH {wanted_ch} ({wanted_mcast}) -> {direction} {port_num}", "INFO", self.ctrl.state.get("syslog"))
                dev["_lwrp_lvl_cmd"] = f"MTR {direction} {port_num}"
                dev["_lwrp_matched_dir"] = direction
                dev["_lwrp_matched_port"] = port_num
            return

        # Parse LWRP Audio Meter: MTR SRC 4 PEAK_L:-142 PEAK_R:-138 or LVL SRC 4 L:-14.2 R:-13.8
        m_lvl = re.match(r"^(?:MTR|LVL)\s+(SRC|DST)\s+(\d+)\b(.*)$", line, re.IGNORECASE)
        if m_lvl:
            direction = m_lvl.group(1).upper()
            port_num = m_lvl.group(2)
            rest = m_lvl.group(3)
            matched_dir = dev.get("_lwrp_matched_dir")
            matched_port = dev.get("_lwrp_matched_port")
            if matched_dir and matched_port and (direction != matched_dir or port_num != matched_port):
                return
            db_matches = re.findall(r"(?:PEAK_[LR]|RMS_[LR]|[LR])\s*:\s*(-?\d+(?:\.\d+)?)", rest, re.IGNORECASE)
            if db_matches:
                vals = []
                for raw_v in db_matches:
                    v = float(raw_v)
                    if "." not in raw_v:
                        v = v / 10.0
                    vals.append(v)
                peak_db = max(vals)
                if not matched_dir and peak_db <= -59.5 and dev.get("audio_db", -60.0) > -59.5:
                    return
                peak_db = max(-60.0, min(0.0, peak_db))
                if not dev.get("_logged_first_lvl"):
                    dev["_logged_first_lvl"] = True
                    self.ctrl.logger.log("AUDIO", f"[{dev['name']}] Receiving LWRP Meter ({direction} {port_num}): {round(peak_db, 1)} dBFS ({rest.strip()})", "INFO", self.ctrl.state.get("syslog"))
                dev["audio_db"] = round(peak_db, 1)
                dev["_last_lwrp_lvl_ts"] = time.monotonic()
            elif not dev.get("_logged_unparsed_lvl"):
                dev["_logged_unparsed_lvl"] = True
                self.ctrl.logger.log("AUDIO", f"[{dev['name']}] Raw LWRP Meter line: {line}", "INFO", self.ctrl.state.get("syslog"))
            return

        if line.upper().startswith("ERROR") and not dev.get("_logged_lwrp_err"):
            dev["_logged_lwrp_err"] = True
            self.ctrl.logger.log("LWRP", f"[{dev['name']}] Device replied: {line}", "WARN", self.ctrl.state.get("syslog"))
            return

    async def set_gpo_pins(self, dev: Dict[str, Any], desired_pins: Dict[int, bool]) -> None:
        if dev.get("enable_gpio") is False:
            return
        parent_id = dev.get("parent_device_id") or ""
        target_dev = dev
        if parent_id:
            found_parent = next((d for d in self.ctrl.state.get("devices", []) if d["id"] == parent_id), None)
            if found_parent:
                target_dev = found_parent
        dev_id = target_dev["id"]
        port_str = str(dev.get("gpio_port", "1")).strip() or "1"
        active_low = dev.get("active_low", True)
        chars = []
        for p in range(1, 6):
            on = bool(desired_pins.get(p, False))
            if active_low:
                chars.append("l" if on else "H")
            else:
                chars.append("H" if on else "l")
        mask = "".join(chars)
        cache_key = (dev_id, port_str)
        if self.last_gpo_mask.get(cache_key) == mask:
            return
        self.last_gpo_mask[cache_key] = mask

        writer = self.writers.get(dev_id)
        if writer and not writer.is_closing():
            try:
                cmd_str = f"GPO {port_str} {mask}"
                writer.write((cmd_str + "\r\n").encode("utf-8"))
                await writer.drain()
                self.ctrl.logger.log("LWRP", f"[{dev['name']}] TX: {cmd_str}", "INFO", self.ctrl.state.get("syslog"))
            except Exception as exc:
                self.ctrl.logger.log("LWRP", f"Failed sending GPO to {dev['name']}: {exc}", "ERROR", self.ctrl.state.get("syslog"))


# ---------------------------------------------------------------------------
# Livewire RTP UDP Multicast Audio Monitor (Port 5004 via DatagramProtocol)
# ---------------------------------------------------------------------------
class _LivewireRtpProtocol(asyncio.DatagramProtocol):
    def __init__(self, monitor: "LivewireAudioMonitor", stream_key: str, mcast_ip: str):
        self.monitor = monitor
        self.stream_key = stream_key
        self.mcast_ip = mcast_ip
        self.logged_first = False
        self.logged_any_pkt = False

    def datagram_received(self, data: bytes, addr: Tuple[str, int]) -> None:
        if len(data) < 16:
            return
        b0 = data[0]
        pt = data[1] & 0x7F
        if not self.logged_any_pkt:
            self.logged_any_pkt = True
            self.monitor.ctrl.logger.log("AUDIO", f"First UDP packet on {self.mcast_ip}:5004 from {addr[0]} (len={len(data)}, PT={pt})", "INFO", self.monitor.ctrl.state.get("syslog"))
        # Ignore Livewire clock/control packets; accept common audio RTP payload types
        if pt not in (10, 11, 96, 97, 98, 99):
            return
        cc = b0 & 0x0F
        has_ext = bool(b0 & 0x10)
        offset = 12 + (cc * 4)
        if has_ext and len(data) >= offset + 4:
            ext_len = struct.unpack("!H", data[offset + 2:offset + 4])[0]
            offset += 4 + (ext_len * 4)
        payload = data[offset:]
        sample_count = len(payload) // 3
        if sample_count <= 0:
            return
        sq_sum = 0.0
        step = max(1, sample_count // 48)
        used = 0
        for i in range(0, sample_count * 3 - 2, step * 3):
            raw24 = struct.unpack(">i", (b"\xff" if payload[i] & 0x80 else b"\x00") + payload[i:i + 3])[0]
            norm = raw24 / 8388608.0
            sq_sum += norm * norm
            used += 1
        if used > 0:
            rms = math.sqrt(sq_sum / used)
            db = 20.0 * math.log10(max(rms, 1e-4))
            db = max(-60.0, min(0.0, round(db, 1)))
            self.monitor.stream_levels[self.stream_key] = db
            self.monitor.last_packet_ts[self.stream_key] = time.monotonic()
            if not self.logged_first and db > -59.5:
                self.logged_first = True
                self.monitor.ctrl.logger.log("AUDIO", f"Receiving Livewire RTP audio {self.stream_key} ({self.mcast_ip}:5004) -> {db} dBFS", "INFO", self.monitor.ctrl.state.get("syslog"))


class LivewireAudioMonitor:
    def __init__(self, controller: "PulseGridController"):
        self.ctrl = controller
        self.tasks: Dict[str, asyncio.Task] = {}
        self.stream_levels: Dict[str, float] = {}
        self.last_packet_ts: Dict[str, float] = {}

    def sync_streams(self) -> None:
        needed: Dict[str, str] = {}
        for dev in self.ctrl.state.get("devices", []):
            if dev.get("enable_audio") and dev.get("lw_channel"):
                stream_key = str(dev["lw_channel"]).strip()
                needed[stream_key] = dev.get("host", "")
        for flow in self.ctrl.state.get("flows", []):
            for node in flow.get("nodes", []):
                if node.get("kind") == "input" and node.get("config", {}).get("source_type") == "silence":
                    src = str(node.get("config", {}).get("sil_src", "")).strip()
                    if src and src not in needed:
                        needed[src] = ""

        for key in list(self.tasks.keys()):
            if key not in needed:
                self.tasks[key].cancel()
                del self.tasks[key]
        for key, ref_host in needed.items():
            if key not in self.tasks or self.tasks[key].done():
                self.tasks[key] = asyncio.create_task(self._listen_stream(key, ref_host))

    async def _listen_stream(self, stream_key: str, ref_host: str) -> None:
        mcast_ip = livewire_channel_to_multicast(stream_key)
        if not mcast_ip:
            return
        transport = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if hasattr(socket, "SO_REUSEPORT"):
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                except Exception:
                    pass
            sock.bind(("0.0.0.0", 5004))

            iface_ips = {"0.0.0.0"}
            if ref_host:
                iface_ips.add(get_local_interface_ip(ref_host))
            try:
                for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
                    iface_ips.add(info[4][0])
            except Exception:
                pass
            for ip in iface_ips:
                try:
                    mreq = socket.inet_aton(mcast_ip) + socket.inet_aton(ip)
                    sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
                except Exception:
                    pass

            loop = asyncio.get_running_loop()
            transport, _ = await loop.create_datagram_endpoint(
                lambda: _LivewireRtpProtocol(self, stream_key, mcast_ip),
                sock=sock,
            )
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            self.ctrl.logger.log("AUDIO", f"Livewire RTP listener error for {stream_key} ({mcast_ip}:5004): {type(exc).__name__} {exc}", "WARN", self.ctrl.state.get("syslog"))
        finally:
            if transport:
                transport.close()

    def get_stream_db(self, dev: Optional[Dict[str, Any]], stream_key: str) -> float:
        now = time.monotonic()
        if dev and (now - float(dev.get("_last_lwrp_lvl_ts", 0.0))) < 2.0:
            return float(dev.get("audio_db", -60.0))
        if stream_key in self.last_packet_ts and (now - self.last_packet_ts[stream_key]) < 1.5:
            return self.stream_levels.get(stream_key, -60.0)
        return -60.0


# ---------------------------------------------------------------------------
# Main PULSEGRID Controller Engine
# ---------------------------------------------------------------------------
class PulseGridController:
    def __init__(self):
        self.state: Dict[str, Any] = load_state()
        self.logger = EventLogger()
        self.lwrp = LwrpManager(self)
        self.audio = LivewireAudioMonitor(self)
        self.ws_clients: List[WebSocket] = []
        self.gpi_cache: Dict[Tuple[str, str], Dict[int, bool]] = {}
        self.fader_cache: Dict[str, Dict[int, bool]] = {}
        self.sim_inputs: Dict[str, bool] = {}
        self.silence_since: Dict[str, float] = {}
        self.endpoint_prev_trigger: Dict[str, bool] = {}
        self.delay_last_raw: Dict[str, str] = {}
        self.delay_output_val: Dict[str, str] = {}
        self.delay_start_ts: Dict[str, float] = {}

    async def start(self) -> None:
        self._apply_memory_startup_states()
        self.lwrp.sync_connections()
        self.audio.sync_streams()
        asyncio.create_task(self._periodic_engine_loop())
        self.logger.log("SYSTEM", "PULSEGRID Broadcast Telemetry & Patchbay Controller started", "INFO", self.state.get("syslog"))

    def _apply_memory_startup_states(self) -> None:
        for slot in self.state.get("memory_slots", []):
            st = slot.get("startup_state", "LastKnown")
            if st == "Blank":
                slot["value"] = False if slot.get("type") == "latching" else ""
            elif st == "StaticValue":
                sv = slot.get("startup_value", "")
                slot["value"] = self._to_bool(sv) if slot.get("type") == "latching" else sv

    async def _periodic_engine_loop(self) -> None:
        while True:
            try:
                now_dt = datetime.now()
                dow = (now_dt.weekday() + 1) % 7  # Sun=0 .. Sat=6
                hhmmss = now_dt.strftime("%H:%M:%S")
                for tmr in self.state.get("timers", []):
                    if not tmr.get("enabled", True) or tmr.get("timer_type") == "interval":
                        continue
                    next_elapsed = False
                    if tmr.get("timer_type") in ("day_of_week", "recurring_resource"):
                        days = tmr.get("days", [])
                        st = tmr.get("start_time", "00:00:00")
                        et = tmr.get("end_time", "23:59:59")
                        next_elapsed = (dow in days) and (st <= hhmmss < et)
                    elif tmr.get("timer_type") in ("date_time", "resource_event"):
                        st_s = tmr.get("start_dt", "")
                        et_s = tmr.get("end_dt", "")
                        if st_s and et_s:
                            now_iso = now_dt.strftime("%Y-%m-%dT%H:%M")
                            next_elapsed = (st_s[:16] <= now_iso < et_s[:16])
                    elif tmr.get("timer_type") == "repeat_interval":
                        repeat_min = max(1, int(tmr.get("repeat_minutes", 30) or 30))
                        dur_min = max(1, int(tmr.get("duration_minutes", 5) or 5))
                        offset_min = max(0, int(tmr.get("offset_minutes", 0) or 0))
                        minute_of_day = now_dt.hour * 60 + now_dt.minute
                        pos = (minute_of_day - offset_min) % repeat_min
                        next_elapsed = pos < dur_min
                    if bool(tmr.get("elapsed", False)) != next_elapsed:
                        tmr["elapsed"] = next_elapsed
                        tmr["elapsed_end"] = not next_elapsed
                        self.logger.log("TIMER", f"Schedule '{tmr['name']}' -> {'ACTIVE' if next_elapsed else 'ENDED'}", "INFO", self.state.get("syslog"))

                # Update live audio dBFS meters for every audio-enabled device
                for dev in self.state.get("devices", []):
                    if dev.get("enable_audio") and dev.get("lw_channel"):
                        dev["audio_db"] = self.audio.get_stream_db(dev, str(dev["lw_channel"]).strip())

                await self.evaluate_and_apply()
                await self.broadcast_state()
            except Exception:
                pass
            await asyncio.sleep(0.35)

    @staticmethod
    def _to_bool(val: Any) -> bool:
        if isinstance(val, bool):
            return val
        return str(val).strip().lower() in ("true", "1", "on", "low", "l", "yes", "active", "ringing", "on_air", "audiosilent")

    @staticmethod
    def _parse_fader_list(spec: str) -> List[int]:
        """Parse fader specification like '1', '1,2,3', or '1-4' into integer fader numbers."""
        nums: List[int] = []
        for part in re.split(r"[,\s]+", str(spec or "1").strip()):
            if not part:
                continue
            if "-" in part:
                a, b = part.split("-", 1)
                if a.isdigit() and b.isdigit():
                    lo, hi = int(a), int(b)
                    nums.extend(range(min(lo, hi), max(lo, hi) + 1))
            elif part.isdigit():
                nums.append(int(part))
        return nums or [1]

    def _get_start_point_value(self, node: Dict[str, Any]) -> Tuple[str, bool]:
        if node.get("enabled") is False:
            return ("Disabled", False)
        nid = node["id"]
        cfg = node.get("config", {})
        src = cfg.get("source_type", "gpi")
        sim = bool(self.sim_inputs.get(nid, False))

        if src == "fader":
            host = cfg.get("fader_host", "").strip()
            faders = self._parse_fader_list(cfg.get("fader_channels", "1"))
            match_mode = cfg.get("fader_mode", "any")
            host_map = self.fader_cache.get(host, {})
            states_list = [bool(host_map.get(ch, False)) for ch in faders]
            hw_active = all(states_list) if (match_mode == "all" and states_list) else any(states_list)
            triggered = sim or hw_active
            return ("ON" if triggered else "OFF", triggered)

        if src == "memory_slot":
            slot = next((m for m in self.state.get("memory_slots", []) if m["id"] == cfg.get("memory_slot_id")), None)
            if not slot:
                return ("False", False)
            if slot.get("type") == "latching":
                b = bool(slot.get("value", False)) or sim
                return ("True" if b else "False", b)
            raw = str(slot.get("value", ""))
            return (raw, self._to_bool(raw) or sim)

        if src == "timer":
            tmr = next((t for t in self.state.get("timers", []) if t["id"] == cfg.get("timer_id")), None)
            prop = cfg.get("timer_prop", "Elapsed")
            active = sim or (bool(tmr.get("elapsed_end" if prop == "ElapsedEnd" else "elapsed", False)) if tmr else False)
            return ("True" if active else "False", active)

        if src == "silence":
            stream_key = str(cfg.get("sil_src", "")).strip()
            thresh = float(cfg.get("sil_db", -50.0))
            delay_sec = float(cfg.get("sil_delay", 10.0))
            matching_dev = next((d for d in self.state.get("devices", []) if str(d.get("lw_channel", "")).strip() == stream_key), None)
            cur_db = self.audio.get_stream_db(matching_dev, stream_key)
            now = time.monotonic()
            if cur_db <= thresh:
                self.silence_since.setdefault(nid, now)
                is_silent = sim or ((now - self.silence_since[nid]) >= delay_sec)
            else:
                self.silence_since.pop(nid, None)
                is_silent = sim
            prev_sil = getattr(self, "_prev_silence_state", {})
            if prev_sil.get(nid) != is_silent:
                prev_sil[nid] = is_silent
                self._prev_silence_state = prev_sil
                self.logger.log("AUDIO", f"Silence Sensor '{node.get('title', nid)}' ({stream_key}) -> {'AudioSilent' if is_silent else 'AudioPresent'} (level={cur_db:.1f} dBFS, thresh={thresh:.1f} dBFS)", "WARN" if is_silent else "INFO", self.state.get("syslog"))
            return ("AudioSilent" if is_silent else "AudioPresent", is_silent)

        # Default: GPI PinState
        host = cfg.get("host", "").strip()
        port = str(cfg.get("gpi_port", "1")).strip() or "1"
        pin = int(cfg.get("gpi_pin", 1))
        active_low = cfg.get("active_low", True)
        hw_active = self.gpi_cache.get((host, port), {}).get(pin, False)
        triggered = sim or hw_active
        val = ("Low" if active_low else "High") if triggered else ("High" if active_low else "Low")
        return (val, triggered)

    def _match_rule(self, pattern: str, actual: str) -> Tuple[bool, str]:
        pat = str(pattern or "*").strip()
        val = str(actual or "").strip()
        if pat == "*":
            return (True, val)
        m_rx = re.match(r"^Regex\.Match\((.*)\)$", pat, re.IGNORECASE)
        if m_rx:
            try:
                found = re.search(m_rx.group(1), val, re.IGNORECASE)
                return (bool(found), found.group(0) if found else "")
            except re.error:
                return (False, "")
        m_is = re.match(r"^Regex\.IsMatch\((.*)\)$", pat, re.IGNORECASE)
        if m_is:
            try:
                return (bool(re.search(m_is.group(1), val, re.IGNORECASE)), val)
            except re.error:
                return (False, "")
        norm = lambda s: "low" if s.lower() in ("low", "l") else ("high" if s.lower() in ("high", "h") else s.lower())
        return (norm(pat) == norm(val), val)

    def _evaluate_flow(self, flow: Dict[str, Any]) -> Tuple[Dict[str, bool], Dict[str, str]]:
        nodes = flow.get("nodes", [])
        wires = flow.get("wires", [])
        node_map = {n["id"]: n for n in nodes}
        states: Dict[str, bool] = {}
        values: Dict[str, str] = {}

        for n in nodes:
            if n.get("kind") == "input":
                val, b = self._get_start_point_value(n)
                values[n["id"]] = val
                states[n["id"]] = b
            else:
                values[n["id"]] = "False"
                states[n["id"]] = False

        for _ in range(len(nodes) + 2):
            for n in nodes:
                nid = n["id"]
                kind = n.get("kind")
                if kind == "input":
                    continue
                if n.get("enabled") is False:
                    states[nid] = False
                    values[nid] = "Disabled"
                    continue
                inc_ids = [w["from"] for w in wires if w["to"] == nid and w["from"] in node_map and node_map[w["from"]].get("enabled") is not False]
                inc_bools = [states[i] for i in inc_ids]
                inc_vals = [values[i] for i in inc_ids]

                if kind == "output":
                    states[nid] = any(inc_bools)
                    values[nid] = inc_vals[0] if inc_vals else "False"
                elif kind == "translator":
                    if not inc_ids:
                        states[nid] = False
                        values[nid] = "False"
                        continue
                    cfg = n.get("config", {})
                    in_val = inc_vals[0]
                    rules = cfg.get("rules") or [{"from": "Low", "to": "True"}, {"from": "*", "to": "False"}]
                    for r in rules:
                        ok, cap = self._match_rule(r.get("from", "*"), in_val)
                        if ok:
                            to_raw = str(r.get("to", "*")).strip()
                            if to_raw.lower() != "<nochange>":
                                out_val = cap if to_raw == "*" else to_raw.replace("*", cap)
                                values[nid] = out_val
                                states[nid] = self._to_bool(out_val)
                            break
                elif kind == "delay":
                    cfg = n.get("config", {})
                    wait_ms = max(0, int(cfg.get("delay_ms", 1000) or 0))
                    raw_val = inc_vals[0] if inc_vals else "False"
                    now_m = time.monotonic()
                    if nid not in self.delay_last_raw:
                        self.delay_last_raw[nid] = raw_val
                        self.delay_output_val[nid] = raw_val
                    elif self.delay_last_raw[nid] != raw_val:
                        self.delay_last_raw[nid] = raw_val
                        self.delay_start_ts[nid] = now_m
                    if nid in self.delay_start_ts and (now_m - self.delay_start_ts[nid]) >= (wait_ms / 1000.0):
                        self.delay_output_val[nid] = self.delay_last_raw[nid]
                        del self.delay_start_ts[nid]
                    out_v = self.delay_output_val.get(nid, "False")
                    values[nid] = out_v
                    states[nid] = self._to_bool(out_v)
                elif kind == "gate":
                    if not inc_ids:
                        states[nid] = False
                        values[nid] = "False"
                        continue
                    cfg = n.get("config", {})
                    gt = cfg.get("gate_type", "gate_and")
                    if gt == "passthrough":
                        values[nid] = inc_vals[0]
                        states[nid] = inc_bools[0]
                    elif gt == "relay":
                        if inc_bools[0] and len(inc_vals) >= 2:
                            values[nid] = inc_vals[1]
                            states[nid] = inc_bools[1]
                        else:
                            values[nid] = "False"
                            states[nid] = False
                    elif gt == "equality":
                        ci = cfg.get("case_insensitive", True)
                        norm_eq = lambda v: str(v).lower() if ci else str(v)
                        eq = len(inc_vals) >= 2 and all(norm_eq(v) == norm_eq(inc_vals[0]) for v in inc_vals)
                        states[nid] = eq
                        values[nid] = "True" if eq else "False"
                    else:
                        if gt == "gate_and":
                            res = all(inc_bools)
                        elif gt == "gate_or":
                            res = any(inc_bools)
                        elif gt == "gate_nand":
                            res = not all(inc_bools)
                        elif gt == "gate_nor":
                            res = not any(inc_bools)
                        elif gt == "gate_xor":
                            res = (sum(1 for b in inc_bools if b) % 2) == 1
                        elif gt == "gate_xnor":
                            res = all(b == inc_bools[0] for b in inc_bools)
                        elif gt == "gate_not":
                            res = not inc_bools[0]
                        else:
                            res = all(inc_bools)
                        states[nid] = res
                        values[nid] = "True" if res else "False"

        return states, values

    async def evaluate_and_apply(self) -> None:
        devices = self.state.get("devices", [])
        desired_by_dev: Dict[str, Dict[int, bool]] = {d["id"]: {i: False for i in range(1, 6)} for d in devices}

        for d in devices:
            d["segment_states"] = {s: False for s in ("red", "yellow", "green", "blue", "white")}
            d["segment_patterns"] = {s: "solid" for s in ("red", "yellow", "green", "blue", "white")}
            d["onair85_mode"] = "off"
            d["sign_active"] = False

        for flow in self.state.get("flows", []):
            if not flow.get("enabled", True):
                continue
            states, values = self._evaluate_flow(flow)
            for n in flow.get("nodes", []):
                if n.get("kind") != "output" or n.get("enabled") is False:
                    continue
                nid = n["id"]
                active = bool(states.get(nid, False))
                in_val = values.get(nid, "False")
                prev = bool(self.endpoint_prev_trigger.get(nid, False))
                rising = active and not prev
                self.endpoint_prev_trigger[nid] = active

                cfg = n.get("config", {})
                target_id = cfg.get("device_id", "")

                if target_id == "__memory_slot__":
                    slot = next((m for m in self.state.get("memory_slots", []) if m["id"] == cfg.get("memory_slot_id")), None)
                    if slot:
                        act = cfg.get("mem_action", "trigger")
                        if act == "set_value":
                            slot["value"] = self._to_bool(in_val) if slot.get("type") == "latching" else in_val
                        elif rising and (act == "trigger" or slot.get("type") == "latching"):
                            slot["value"] = not bool(slot.get("value", False))
                    continue

                if target_id == "__timer__":
                    tmr = next((t for t in self.state.get("timers", []) if t["id"] == cfg.get("timer_id")), None)
                    if tmr and cfg.get("timer_action", "Enabled") == "Enabled":
                        tmr["enabled"] = active
                    continue

                dev = next((d for d in devices if d["id"] == target_id), None)
                if not dev:
                continue

            action = cfg.get("action", "follow")
            dtype = dev.get("device_type", "litt")

            if dtype == "titus_bpl":
                if action == "swap":
                    if rising:
                        dev["_swap_bpl"] = not dev.get("_swap_bpl", False)
                    if not dev.get("_swap_bpl", False):
                        continue
                elif not active:
                    continue
                mode = cfg.get("bpl_mode", "steady_on")
                dev["onair85_mode"] = mode
                dev["sign_active"] = True
                _, mask = ONAIR85_MODES.get(mode, ONAIR85_MODES["steady_on"])
                pin_map = dev.get("onair85_pin_map", {"in1": 1, "in2": 2, "in3": 3, "in4": 4})
                for idx, k in enumerate(("in1", "in2", "in3", "in4")):
                    pin = int(pin_map.get(k, idx + 1))
                    if 1 <= pin <= 5:
                        desired_by_dev[dev["id"]][pin] = bool(mask[idx])

            elif dtype in ("axia_node", "axia_console"):
                pin = int(cfg.get("gpo_pin", 1))
                skey = f"_swap_p{pin}"
                if action == "swap":
                    if rising:
                        dev[skey] = not dev.get(skey, False)
                    if not dev.get(skey, False):
                        continue
                elif not active:
                    continue
                if 1 <= pin <= 5:
                    desired_by_dev[dev["id"]][pin] = True

            else:
                    seg = cfg.get("segment", "red")
                    skey = f"_swap_{seg}"
                    if action == "swap":
                        if rising:
                            dev[skey] = not dev.get(skey, False)
                        if not dev.get(skey, False):
                            continue
                    elif not active:
                        continue
                    dev["segment_states"][seg] = True
                    dev.setdefault("segment_patterns", {})[seg] = cfg.get("pattern", "solid")
                    pin_map = dev.get("segment_pin_map", {"red": 1, "yellow": 2, "green": 3, "blue": 4, "white": 5})
                    pin = int(pin_map.get(seg, 1))
                    if 1 <= pin <= 5:
                        desired_by_dev[dev["id"]][pin] = True

        for dev in devices:
            pins = desired_by_dev.get(dev["id"], {i: False for i in range(1, 6)})
            dev["pin_states"] = {str(k): v for k, v in pins.items()}
            await self.lwrp.set_gpo_pins(dev, pins)

    def public_snapshot(self) -> Dict[str, Any]:
        return {
            "devices": self.state.get("devices", []),
            "patch_views": self.state.get("patch_views", ["All Patches", "Studios", "On-Air Tallies"]),
            "flows": self.state.get("flows", []),
            "memory_slots": self.state.get("memory_slots", []),
            "timers": self.state.get("timers", []),
            "sched_resources": self.state.get("sched_resources", []),
            "sched_templates": self.state.get("sched_templates", []),
            "sched_calendars": self.state.get("sched_calendars", []),
            "syslog": self.state.get("syslog", {"enabled": False, "host": "", "port": 514}),
            "logs": self.logger.entries[-300:],
            "sim_inputs": self.sim_inputs,
        }

    async def broadcast_state(self) -> None:
        if not self.ws_clients:
            return
        payload = json.dumps({"type": "state", "data": self.public_snapshot()})
        dead = []
        for ws in self.ws_clients:
            try:
                await ws.send_text(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            if ws in self.ws_clients:
                self.ws_clients.remove(ws)


controller = PulseGridController()
app = FastAPI(title="PULSEGRID Broadcast Telemetry & Patchbay Controller")


@app.on_event("startup")
async def on_startup() -> None:
    await controller.start()


# ---------------------------------------------------------------------------
# Pydantic Models
# ---------------------------------------------------------------------------
class DeviceIn(BaseModel):
    name: str
    device_type: str = "axia_node"
    parent_device_id: str = ""
    host: str = ""
    port: int = 93
    enable_gpio: bool = True
    enable_audio: bool = False
    gpio_port: str = "1"
    active_low: bool = True
    segment_pin_map: Dict[str, int] = Field(default_factory=lambda: {"red": 1, "yellow": 2, "green": 3, "blue": 4, "white": 5})
    segment_labels: Dict[str, str] = Field(default_factory=lambda: {"red": "ON AIR", "yellow": "HOT MIC", "green": "PHONE", "blue": "CODEC", "white": "DOOR"})
    onair85_pin_map: Dict[str, int] = Field(default_factory=lambda: {"in1": 1, "in2": 2, "in3": 3, "in4": 4})
    standby_blue: bool = True
    lw_channel: str = ""


class FlowIn(BaseModel):
    name: str
    view: str = "Studios"
    enabled: bool = True
    nodes: List[Dict[str, Any]] = Field(default_factory=list)
    wires: List[Dict[str, Any]] = Field(default_factory=list)


class ViewIn(BaseModel):
    name: str


class MemorySlotIn(BaseModel):
    type: str = "latching"
    name: str
    value: Any = False
    startup_state: str = "LastKnown"
    startup_value: str = ""
    persistent: bool = True
    range: str = "1-10"
    loop_action: str = "Both"
    included_slots: str = ""
    pattern: str = "{0}"
    ts_format: str = "iso"


class TimerIn(BaseModel):
    name: str
    timer_type: str = "day_of_week"
    days: List[int] = Field(default_factory=lambda: [1, 2, 3, 4, 5])
    start_time: str = "09:00:00"
    end_time: str = "12:00:00"
    interval_ms: int = 5000
    autoreset: bool = False
    repeat_minutes: int = 30
    duration_minutes: int = 5
    offset_minutes: int = 0
    start_dt: str = ""
    end_dt: str = ""
    enabled: bool = True


class ResourceIn(BaseModel):
    name: str
    description: str = ""
    color: str = "#16a34a"
    start_slot_id: str = ""
    start_value: str = ""
    end_slot_id: str = ""
    end_value: str = "Automation"


class TemplateIn(BaseModel):
    name: str
    color: str = "#16a34a"
    color_by_resource: bool = True
    timer_type: str = "one_time"
    days: List[int] = Field(default_factory=lambda: [1, 2, 3, 4, 5])
    duration: str = "01:00:00"
    start_prop_by_res: bool = True
    start_slot_id: str = ""
    start_val_by_res: bool = False
    start_value: str = ""
    end_prop_by_res: bool = True
    end_slot_id: str = ""
    end_val_by_res: bool = True
    end_value: str = ""


class CalendarIn(BaseModel):
    name: str
    description: str = ""


class SyslogIn(BaseModel):
    enabled: bool = False
    host: str = ""
    port: int = 514


# ---------------------------------------------------------------------------
# REST & WebSocket Endpoints
# ---------------------------------------------------------------------------
@app.get("/api/state")
async def get_state() -> JSONResponse:
    return JSONResponse(controller.public_snapshot())


@app.post("/api/devices")
async def add_device(payload: DeviceIn) -> JSONResponse:
    data = payload.dict()
    if data.get("parent_device_id"):
        parent = next((d for d in controller.state.get("devices", []) if d["id"] == data["parent_device_id"]), None)
        if parent:
            data["host"] = parent.get("host", "")
            data["port"] = int(parent.get("port", 93))
    dev = {
        "id": f"dev-{uuid.uuid4().hex[:6]}",
        "connected": False,
        "segment_states": {"red": False, "yellow": False, "green": False, "blue": False, "white": False},
        "pin_states": {"1": False, "2": False, "3": False, "4": False, "5": False},
        "gpi_states": {"1": False, "2": False, "3": False, "4": False, "5": False},
        "onair85_mode": "off",
        "sign_active": False,
        "audio_db": -60.0,
        **data,
    }
    controller.state.setdefault("devices", []).append(dev)
    save_state(controller.state)
    controller.lwrp.sync_connections()
    controller.audio.sync_streams()
    controller.logger.log("DEVICE", f"Added device '{dev['name']}' ({dev['host']}:{dev['port']})", "INFO", controller.state.get("syslog"))
    await controller.broadcast_state()
    return JSONResponse(dev)


@app.put("/api/devices/{dev_id}")
async def update_device(dev_id: str, payload: DeviceIn) -> JSONResponse:
    devices = controller.state.get("devices", [])
    dev = next((d for d in devices if d["id"] == dev_id), None)
    if not dev:
        raise HTTPException(status_code=404, detail="Device not found")
    data = payload.dict()
    if data.get("parent_device_id"):
        parent = next((d for d in devices if d["id"] == data["parent_device_id"]), None)
        if parent:
            data["host"] = parent.get("host", "")
            data["port"] = int(parent.get("port", 93))
    dev.update(data)
    save_state(controller.state)
    controller.lwrp.sync_connections()
    controller.audio.sync_streams()
    await controller.evaluate_and_apply()
    await controller.broadcast_state()
    return JSONResponse(dev)


@app.delete("/api/devices/{dev_id}")
async def delete_device(dev_id: str) -> JSONResponse:
    controller.state["devices"] = [d for d in controller.state.get("devices", []) if d["id"] != dev_id]
    save_state(controller.state)
    controller.lwrp.sync_connections()
    controller.audio.sync_streams()
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.post("/api/views")
async def create_view(payload: ViewIn) -> JSONResponse:
    name = payload.name.strip()
    views = controller.state.setdefault("patch_views", ["All Patches", "Studios", "On-Air Tallies"])
    if name and name not in views:
        views.append(name)
        save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"patch_views": views})


@app.post("/api/flows")
async def add_flow(payload: FlowIn) -> JSONResponse:
    flow = {"id": f"flow-{uuid.uuid4().hex[:6]}", **payload.dict()}
    controller.state.setdefault("flows", []).append(flow)
    save_state(controller.state)
    controller.audio.sync_streams()
    await controller.evaluate_and_apply()
    await controller.broadcast_state()
    return JSONResponse(flow)


@app.put("/api/flows/{flow_id}")
async def update_flow(flow_id: str, payload: FlowIn) -> JSONResponse:
    flow = next((f for f in controller.state.get("flows", []) if f["id"] == flow_id), None)
    if not flow:
        raise HTTPException(status_code=404, detail="Patch not found")
    flow.update(payload.dict())
    save_state(controller.state)
    controller.audio.sync_streams()
    await controller.evaluate_and_apply()
    await controller.broadcast_state()
    return JSONResponse(flow)


@app.delete("/api/flows/{flow_id}")
async def delete_flow(flow_id: str) -> JSONResponse:
    controller.state["flows"] = [f for f in controller.state.get("flows", []) if f["id"] != flow_id]
    save_state(controller.state)
    controller.audio.sync_streams()
    await controller.evaluate_and_apply()
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


class SimInputIn(BaseModel):
    draft_flow: Optional[Dict[str, Any]] = None


@app.post("/api/sim-input/{node_id}")
async def toggle_sim_input(node_id: str, payload: Optional[SimInputIn] = None) -> JSONResponse:
    cur = bool(controller.sim_inputs.get(node_id, False))
    controller.sim_inputs[node_id] = not cur
    if payload and payload.draft_flow:
        df = payload.draft_flow
        existing = next((f for f in controller.state.get("flows", []) if f["id"] == df.get("id")), None)
        if existing:
            existing.update(df)
        else:
            temp_id = df.get("id") or "__draft_preview__"
            controller.state["flows"] = [f for f in controller.state.get("flows", []) if f["id"] != temp_id]
            controller.state["flows"].append({**df, "id": temp_id})
    await controller.evaluate_and_apply()
    await controller.broadcast_state()
    return JSONResponse({"node_id": node_id, "active": controller.sim_inputs[node_id]})


@app.post("/api/memory-slots")
async def create_memory_slot(payload: MemorySlotIn) -> JSONResponse:
    slot = {"id": f"mem-{uuid.uuid4().hex[:6]}", **payload.dict()}
    controller.state.setdefault("memory_slots", []).append(slot)
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse(slot)


@app.post("/api/memory-slots/{slot_id}/toggle")
async def toggle_memory_slot(slot_id: str) -> JSONResponse:
    slot = next((m for m in controller.state.get("memory_slots", []) if m["id"] == slot_id), None)
    if slot:
        slot["value"] = not bool(slot.get("value", False))
        save_state(controller.state)
        await controller.evaluate_and_apply()
        await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.delete("/api/memory-slots/{slot_id}")
async def delete_memory_slot(slot_id: str) -> JSONResponse:
    controller.state["memory_slots"] = [m for m in controller.state.get("memory_slots", []) if m["id"] != slot_id]
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.post("/api/timers")
async def create_timer(payload: TimerIn) -> JSONResponse:
    tmr = {"id": f"tmr-{uuid.uuid4().hex[:6]}", "elapsed": False, "elapsed_end": False, **payload.dict()}
    controller.state.setdefault("timers", []).append(tmr)
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse(tmr)


@app.delete("/api/timers/{timer_id}")
async def delete_timer(timer_id: str) -> JSONResponse:
    controller.state["timers"] = [t for t in controller.state.get("timers", []) if t["id"] != timer_id]
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.post("/api/sched/resources")
async def create_sched_resource(payload: ResourceIn) -> JSONResponse:
    res = {"id": f"res-{uuid.uuid4().hex[:6]}", **payload.dict()}
    controller.state.setdefault("sched_resources", []).append(res)
    cals = controller.state.get("sched_calendars", [])
    if cals:
        cals[0].setdefault("resource_ids", []).append(res["id"])
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse(res)


@app.delete("/api/sched/resources/{res_id}")
async def delete_sched_resource(res_id: str) -> JSONResponse:
    controller.state["sched_resources"] = [r for r in controller.state.get("sched_resources", []) if r["id"] != res_id]
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.post("/api/sched/templates")
async def create_sched_template(payload: TemplateIn) -> JSONResponse:
    tpl = {"id": f"tpl-{uuid.uuid4().hex[:6]}", **payload.dict()}
    controller.state.setdefault("sched_templates", []).append(tpl)
    cals = controller.state.get("sched_calendars", [])
    if cals:
        cals[0].setdefault("template_ids", []).append(tpl["id"])
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse(tpl)


@app.put("/api/sched/templates/{tpl_id}")
async def update_sched_template(tpl_id: str, payload: TemplateIn) -> JSONResponse:
    tpl = next((t for t in controller.state.get("sched_templates", []) if t["id"] == tpl_id), None)
    if not tpl:
        raise HTTPException(status_code=404, detail="Template not found")
    tpl.update(payload.dict())
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse(tpl)


@app.delete("/api/sched/templates/{tpl_id}")
async def delete_sched_template(tpl_id: str) -> JSONResponse:
    controller.state["sched_templates"] = [t for t in controller.state.get("sched_templates", []) if t["id"] != tpl_id]
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.post("/api/sched/calendars")
async def create_sched_calendar(payload: CalendarIn) -> JSONResponse:
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Calendar name required")
    cal = {
        "id": f"cal-{uuid.uuid4().hex[:6]}",
        "name": name,
        "description": payload.description.strip(),
        "resource_ids": [r["id"] for r in controller.state.get("sched_resources", [])],
        "template_ids": [t["id"] for t in controller.state.get("sched_templates", [])],
    }
    controller.state.setdefault("sched_calendars", []).append(cal)
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse(cal)


@app.delete("/api/sched/calendars/{cal_id}")
async def delete_sched_calendar(cal_id: str) -> JSONResponse:
    cals = controller.state.get("sched_calendars", [])
    if len(cals) <= 1:
        raise HTTPException(status_code=400, detail="At least one calendar must remain")
    controller.state["sched_calendars"] = [c for c in cals if c["id"] != cal_id]
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.post("/api/syslog")
async def save_syslog(payload: SyslogIn) -> JSONResponse:
    controller.state["syslog"] = payload.dict()
    save_state(controller.state)
    controller.logger.log("SYSLOG", f"Syslog config updated (enabled={payload.enabled})", "INFO", controller.state.get("syslog"))
    await controller.broadcast_state()
    return JSONResponse(controller.state["syslog"])


@app.post("/api/syslog/test")
async def test_syslog() -> JSONResponse:
    cfg = controller.state.get("syslog", {})
    controller.logger.log("SYSLOG", "Test syslog packet dispatched from PULSEGRID", "INFO", cfg)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.post("/api/logs/clear")
async def clear_logs() -> JSONResponse:
    controller.logger.entries.clear()
    controller.logger.log("SYSTEM", "Log buffer cleared", "INFO")
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    controller.ws_clients.append(ws)
    try:
        await ws.send_text(json.dumps({"type": "state", "data": controller.public_snapshot()}))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        if ws in controller.ws_clients:
            controller.ws_clients.remove(ws)


# ---------------------------------------------------------------------------
# Single-Page Web UI (Embedded HTML/CSS/JS)
# ---------------------------------------------------------------------------
INDEX_HTML = r"""<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PULSEGRID — Broadcast Telemetry, Patchbay &amp; Studio Signal Matrix</title>
  <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='7' fill='%2309090b' stroke='%2327272a' stroke-width='1.5'/%3E%3Cg fill='%23a1a1aa'%3E%3Ccircle cx='12.5' cy='4' r='1.1'/%3E%3Ccircle cx='16' cy='4' r='1.1'/%3E%3Ccircle cx='19.5' cy='4' r='1.1'/%3E%3C/g%3E%3Cg fill='%23ef4444'%3E%3Ccircle cx='12.5' cy='7.5' r='1.25'/%3E%3Ccircle cx='16' cy='7.5' r='1.25'/%3E%3Ccircle cx='19.5' cy='7.5' r='1.25'/%3E%3C/g%3E%3Cg fill='%23eab308'%3E%3Ccircle cx='12.5' cy='11' r='1.25'/%3E%3Ccircle cx='16' cy='11' r='1.25'/%3E%3Ccircle cx='19.5' cy='11' r='1.25'/%3E%3C/g%3E%3Cg fill='%2322c55e'%3E%3Ccircle cx='12.5' cy='14.5' r='1.25'/%3E%3Ccircle cx='16' cy='14.5' r='1.25'/%3E%3Ccircle cx='19.5' cy='14.5' r='1.25'/%3E%3C/g%3E%3Cg fill='%233b82f6'%3E%3Ccircle cx='12.5' cy='18' r='1.25'/%3E%3Ccircle cx='16' cy='18' r='1.25'/%3E%3Ccircle cx='19.5' cy='18' r='1.25'/%3E%3C/g%3E%3Cg fill='%2371717a'%3E%3Ccircle cx='12.5' cy='22' r='1.1'/%3E%3Ccircle cx='16' cy='22' r='1.1'/%3E%3Ccircle cx='19.5' cy='22' r='1.1'/%3E%3Ccircle cx='12.5' cy='25' r='1.1'/%3E%3Ccircle cx='16' cy='25' r='1.1'/%3E%3Ccircle cx='19.5' cy='25' r='1.1'/%3E%3Ccircle cx='10.5' cy='28' r='1.1'/%3E%3Ccircle cx='14.2' cy='28' r='1.1'/%3E%3Ccircle cx='17.8' cy='28' r='1.1'/%3E%3Ccircle cx='21.5' cy='28' r='1.1'/%3E%3C/g%3E%3C/svg%3E" />
  <script src="https://cdn.tailwindcss.com"></script>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;700;800&display=swap" rel="stylesheet" />
  <style>
    body { font-family: 'Inter', sans-serif; background-color: #09090b; color: #f4f4f5; }
    .font-mono-tech { font-family: 'JetBrains Mono', monospace; }
    .litt-cylinder-body { position: relative; overflow: hidden; background: linear-gradient(90deg, rgba(0,0,0,0.34) 0%, rgba(255,255,255,0.14) 26%, rgba(255,255,255,0.03) 55%, rgba(0,0,0,0.42) 100%); }
    .litt-metal-cap { background: linear-gradient(90deg, #9fa6b0 0%, #c6ccd4 26%, #d5dbe2 48%, #a6adb7 78%, #858d97 100%); }
    .litt-metal-ring { background: linear-gradient(90deg, #8e96a0 0%, #bcc3cc 28%, #ced4dc 50%, #969ea8 80%, #78808a 100%); }
    .litt-base-housing { background: linear-gradient(90deg, #98a0aa 0%, #c1c8d0 24%, #d1d7de 46%, #9da5af 76%, #7d858f 100%); }
    .litt-groove-slot { background: linear-gradient(90deg, #27272a 0%, #52525b 45%, #18181b 100%); }
    .seg-off-red { background-color: #361316; color: #fca5a5; }
    .seg-off-yellow { background-color: #35290e; color: #fde047; }
    .seg-off-green { background-color: #0e301d; color: #86efac; }
    .seg-off-blue { background-color: #10243e; color: #93c5fd; }
    .seg-off-white { background-color: #2c2f36; color: #d4d4d8; }
    .seg-on-red { background-color: #ef4444; box-shadow: 0 0 22px rgba(239,68,68,0.75); color: #ffffff; }
    .seg-on-yellow { background-color: #eab308; box-shadow: 0 0 22px rgba(234,179,8,0.75); color: #18181b; }
    .seg-on-green { background-color: #22c55e; box-shadow: 0 0 22px rgba(34,197,94,0.75); color: #ffffff; }
    .seg-on-blue { background-color: #3b82f6; box-shadow: 0 0 22px rgba(59,130,246,0.75); color: #ffffff; }
    .seg-on-white { background-color: #f8fafc; box-shadow: 0 0 24px rgba(248,250,252,0.85); color: #09090b; }
    .bpl-acrylic-blade { position: relative; border-radius: 3px; transition: all 0.14s ease; }
    .bpl-standby-blue { background: linear-gradient(135deg, rgba(29, 78, 216, 0.30) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.32) 100%); border: 1.5px solid #3b82f6; box-shadow: 0 0 22px rgba(37, 99, 235, 0.65); }
    .bpl-onair-red { background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%); border: 1.5px solid #ef4444; box-shadow: 0 0 22px rgba(239, 68, 68, 0.75); }
    .bpl-dark-off { background: linear-gradient(135deg, rgba(39, 39, 42, 0.35) 0%, rgba(9, 9, 11, 0.85) 100%); border: 1.5px solid #3f3f46; }
    @keyframes pg-flash { 0%, 49% { opacity: 1; } 50%, 100% { opacity: 0.22; } }
    @keyframes pg-flash-inv { 0%, 49% { opacity: 0.22; } 50%, 100% { opacity: 1; } }
    @keyframes pg-double { 0%, 14%, 28%, 42% { opacity: 1; } 15%, 27%, 43%, 100% { opacity: 0.22; } }
    @keyframes pg-triple { 0%, 10%, 20%, 30%, 40%, 50% { opacity: 1; } 11%, 19%, 31%, 39%, 51%, 100% { opacity: 0.22; } }
    @keyframes pg-pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.32; } }
    @keyframes pg-heartbeat { 0%, 14%, 28%, 44% { opacity: 1; } 18%, 24%, 55%, 100% { opacity: 0.25; } }
    @keyframes pg-sos {
      0%, 6%, 12%, 18%, 24%, 30%, 38%, 50%, 56%, 68%, 74%, 86%, 90%, 94% { opacity: 1; }
      7%, 11%, 19%, 23%, 31%, 37%, 51%, 55%, 69%, 73%, 87%, 89%, 95%, 100% { opacity: 0.2; }
    }
    .anim-flashing, .anim-blink { animation: pg-flash 0.9s infinite; }
    .anim-slow_flash, .anim-flash_slow { animation: pg-flash 1.8s infinite; }
    .anim-flash_slow_inv { animation: pg-flash-inv 1.8s infinite; }
    .anim-fast_flash, .anim-flash { animation: pg-flash 0.35s infinite; }
    .anim-flash_inv { animation: pg-flash-inv 0.35s infinite; }
    .anim-crazy_flash { animation: pg-flash 0.16s infinite; }
    .anim-double_pulse, .anim-pulse_sequence { animation: pg-double 1.2s infinite; }
    .anim-triple_flash, .anim-triple_strobe { animation: pg-triple 1.3s infinite; }
    .anim-pulse, .anim-around_world { animation: pg-pulse 1.4s ease-in-out infinite; }
    .anim-heartbeat { animation: pg-heartbeat 1.3s infinite; }
    .anim-sos { animation: pg-sos 2.8s infinite; }
    .anim-half_brightness { opacity: 0.62; }
    .anim-quarter_bright { opacity: 0.38; }
    /* Red-to-Blue ON-AIR 85 Dual-Color Animations */
    @keyframes pg-bpl-rb-flash {
      0%, 49% {
        background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%);
        border-color: #ef4444;
        box-shadow: 0 0 22px rgba(239, 68, 68, 0.75);
      }
      50%, 100% {
        background: linear-gradient(135deg, rgba(29, 78, 216, 0.32) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.34) 100%);
        border-color: #3b82f6;
        box-shadow: 0 0 22px rgba(37, 99, 235, 0.70);
      }
    }
    @keyframes pg-bpl-rb-double {
      0%, 14%, 28%, 42% {
        background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%);
        border-color: #ef4444;
        box-shadow: 0 0 22px rgba(239, 68, 68, 0.75);
      }
      15%, 27%, 43%, 100% {
        background: linear-gradient(135deg, rgba(29, 78, 216, 0.32) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.34) 100%);
        border-color: #3b82f6;
        box-shadow: 0 0 22px rgba(37, 99, 235, 0.70);
      }
    }
    @keyframes pg-bpl-rb-triple {
      0%, 10%, 20%, 30%, 40%, 50% {
        background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%);
        border-color: #ef4444;
        box-shadow: 0 0 22px rgba(239, 68, 68, 0.75);
      }
      11%, 19%, 31%, 39%, 51%, 100% {
        background: linear-gradient(135deg, rgba(29, 78, 216, 0.32) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.34) 100%);
        border-color: #3b82f6;
        box-shadow: 0 0 22px rgba(37, 99, 235, 0.70);
      }
    }
    @keyframes pg-bpl-rb-pulse {
      0%, 100% {
        background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%);
        border-color: #ef4444;
        box-shadow: 0 0 22px rgba(239, 68, 68, 0.75);
      }
      50% {
        background: linear-gradient(135deg, rgba(29, 78, 216, 0.32) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.34) 100%);
        border-color: #3b82f6;
        box-shadow: 0 0 22px rgba(37, 99, 235, 0.70);
      }
    }
    @keyframes pg-bpl-rb-heartbeat {
      0%, 14%, 28%, 44% {
        background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%);
        border-color: #ef4444;
        box-shadow: 0 0 22px rgba(239, 68, 68, 0.75);
      }
      18%, 24%, 55%, 100% {
        background: linear-gradient(135deg, rgba(29, 78, 216, 0.32) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.34) 100%);
        border-color: #3b82f6;
        box-shadow: 0 0 22px rgba(37, 99, 235, 0.70);
      }
    }
    @keyframes pg-bpl-rb-sos {
      0%, 6%, 12%, 18%, 24%, 30%, 38%, 50%, 56%, 68%, 74%, 86%, 90%, 94% {
        background: linear-gradient(135deg, rgba(239, 68, 68, 0.34) 0%, rgba(35, 10, 14, 0.72) 50%, rgba(220, 38, 38, 0.36) 100%);
        border-color: #ef4444;
        box-shadow: 0 0 22px rgba(239, 68, 68, 0.75);
      }
      7%, 11%, 19%, 23%, 31%, 37%, 51%, 55%, 69%, 73%, 87%, 89%, 95%, 100% {
        background: linear-gradient(135deg, rgba(29, 78, 216, 0.32) 0%, rgba(15, 23, 42, 0.72) 50%, rgba(37, 99, 235, 0.34) 100%);
        border-color: #3b82f6;
        box-shadow: 0 0 22px rgba(37, 99, 235, 0.70);
      }
    }
    .bpl-rb-flashing, .bpl-rb-blink { animation: pg-bpl-rb-flash 0.9s infinite; }
    .bpl-rb-slow_flash { animation: pg-bpl-rb-flash 1.8s infinite; }
    .bpl-rb-fast_flash, .bpl-rb-flash { animation: pg-bpl-rb-flash 0.35s infinite; }
    .bpl-rb-crazy_flash { animation: pg-bpl-rb-flash 0.16s infinite; }
    .bpl-rb-double_pulse { animation: pg-bpl-rb-double 1.2s infinite; }
    .bpl-rb-triple_flash, .bpl-rb-triple_strobe { animation: pg-bpl-rb-triple 1.3s infinite; }
    .bpl-rb-pulse, .bpl-rb-around_world { animation: pg-bpl-rb-pulse 1.4s ease-in-out infinite; }
    .bpl-rb-heartbeat { animation: pg-bpl-rb-heartbeat 1.3s infinite; }
    .bpl-rb-sos { animation: pg-bpl-rb-sos 2.8s infinite; }
    .flow-grid-bg { background-color: #09090b; background-image: radial-gradient(rgba(161, 161, 170, 0.14) 1.25px, transparent 1.25px); background-size: 20px 20px; }
    .flow-node { position: absolute; width: 200px; border-radius: 6px; background: #141417; border: 1px solid #3f3f46; box-shadow: 0 8px 20px rgba(0, 0, 0, 0.65); cursor: grab; z-index: 10; }
    .flow-node.node-active { border-color: #10b981; box-shadow: 0 0 16px rgba(16, 185, 129, 0.45); }
    .flow-node.node-bypassed { opacity: 0.48; border-style: dashed; border-color: #52525b; }
    .flow-port { width: 14px; height: 14px; border-radius: 9999px; background: #27272a; border: 2px solid #a1a1aa; cursor: crosshair; }
    .flow-port:hover { transform: scale(1.3); background: #10b981; border-color: #ffffff; }
  </style>
</head>
<body class="min-h-screen flex flex-col">

  <!-- TOP NAVIGATION BAR -->
  <header class="border-b border-zinc-800 bg-zinc-950/90 backdrop-blur sticky top-0 z-30">
    <div class="max-w-7xl mx-auto px-4 sm:px-6 h-16 flex items-center justify-between gap-4">
      <div class="flex items-center gap-3">
        <div class="w-9 h-9 rounded-lg bg-zinc-900 border border-emerald-500/40 flex items-center justify-center shadow-[0_0_15px_rgba(16,185,129,0.18)]">
          <!-- Dot-Matrix Stack Light Emblem -->
          <svg class="w-6 h-6" viewBox="0 0 32 32" fill="none">
            <g fill="#a1a1aa"><circle cx="12.5" cy="4" r="1.1"/><circle cx="16" cy="4" r="1.1"/><circle cx="19.5" cy="4" r="1.1"/></g>
            <g fill="#ef4444"><circle cx="12.5" cy="7.5" r="1.25"/><circle cx="16" cy="7.5" r="1.25"/><circle cx="19.5" cy="7.5" r="1.25"/></g>
            <g fill="#eab308"><circle cx="12.5" cy="11" r="1.25"/><circle cx="16" cy="11" r="1.25"/><circle cx="19.5" cy="11" r="1.25"/></g>
            <g fill="#22c55e"><circle cx="12.5" cy="14.5" r="1.25"/><circle cx="16" cy="14.5" r="1.25"/><circle cx="19.5" cy="14.5" r="1.25"/></g>
            <g fill="#3b82f6"><circle cx="12.5" cy="18" r="1.25"/><circle cx="16" cy="18" r="1.25"/><circle cx="19.5" cy="18" r="1.25"/></g>
            <g fill="#71717a">
              <circle cx="12.5" cy="22" r="1.1"/><circle cx="16" cy="22" r="1.1"/><circle cx="19.5" cy="22" r="1.1"/>
              <circle cx="12.5" cy="25" r="1.1"/><circle cx="16" cy="25" r="1.1"/><circle cx="19.5" cy="25" r="1.1"/>
              <circle cx="10.5" cy="28" r="1.1"/><circle cx="14.2" cy="28" r="1.1"/><circle cx="17.8" cy="28" r="1.1"/><circle cx="21.5" cy="28" r="1.1"/>
            </g>
          </svg>
        </div>
        <div>
          <div class="flex items-center gap-2">
            <h1 class="font-mono-tech font-extrabold text-lg tracking-widest text-zinc-100">PULSE<span class="text-emerald-400">GRID</span></h1>
            <div id="header-live-stats" class="flex items-center gap-2 text-[10px] font-mono-tech uppercase px-2.5 py-0.5 rounded bg-zinc-900 text-zinc-300 border border-zinc-700/80">
              <span class="w-1.5 h-1.5 rounded-full bg-emerald-400"></span>
              <span>0/0 DEVICES ONLINE</span>
              <span class="text-zinc-600">&bull;</span>
              <span class="text-sky-300">0 ACTIVE</span>
            </div>
          </div>
          <p class="text-[11px] text-zinc-400 hidden sm:block">Broadcast Telemetry, Patchbay &amp; Studio Signal Matrix</p>
        </div>
      </div>

      <nav class="flex items-center gap-1.5 bg-zinc-900 p-1 rounded-lg border border-zinc-800">
        <button id="tab-monitor" onclick="switchTab('monitor')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700">SIGNAL MONITOR</button>
        <button id="tab-flows" onclick="switchTab('flows')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100">PATCHBAY</button>
        <button id="tab-devices" onclick="switchTab('devices')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100">DEVICES</button>
        <button id="tab-logs" onclick="switchTab('logs')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100">LOGS</button>
      </nav>
    </div>
  </header>

  <div id="toast-bar" class="hidden max-w-7xl w-full mx-auto px-4 sm:px-6 pt-3">
    <div id="toast-msg" class="px-3 py-2 rounded-lg border text-xs font-mono-tech"></div>
  </div>

  <main class="flex-1 max-w-7xl w-full mx-auto px-4 sm:px-6 py-6">
    <!-- SIGNAL MONITOR -->
    <section id="view-monitor" class="space-y-6">
      <div class="bg-zinc-900/70 border border-zinc-800 rounded-xl p-4">
        <h2 class="text-xs font-mono-tech font-bold uppercase tracking-wider text-zinc-400">FACILITY SIGNAL DEVICES</h2>
        <p class="text-xs text-zinc-500 mt-0.5">Live Yellowtec Litt &amp; Studio On-Air Light status driven by your active Patchbay patches.</p>
      </div>
      <div id="devices-grid" class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6"></div>
    </section>

    <!-- PATCHBAY -->
    <section id="view-flows" class="hidden space-y-6">
      <div id="flows-list-view" class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <div class="flex items-center gap-2.5">
              <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">PULSEGRID PATCHBAY</h2>
              <span class="text-[10px] font-mono-tech font-bold px-2 py-0.5 rounded bg-emerald-950/80 border border-emerald-700/80 text-emerald-300">EVENT ENGINE: ACTIVE</span>
            </div>
            <p class="text-xs text-zinc-400 mt-0.5">Property-driven broadcast patchbay with Start Points, List Translators, Combiners, Memory Slots, Timers &amp; Calendar Scheduling, and End Points.</p>
          </div>
          <div class="flex flex-wrap items-center gap-2 shrink-0">
            <button onclick="openTimersModal('timers')" class="px-3.5 py-2 rounded-lg bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-cyan-300 font-mono-tech font-bold text-xs uppercase">TIMERS &amp; SCHEDULE</button>
            <button onclick="openMemorySlotsModal()" class="px-3.5 py-2 rounded-lg bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-amber-300 font-mono-tech font-bold text-xs uppercase">MEMORY SLOTS</button>
            <button onclick="openFlowEditor(null)" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase">+ NEW PATCH</button>
          </div>
        </div>
        <div class="mt-4 flex flex-wrap items-center justify-between gap-2 bg-zinc-950 border border-zinc-800 rounded-lg px-3 py-2 font-mono-tech text-xs">
          <div id="patchbay-views-tabs" class="flex flex-wrap items-center gap-1.5"></div>
          <button onclick="promptNewPatchView()" class="px-2.5 py-1 rounded bg-zinc-900 hover:bg-zinc-800 border border-zinc-700 text-zinc-300 text-[10px] font-bold uppercase">+ NEW VIEW FOLDER</button>
        </div>
        <div id="saved-flows-list" class="mt-4 space-y-2.5"></div>
      </div>

      <div id="flows-builder-view" class="hidden space-y-4">
        <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-4 flex flex-col lg:flex-row lg:items-center justify-between gap-3">
          <div class="flex flex-wrap items-center gap-3">
            <button onclick="closeFlowEditor()" class="px-3 py-1.5 rounded-lg bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-zinc-200 font-mono-tech font-bold text-xs">&larr; BACK TO PATCHBAY</button>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">PATCH NAME</label>
              <input id="flow-editor-name" type="text" value="New Studio Patch" class="bg-black border border-zinc-700 rounded px-2.5 py-1 text-xs font-mono-tech font-bold text-zinc-100" />
            </div>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">VIEW FOLDER</label>
              <select id="flow-editor-view" class="bg-black border border-zinc-700 rounded px-2.5 py-1 text-xs font-mono-tech font-bold text-zinc-100"></select>
            </div>
            <label class="flex items-center gap-2 text-xs font-mono-tech text-zinc-300 cursor-pointer pt-3">
              <input id="flow-editor-enabled" type="checkbox" checked class="accent-emerald-500 w-4 h-4" /> ENABLED
            </label>
            <div>
              <label class="block text-[9px] font-mono-tech font-bold text-zinc-400 uppercase">GRID SNAP</label>
              <select id="flow-grid-snap" onchange="updateGridSnap(this.value)" class="bg-black border border-zinc-700 rounded px-2 py-1 text-xs font-mono-tech font-bold text-zinc-100">
                <option value="10">10 PX</option>
                <option value="20" selected>20 PX</option>
                <option value="40">40 PX</option>
              </select>
            </div>
          </div>
          <div class="flex flex-wrap items-center gap-2">
            <span id="flow-wire-hint" class="hidden text-[10px] font-mono-tech text-sky-300 bg-sky-950/70 border border-sky-700 px-2.5 py-1.5 rounded">CLICK TARGET INPUT PORT TO PATCH</span>
            <button id="btn-delete-selected-wire" onclick="deleteSelectedWire()" class="hidden px-3 py-2 rounded-lg bg-red-950/80 hover:bg-red-900 border border-red-700 text-red-200 font-mono-tech font-bold text-xs uppercase">DELETE WIRE</button>
            <button onclick="saveCurrentFlow()" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase">SAVE &amp; APPLY PATCH</button>
          </div>
        </div>

        <div class="flex flex-col sm:flex-row items-stretch gap-3">
          <div class="w-full sm:w-56 shrink-0 bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5 space-y-2 font-mono-tech text-xs">
            <h3 class="font-bold text-xs text-zinc-200 uppercase tracking-wider">COMPONENTS</h3>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'input')" onclick="addNodeAtCenter('input')" class="p-2.5 rounded-lg bg-emerald-950/40 border border-emerald-700/70 hover:border-emerald-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-emerald-300 text-[11px]">START POINT</div><div class="text-[9px] text-zinc-400">GPI, VX, Silence, Memory</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-emerald-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'translator')" onclick="addNodeAtCenter('translator')" class="p-2.5 rounded-lg bg-purple-950/40 border border-purple-700/70 hover:border-purple-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-purple-300 text-[11px]">TRANSLATOR</div><div class="text-[9px] text-zinc-400">List Rules (l=True, *=OFF)</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-purple-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'gate')" onclick="addNodeAtCenter('gate')" class="p-2.5 rounded-lg bg-amber-950/40 border border-amber-700/70 hover:border-amber-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-amber-300 text-[11px]">COMBINER</div><div class="text-[9px] text-zinc-400">AND, OR, RELAY, EQUALITY</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-amber-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'delay')" onclick="addNodeAtCenter('delay')" class="p-2.5 rounded-lg bg-cyan-950/40 border border-cyan-700/70 hover:border-cyan-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-cyan-300 text-[11px]">DELAY COMBINER</div><div class="text-[9px] text-zinc-400">ms Timer, Reset &amp; Clear</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-cyan-400"></span>
            </div>
            <div draggable="true" ondragstart="onPaletteDragStart(event, 'output')" onclick="addNodeAtCenter('output')" class="p-2.5 rounded-lg bg-sky-950/40 border border-sky-700/70 hover:border-sky-400 cursor-grab flex items-center justify-between">
              <div><div class="font-extrabold text-sky-300 text-[11px]">END POINT</div><div class="text-[9px] text-zinc-400">Litt, On-Air, GPO, Memory</div></div>
              <span class="w-2.5 h-2.5 rounded-full bg-sky-400"></span>
            </div>
          </div>

          <div class="flex-1 min-w-0">
            <div id="flow-canvas" ondragover="event.preventDefault()" ondrop="onCanvasDrop(event)" onclick="cancelPendingWire(event)"
              class="relative w-full h-[540px] rounded-xl border border-zinc-800 flow-grid-bg overflow-auto select-none">
              <svg id="flow-wires-svg" class="absolute inset-0 w-full h-full z-0"></svg>
              <div id="flow-nodes-layer" class="relative w-full h-full z-10"></div>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- DEVICES -->
    <section id="view-devices" class="hidden space-y-6">
      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">REGISTERED HARDWARE DEVICES</h2>
            <p class="text-xs text-zinc-400 mt-0.5">Configure Yellowtec Litt towers, Studio On-Air Lights, and Axia xNodes or Consoles (Quasar / Fusion / IQx).</p>
          </div>
          <button onclick="openDeviceModal(null)" class="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase shrink-0">+ NEW DEVICE</button>
        </div>
        <div id="registered-devices-list" class="mt-4 space-y-2.5"></div>
      </div>
    </section>

    <!-- LOGS -->
    <section id="view-logs" class="hidden space-y-6">
      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 space-y-4">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-4 pb-4 border-b border-zinc-800">
          <div>
            <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">CONTROLLER EVENT LOGS &amp; SYSLOG</h2>
            <p class="text-xs text-zinc-400 mt-0.5">Real-time LWRP, Patchbay, and hardware state audit trail with plaintext export and UDP Syslog streaming.</p>
          </div>
          <div class="flex items-center gap-2 shrink-0">
            <button onclick="exportPlaintextLogs()" class="px-3.5 py-2 rounded-lg bg-sky-950/80 hover:bg-sky-900 border border-sky-700 text-sky-300 font-mono-tech font-bold text-xs uppercase">EXPORT .TXT LOG</button>
            <button onclick="clearEventLogs()" class="px-3.5 py-2 rounded-lg bg-red-950/70 hover:bg-red-900 border border-red-800 text-red-300 font-mono-tech font-bold text-xs uppercase">CLEAR LOGS</button>
          </div>
        </div>
        <form onsubmit="saveSyslogConfig(event)" class="bg-zinc-950 border border-zinc-800 rounded-lg p-3.5 flex flex-wrap items-end gap-3 font-mono-tech text-xs">
          <label class="flex items-center gap-2 text-zinc-200 font-bold cursor-pointer pb-1.5">
            <input id="syslog-enabled" type="checkbox" class="accent-emerald-500 w-4 h-4" /> REMOTE SYSLOG (UDP)
          </label>
          <div class="flex-1 min-w-[160px]">
            <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">SYSLOG SERVER IP / HOST</label>
            <input id="syslog-host" type="text" placeholder="192.168.1.100" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
          </div>
          <div class="w-24">
            <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">PORT</label>
            <input id="syslog-port" type="number" value="514" min="1" max="65535" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
          </div>
          <button type="submit" class="px-3.5 py-1.5 rounded bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-extrabold uppercase">SAVE SYSLOG</button>
          <button type="button" onclick="sendTestSyslog()" class="px-3 py-1.5 rounded bg-zinc-800 hover:bg-zinc-700 border border-zinc-700 text-zinc-200 font-bold uppercase">TEST PACKET</button>
        </form>
        <div id="event-logs-console" class="h-80 overflow-y-auto bg-black border border-zinc-800 rounded-lg p-3 font-mono-tech text-[11px] space-y-1.5"></div>
      </div>
    </section>
  </main>

  <!-- DEVICE MODAL -->
  <div id="device-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-lg w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[90vh] overflow-y-auto">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 id="device-modal-title" class="font-extrabold text-sm text-zinc-100 uppercase">ADD NEW DEVICE</h3>
        <button onclick="closeDeviceModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <form id="device-form" onsubmit="handleSaveDevice(event)" class="space-y-3">
        <input type="hidden" id="edit-device-id" value="" />
        <div class="grid grid-cols-2 gap-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DEVICE / FIXTURE TYPE</label>
            <select id="dev-type" onchange="toggleDeviceTypeFields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-sky-300 font-bold uppercase">
              <optgroup label="NETWORK DEVICES">
                <option value="axia_node">AXIA XNODE (GPIO / AUDIO)</option>
                <option value="axia_console">AXIA CONSOLE (IQX / QUASAR / FUSION)</option>
              </optgroup>
              <optgroup label="TALLY FIXTURES (ATTACHED TO XNODE)">
                <option value="litt">YELLOWTEC LITT LIGHT</option>
                <option value="titus_bpl">ON AIR LIGHT (ON-AIR 85)</option>
              </optgroup>
            </select>
          </div>
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DEVICE LABEL</label>
            <input id="dev-name" type="text" required placeholder="STUDIO A LITT" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 uppercase" />
          </div>
        </div>
        <div id="parent-xnode-section" class="hidden bg-zinc-950/80 border border-sky-800/60 p-3 rounded space-y-1.5">
          <label class="block text-[10px] font-bold text-sky-300 uppercase">ATTACHED TO XNODE (PARENT DEVICE)</label>
          <select id="dev-parent-id" onchange="onParentXnodeChange()" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100 font-bold">
            <option value="">-- STANDALONE / MANUAL IP --</option>
          </select>
          <p class="text-[9px] text-zinc-400">Inherits the xNode's IP address and shares its single LWRP connection.</p>
        </div>
        <div id="network-host-section" class="grid grid-cols-3 gap-2.5">
          <div class="col-span-2">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">IP ADDRESS / HOST</label>
            <input id="dev-host" type="text" placeholder="192.168.1.50" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
          </div>
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LWRP PORT</label>
            <input id="dev-port" type="number" value="93" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
          </div>
        </div>
        <div id="capability-toggles-section" class="flex items-center gap-6 bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
          <label class="flex items-center gap-2 text-zinc-200 font-bold cursor-pointer">
            <input id="dev-enable-gpio" type="checkbox" checked onchange="toggleDeviceTypeFields()" class="accent-emerald-500 w-4 h-4" /> GPIO
          </label>
          <label class="flex items-center gap-2 text-zinc-200 font-bold cursor-pointer">
            <input id="dev-enable-audio" type="checkbox" onchange="toggleDeviceTypeFields()" class="accent-sky-500 w-4 h-4" /> AUDIO
          </label>
        </div>
        <div id="gpio-settings-section" class="space-y-2.5 bg-zinc-950/80 border border-zinc-800 p-3 rounded">
          <div class="grid grid-cols-2 gap-2">
            <div>
              <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">GPIO / LOGIC PORT</label>
              <input id="dev-gpio" type="text" value="1" placeholder="1 or LP-1" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" />
            </div>
            <div>
              <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">OUTPUT POLARITY</label>
              <select id="dev-polarity" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100">
                <option value="true">ACTIVE LOW (STANDARD)</option>
                <option value="false">ACTIVE HIGH</option>
              </select>
            </div>
          </div>
          <div id="litt-pin-fields" class="space-y-2 pt-1">
            <div class="grid grid-cols-5 gap-1.5">
              <div><label class="block text-[9px] text-red-400 font-bold">RED PIN</label><input id="pin-red" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-amber-400 font-bold">YEL PIN</label><input id="pin-yellow" type="number" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-emerald-400 font-bold">GRN PIN</label><input id="pin-green" type="number" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-sky-400 font-bold">BLU PIN</label><input id="pin-blue" type="number" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-zinc-200 font-bold">WHT PIN</label><input id="pin-white" type="number" value="5" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
            </div>
            <div>
              <label class="block text-[9px] text-zinc-400 font-bold uppercase mb-1">SEGMENT LABELS (LEAVE BLANK FOR NO LABEL)</label>
              <div class="grid grid-cols-5 gap-1.5">
                <input id="lbl-red" type="text" placeholder="NONE" class="w-full bg-black border border-zinc-700 px-1 py-1 text-center text-[10px] text-red-300 uppercase" />
                <input id="lbl-yellow" type="text" placeholder="NONE" class="w-full bg-black border border-zinc-700 px-1 py-1 text-center text-[10px] text-amber-300 uppercase" />
                <input id="lbl-green" type="text" placeholder="NONE" class="w-full bg-black border border-zinc-700 px-1 py-1 text-center text-[10px] text-emerald-300 uppercase" />
                <input id="lbl-blue" type="text" placeholder="NONE" class="w-full bg-black border border-zinc-700 px-1 py-1 text-center text-[10px] text-sky-300 uppercase" />
                <input id="lbl-white" type="text" placeholder="NONE" class="w-full bg-black border border-zinc-700 px-1 py-1 text-center text-[10px] text-zinc-200 uppercase" />
              </div>
            </div>
          </div>
          <div id="bpl-pin-fields" class="hidden space-y-2 pt-1">
            <div class="grid grid-cols-4 gap-1.5">
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 1 PIN</label><input id="bpl-in1" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 2 PIN</label><input id="bpl-in2" type="number" value="2" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 3 PIN</label><input id="bpl-in3" type="number" value="3" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
              <div><label class="block text-[9px] text-zinc-400 font-bold">IN 4 PIN</label><input id="bpl-in4" type="number" value="4" min="1" max="5" class="w-full bg-black border border-zinc-700 px-1.5 py-1 text-center text-zinc-100" /></div>
            </div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">STANDBY ILLUMINATION</label><select id="bpl-standby-blue" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-sky-300"><option value="true">BLUE STANDBY GLOW WHEN OFF</option><option value="false">DARK / UNLIT WHEN OFF</option></select></div>
          </div>
        </div>
        <div id="audio-settings-section" class="hidden bg-zinc-950/80 border border-zinc-800 p-3 rounded">
          <label class="block text-[10px] font-bold text-sky-300 uppercase mb-1">LIVEWIRE AUDIO STREAM CHANNEL / MULTICAST IP</label>
          <input id="dev-lw-channel" type="text" placeholder="e.g., 18114 or 239.192.70.194" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
        </div>
        <div class="flex justify-end gap-2 pt-3 border-t border-zinc-800">
          <button type="button" onclick="closeDeviceModal()" class="px-3 py-1.5 rounded bg-zinc-800 hover:bg-zinc-700 text-zinc-300 font-bold">CANCEL</button>
          <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-extrabold">SAVE DEVICE</button>
        </div>
      </form>
    </div>
  </div>

  <!-- NODE CONFIG MODAL -->
  <div id="node-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-lg w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[90vh] overflow-y-auto">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 id="node-modal-title" class="font-extrabold text-sm text-zinc-100 uppercase">CONFIGURE COMPONENT</h3>
        <button onclick="closeNodeModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <div class="space-y-3">
        <div class="flex items-end gap-3">
          <div class="flex-1"><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">COMPONENT LABEL</label><input id="nm-title" type="text" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" /></div>
          <label class="flex items-center gap-2 text-[11px] font-bold text-zinc-300 cursor-pointer pb-2"><input id="nm-node-enabled" type="checkbox" checked class="accent-emerald-500 w-4 h-4" /> ENABLED</label>
        </div>

        <div id="nm-input-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START POINT PROPERTY SOURCE</label>
            <select id="nm-in-source" onchange="toggleNodeInputSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-emerald-300 font-bold uppercase">
              <option value="fader">CONSOLE FADER &rarr; ON_STATE (ON / OFF)</option>
              <option value="gpi">GPIO &rarr; PINSTATE (LOW / HIGH)</option>
              <option value="telos_vx">TELOS VX &rarr; CALL STATE</option>
              <option value="silence">AUDIO ALARM &rarr; ALARMSTATE</option>
              <option value="memory_slot">MEMORY SLOT &rarr; SLOTVALUE</option>
              <option value="timer">TIMER &rarr; ELAPSED / ACTIVE WINDOW</option>
            </select>
          </div>
          <div id="nm-in-fader" class="space-y-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PREFILL CONSOLE FROM DEVICE</label><select id="nm-fader-device-preset" onchange="applyFaderDevicePreset(this.value)" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-sky-300 font-bold"></select></div>
            <div class="grid grid-cols-3 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">CONSOLE IP</label><input id="nm-fader-host" type="text" placeholder="172.26.173.130" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">FADER #(S)</label><input id="nm-fader-channels" type="text" value="1,2,3" placeholder="1 or 1,2,3 or 1-4" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TRIGGER MODE</label><select id="nm-fader-mode" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100"><option value="any">ANY FADER ON</option><option value="all">ALL FADERS ON</option></select></div>
            </div>
            <p class="text-[10px] text-zinc-400">Watches <span class="text-emerald-300 font-bold">FaCH #N &rarr; ON_State</span> directly over TCP port 93 (independent of CR/Studio Monitor Logic Ports).</p>
          </div>
          <div id="nm-in-gpi" class="space-y-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PREFILL FROM DEVICE</label><select id="nm-gpi-device-preset" onchange="applyGpiDevicePreset(this.value)" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-sky-300 font-bold"></select></div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">AXIA NODE / CONSOLE IP</label><input id="nm-gpi-host" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LOGIC / GPIO PORT</label><input id="nm-gpi-port" type="text" value="1" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">GPI PIN (1-5)</label><input id="nm-gpi-pin" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTIVE POLARITY</label><select id="nm-gpi-low" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100"><option value="true">ACTIVE LOW</option><option value="false">ACTIVE HIGH</option></select></div>
            </div>
          </div>
          <div id="nm-in-vx" class="hidden space-y-2">
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TELOS VX IP</label><input id="nm-vx-host" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">VX SHOW</label><input id="nm-vx-show" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LINE # (0 = ANY)</label><input id="nm-vx-line" type="number" value="1" min="0" max="64" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TRIGGER STATE</label><select id="nm-vx-state" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100"><option value="RINGING">RINGING</option><option value="ON_AIR">ON_AIR</option><option value="ON_HOLD">ON_HOLD</option></select></div>
            </div>
          </div>
          <div id="nm-in-silence" class="hidden space-y-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PREFILL FROM DEVICE</label><select id="nm-sil-device-preset" onchange="applySilenceDevicePreset(this.value)" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-sky-300 font-bold"></select></div>
            <div class="grid grid-cols-3 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LW STREAM</label><input id="nm-sil-src" type="text" value="1001" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">THRESH (dB)</label><input id="nm-sil-db" type="number" value="-50" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DELAY (SEC)</label><input id="nm-sil-delay" type="number" value="10" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            </div>
          </div>
          <div id="nm-in-memory" class="hidden">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">MEMORY SLOT</label>
            <select id="nm-mem-in-slot" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-amber-300 font-bold"></select>
          </div>
          <div id="nm-in-timer" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TIMER</label><select id="nm-timer-in-id" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-cyan-300 font-bold"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PROPERTY</label><select id="nm-timer-in-prop" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-bold"><option value="Elapsed">Elapsed (Active)</option><option value="ElapsedEnd">ElapsedEnd</option></select></div>
          </div>
        </div>

        <div id="nm-gate-fields" class="hidden space-y-2.5">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">COMBINER TYPE</label><select id="nm-gate-type" onchange="toggleCombinerSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-amber-300 font-bold uppercase"></select></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">RAISE OUTPUT</label><select id="nm-raise-output" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100 uppercase"><option value="on_change">RAISE OUTPUT ON CHANGE</option><option value="on_set">RAISE OUTPUT ON SET</option></select></div>
          <div id="nm-equality-wrap" class="hidden"><label class="flex items-center gap-2 text-[11px] text-zinc-200 cursor-pointer"><input id="nm-eq-case-insensitive" type="checkbox" checked class="accent-amber-500 w-4 h-4" /> CASE INSENSITIVE</label></div>
        </div>

        <div id="nm-translator-fields" class="hidden space-y-2.5">
          <div>
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TRANSLATOR MODE</label>
            <select id="nm-tr-mode" onchange="toggleTranslatorStatementField()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-purple-300 font-bold uppercase">
              <option value="list">CONVERSION RULE LIST (LIST TRANSLATOR)</option>
              <option value="statement">MULTI-INPUT BOOLEAN STATEMENT</option>
            </select>
          </div>
          <div id="nm-tr-list-wrap" class="space-y-2">
            <div class="flex items-center justify-between">
              <label class="text-[10px] font-bold text-zinc-400 uppercase">ORDERED CONVERSION RULES</label>
              <button type="button" onclick="addTranslatorRuleRow()" class="px-2 py-0.5 rounded bg-purple-950 border border-purple-700 text-purple-200 text-[10px] font-bold">+ ADD RULE</button>
            </div>
            <div id="nm-tr-rules-list" class="space-y-1.5 max-h-40 overflow-y-auto bg-zinc-950 border border-zinc-800 p-2 rounded"></div>
          </div>
          <div id="nm-tr-statement-wrap" class="hidden">
            <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">BOOLEAN STATEMENT</label>
            <input id="nm-tr-expr" type="text" placeholder="e.g., IN1 AND NOT IN2" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-purple-200 font-bold" />
          </div>
          <div class="pt-2 border-t border-zinc-800 space-y-2">
            <label class="flex items-center gap-2 text-[11px] text-zinc-200 cursor-pointer"><input id="nm-tr-skip-startup" type="checkbox" class="accent-purple-500 w-4 h-4" /> Skip startup state request</label>
            <div class="flex items-center justify-between"><span class="text-[10px] text-zinc-400 uppercase">RECURSION DETECTION:</span><input id="nm-tr-recursion" type="text" value="20/1000" class="w-24 bg-black border border-zinc-700 px-2 py-1 text-center text-zinc-100" /></div>
          </div>
        </div>

        <div id="nm-delay-fields" class="hidden space-y-2.5">
          <div class="grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DELAY TIME (MS)</label><input id="nm-delay-ms" type="number" value="1000" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-cyan-200 font-bold" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">OUTPUT VALUE</label><select id="nm-delay-out-val" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100"><option value="start">At timer start</option><option value="end">At timer end</option></select></div>
          </div>
          <label class="flex items-center gap-2 text-[11px] text-zinc-200 cursor-pointer"><input id="nm-delay-reset" type="checkbox" checked class="accent-cyan-500 w-4 h-4" /> Reset delay if input changes</label>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">CANCEL VALUE (OPTIONAL)</label><input id="nm-delay-cancel-val" type="text" placeholder="e.g., False" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">BYPASS VALUES (ONE PER LINE — SKIP DELAY)</label><textarea id="nm-delay-bypass-vals" rows="2" placeholder="Emergency" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100"></textarea></div>
          <div class="bg-zinc-950 border border-zinc-800 p-2.5 rounded space-y-2">
            <label class="flex items-center gap-2 text-[11px] text-cyan-300 font-bold cursor-pointer"><input id="nm-delay-clear-after" type="checkbox" class="accent-cyan-500 w-4 h-4" /> Clear output after countdown completes</label>
            <input id="nm-delay-clear-val" type="text" value="False" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" />
          </div>
        </div>

        <div id="nm-output-fields" class="hidden space-y-2.5">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END POINT TARGET</label><select id="nm-out-device" onchange="toggleNodeOutputSubfields()" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-sky-300 font-bold uppercase"></select></div>
          <div id="nm-out-litt-wrap" class="grid grid-cols-3 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LITT SEGMENT</label><select id="nm-out-segment" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase"><option value="red">RED</option><option value="yellow">YELLOW</option><option value="green">GREEN</option><option value="blue">BLUE</option><option value="white">WHITE</option></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION</label><select id="nm-out-litt-action" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold uppercase"><option value="follow">FOLLOW INPUT</option><option value="swap">SWAP (TOGGLE)</option></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PATTERN</label><select id="nm-out-pattern" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase"><option value="solid">SOLID ON</option><option value="flash_slow">SLOW FLASH</option><option value="flash_slow_inv">SLOW FLASH (INVERTED)</option><option value="flash">FAST FLASH</option><option value="flash_inv">FAST FLASH (INVERTED)</option></select></div>
          </div>
          <div id="nm-out-bpl-wrap" class="grid grid-cols-2 gap-2 hidden">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ON AIR LIGHT PATTERN</label><select id="nm-out-bpl-mode" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100 uppercase"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION</label><select id="nm-out-bpl-action" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold uppercase"><option value="follow">FOLLOW INPUT</option><option value="swap">SWAP (TOGGLE)</option></select></div>
          </div>
          <div id="nm-out-node-wrap" class="grid grid-cols-2 gap-2 hidden">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">GPO PIN (1-5)</label><input id="nm-out-node-pin" type="number" value="1" min="1" max="5" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION</label><select id="nm-out-node-action" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold uppercase"><option value="follow">FOLLOW INPUT</option><option value="swap">SWAP (TOGGLE)</option></select></div>
          </div>
          <div id="nm-out-memory-wrap" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TARGET MEMORY SLOT</label><select id="nm-out-mem-slot" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-amber-300 font-bold"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTION / PROPERTY</label><select id="nm-out-mem-action" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-bold"><option value="trigger">Trigger (Latching)</option><option value="set_value">SlotValue (Write)</option><option value="increment">Increment (+N)</option><option value="decrement">Decrement (-N)</option></select></div>
          </div>
          <div id="nm-out-timer-wrap" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TARGET TIMER</label><select id="nm-out-timer-id" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-cyan-300 font-bold"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">CONTROL ACTION</label><select id="nm-out-timer-action" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100 font-bold"><option value="Enabled">Enabled</option><option value="Reset">Reset</option><option value="ResetStart">ResetStart</option><option value="ResetStop">ResetStop</option></select></div>
          </div>
        </div>
      </div>
      <div class="flex items-center justify-between pt-3 border-t border-zinc-800">
        <button type="button" onclick="deleteEditingNode()" class="px-3 py-1.5 rounded bg-red-950/70 border border-red-800 text-red-300 font-bold">DELETE</button>
        <div class="flex items-center gap-2">
          <button type="button" onclick="closeNodeModal()" class="px-3 py-1.5 rounded bg-zinc-800 text-zinc-300 font-bold">CANCEL</button>
          <button type="button" onclick="saveNodeModal()" class="px-4 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold">APPLY</button>
        </div>
      </div>
    </div>
  </div>

  <!-- MEMORY SLOTS MODAL -->
  <div id="memory-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-2xl w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[90vh] overflow-y-auto">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 class="font-extrabold text-sm text-zinc-100 uppercase">PULSEGRID MEMORY SLOTS</h3>
        <button onclick="closeMemorySlotsModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <form onsubmit="createMemorySlot(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
        <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">SLOT TYPE</label><select id="new-mem-slot-type" onchange="toggleMemorySlotFormFields()" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300 font-bold"><option value="latching">Latching Memory Slot</option><option value="standard">Memory Slot</option><option value="numeric">Numeric Memory Slot</option><option value="sap_property">Device Property Slot</option><option value="string_builder">String Builder Slot</option><option value="timestamp">Time Stamp Slot</option><option value="array">Array Memory Slot</option></select></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">SLOT NAME</label><input id="new-mem-slot-name" type="text" required class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">INITIAL VALUE</label><input id="new-mem-slot-val" type="text" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
        </div>
        <div class="grid grid-cols-2 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">STARTUP STATE</label><select id="new-mem-startup-state" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100"><option value="LastKnown">LastKnown</option><option value="StaticValue">StaticValue</option><option value="Blank">Blank</option></select></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">STARTUP VALUE (IF STATIC)</label><input id="new-mem-startup-val" type="text" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
        </div>
        <div id="mem-numeric-fields" class="hidden grid grid-cols-2 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">RANGE (MIN-MAX)</label><input id="new-mem-range" type="text" value="1-10" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">LOOP ACTION</label><select id="new-mem-loop" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100"><option value="Both">Both</option><option value="Forward">Forward</option><option value="Backward">Backward</option><option value="None">None</option></select></div>
        </div>
        <div id="mem-builder-fields" class="hidden grid grid-cols-2 gap-2">
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">INCLUDED SLOTS</label><input id="new-mem-included" type="text" placeholder="SlotA, SlotB" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
          <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">PATTERN ({0}, {1})</label><input id="new-mem-pattern" type="text" placeholder="{0} - {1}" class="w-full bg-black border border-zinc-700 px-2.5 py-1 text-zinc-100" /></div>
        </div>
        <div class="flex items-center justify-between pt-1">
          <label class="flex items-center gap-2 text-[11px] text-zinc-300 cursor-pointer"><input id="new-mem-persistent" type="checkbox" checked class="accent-amber-500 w-4 h-4" /> Persistent</label>
          <button type="submit" class="px-3.5 py-1.5 rounded bg-amber-500 hover:bg-amber-400 text-zinc-950 font-extrabold uppercase">+ ADD SLOT</button>
        </div>
      </form>
      <div id="memory-slots-list" class="space-y-2 max-h-64 overflow-y-auto"></div>
      <div class="flex justify-end pt-2 border-t border-zinc-800"><button type="button" onclick="closeMemorySlotsModal()" class="px-4 py-1.5 rounded bg-zinc-800 text-zinc-200 font-bold">DONE</button></div>
    </div>
  </div>

  <!-- TIMERS & SCHEDULING MODAL -->
  <div id="timers-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-5xl w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs max-h-[92vh] overflow-y-auto">
      <div class="flex flex-wrap items-center justify-between gap-2 border-b border-zinc-800 pb-3">
        <div class="flex items-center gap-3">
          <h3 class="font-extrabold text-sm text-zinc-100 uppercase">TIMERS &amp; SCHEDULING</h3>
          <div class="flex items-center gap-1 bg-zinc-950 p-1 rounded border border-zinc-800">
            <button id="sched-subtab-timers" onclick="switchSchedSubtab('timers')" class="px-2.5 py-1 rounded text-[10px] font-bold bg-cyan-500 text-zinc-950">TIMERS</button>
            <button id="sched-subtab-resources" onclick="switchSchedSubtab('resources')" class="px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300">RESOURCES</button>
            <button id="sched-subtab-templates" onclick="switchSchedSubtab('templates')" class="px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300">TEMPLATES</button>
            <button id="sched-subtab-calendars" onclick="switchSchedSubtab('calendars')" class="px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300">CALENDARS</button>
          </div>
        </div>
        <button onclick="closeTimersModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>

      <!-- SUBTAB 1: TIMERS -->
      <div id="sched-pane-timers" class="space-y-3">
        <form onsubmit="createTimer(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
          <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TIMER TYPE</label><select id="new-timer-type" onchange="toggleTimerFormFields()" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-cyan-300 font-bold"><option value="day_of_week">Day of Week</option><option value="repeat_interval">Repeat Every X Minutes</option><option value="interval">Interval (ms)</option><option value="date_time">Date / Time</option></select></div>
            <div class="sm:col-span-2"><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TIMER NAME</label><input id="new-timer-name" type="text" required placeholder="Syndicated_Show_Block" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          </div>
          <div id="timer-dow-fields" class="space-y-2">
            <div class="flex flex-wrap gap-2">
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="1" checked class="accent-cyan-500" /> Mon</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="2" checked class="accent-cyan-500" /> Tue</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="3" checked class="accent-cyan-500" /> Wed</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="4" checked class="accent-cyan-500" /> Thu</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="5" checked class="accent-cyan-500" /> Fri</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="6" class="accent-cyan-500" /> Sat</label>
              <label class="flex items-center gap-1 bg-black border border-zinc-700 px-2 py-1 rounded"><input type="checkbox" name="timer-dow" value="0" class="accent-cyan-500" /> Sun</label>
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START TIME</label><input id="new-timer-start-time" type="time" step="1" value="09:00:00" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
              <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END TIME</label><input id="new-timer-end-time" type="time" step="1" value="12:00:00" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            </div>
          </div>
          <div id="timer-interval-fields" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">INTERVAL (MS)</label><input id="new-timer-ms" type="number" value="5000" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div class="flex items-center pt-4"><label class="flex items-center gap-2 text-[11px] text-zinc-200"><input id="new-timer-autoreset" type="checkbox" class="accent-cyan-500 w-4 h-4" /> Autoreset</label></div>
          </div>
          <div id="timer-repeat-fields" class="hidden grid grid-cols-3 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">REPEAT EVERY (MIN)</label><input id="new-timer-repeat-min" type="number" min="1" max="1440" value="30" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">ACTIVE DURATION (MIN)</label><input id="new-timer-duration-min" type="number" min="1" max="1440" value="5" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">OFFSET FROM :00 (MIN)</label><input id="new-timer-offset-min" type="number" min="0" max="1439" value="0" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          </div>
          <div id="timer-datetime-fields" class="hidden grid grid-cols-2 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START DATE/TIME</label><input id="new-timer-start-dt" type="datetime-local" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END DATE/TIME</label><input id="new-timer-end-dt" type="datetime-local" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
          </div>
          <div class="flex items-center justify-between pt-1">
            <label class="flex items-center gap-2 text-[11px] text-zinc-300"><input id="new-timer-enabled" type="checkbox" checked class="accent-cyan-500 w-4 h-4" /> Enabled</label>
            <button type="submit" class="px-3.5 py-1.5 rounded bg-cyan-500 hover:bg-cyan-400 text-zinc-950 font-extrabold uppercase">+ ADD TIMER</button>
          </div>
        </form>
        <div id="timers-list" class="space-y-2 max-h-60 overflow-y-auto"></div>
      </div>

      <!-- SUBTAB 2: RESOURCES -->
      <div id="sched-pane-resources" class="hidden space-y-3">
        <form onsubmit="createSchedResource(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
          <div class="grid grid-cols-1 sm:grid-cols-4 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">RESOURCE NAME</label><input id="res-name" type="text" required placeholder="AirChain1" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div class="sm:col-span-2"><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DESCRIPTION</label><input id="res-desc" type="text" placeholder="Air chain 1 program source" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">COLOR</label><input id="res-color" type="color" value="#16a34a" class="w-full h-8 bg-black border border-zinc-700 px-1 py-0.5" /></div>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START PROPERTY</label><select id="res-start-slot" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">START VALUE</label><input id="res-start-val" type="text" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END PROPERTY</label><select id="res-end-slot" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-amber-300"></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">END VALUE</label><input id="res-end-val" type="text" value="Automation" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-zinc-100" /></div>
          </div>
          <div class="flex justify-end"><button type="submit" class="px-3.5 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">+ ADD RESOURCE</button></div>
        </form>
        <div id="sched-resources-list" class="space-y-2 max-h-60 overflow-y-auto"></div>
      </div>

      <!-- SUBTAB 3: TEMPLATES -->
      <div id="sched-pane-templates" class="hidden space-y-3">
        <form onsubmit="saveSchedTemplate(event)" class="bg-zinc-950 border border-zinc-800 p-3 rounded-lg space-y-2.5">
          <input type="hidden" id="tpl-edit-id" value="" />
          <div class="flex items-center justify-between">
            <span id="tpl-form-heading" class="text-[10px] font-bold text-purple-300 uppercase">CREATE EVENT TEMPLATE</span>
            <button type="button" id="tpl-cancel-edit-btn" onclick="resetSchedTemplateForm()" class="hidden text-[10px] text-zinc-400 hover:text-white underline">Cancel Edit</button>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-4 gap-2">
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TEMPLATE NAME</label><input id="tpl-name" type="text" required placeholder="Studio1_Live" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">TYPE</label><select id="tpl-type" class="w-full bg-black border border-zinc-700 px-2 py-1.5 text-cyan-300"><option value="one_time">One Time</option><option value="recurring">Recurring</option></select></div>
            <div><label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">DURATION (HH:MM:SS)</label><input id="tpl-duration" type="text" value="02:00:00" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div class="flex items-end gap-2"><input id="tpl-color" type="color" value="#16a34a" class="h-8 w-12 bg-black border border-zinc-700" /><label class="flex items-center gap-1 text-[10px] text-zinc-300 pb-1.5" title="Inherit block color from whichever Resource column this template is dropped onto"><input id="tpl-color-by-res" type="checkbox" checked class="accent-cyan-500" /> By Resource</label></div>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2">
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="Inherit Start Property from the target Resource"><span>START PROP</span><span><input id="tpl-sp-res" type="checkbox" checked /> By Res</span></label><select id="tpl-start-slot" class="w-full bg-black border border-zinc-700 px-2 py-1 text-amber-300"></select></div>
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="Value written to Start Property when the event starts"><span>START VAL</span><span><input id="tpl-sv-res" type="checkbox" /> By Res</span></label><input id="tpl-start-val" type="text" value="Studio 1" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100" /></div>
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="Inherit End Property from the target Resource"><span>END PROP</span><span><input id="tpl-ep-res" type="checkbox" checked /> By Res</span></label><select id="tpl-end-slot" class="w-full bg-black border border-zinc-700 px-2 py-1 text-amber-300"></select></div>
            <div><label class="flex items-center justify-between text-[9px] text-zinc-400 mb-1" title="Value written to End Property when the event ends"><span>END VAL (AT END)</span><span><input id="tpl-ev-res" type="checkbox" checked /> By Res</span></label><input id="tpl-end-val" type="text" placeholder="e.g. Automation" class="w-full bg-black border border-zinc-700 px-2 py-1 text-zinc-100" /></div>
          </div>
          <div class="flex justify-end"><button type="submit" id="tpl-submit-btn" class="px-3.5 py-1.5 rounded bg-purple-500 text-zinc-950 font-extrabold uppercase">+ ADD TEMPLATE</button></div>
        </form>
        <div id="sched-templates-list" class="space-y-2 max-h-60 overflow-y-auto"></div>
      </div>

      <!-- SUBTAB 4: CALENDARS -->
      <div id="sched-pane-calendars" class="hidden space-y-3">
        <div class="flex flex-wrap items-center justify-between gap-2 bg-zinc-950 border border-zinc-800 p-2.5 rounded-lg">
          <div class="flex items-center gap-2">
            <span class="text-[10px] font-bold text-zinc-400">CALENDAR:</span>
            <select id="active-calendar-select" onchange="renderCalendarWorkspace()" class="bg-black border border-zinc-700 px-2.5 py-1 text-cyan-300 font-bold"></select>
            <button type="button" onclick="openNewCalendarModal()" class="px-2 py-1 rounded bg-emerald-950/70 hover:bg-emerald-900 border border-emerald-700 text-emerald-300 font-bold text-[10px]">+ NEW</button>
            <button type="button" onclick="deleteActiveCalendar()" class="px-2 py-1 rounded bg-red-950/70 hover:bg-red-900 border border-red-800 text-red-300 font-bold text-[10px]">DEL</button>
            <button onclick="prevCalendarDate()" class="px-2 py-1 bg-zinc-800 rounded">&lt;</button>
            <button onclick="resetCalendarToday()" class="px-2.5 py-1 bg-zinc-800 rounded text-[10px]">TODAY</button>
            <button onclick="nextCalendarDate()" class="px-2 py-1 bg-zinc-800 rounded">&gt;</button>
            <span id="cal-current-date-label" class="font-bold text-amber-300 ml-1"></span>
          </div>
          <div class="flex items-center gap-1.5">
            <button onclick="setCalendarViewMode('day')" id="cal-mode-day" class="px-2.5 py-1 rounded bg-cyan-500 text-zinc-950 font-bold text-[10px]">DAY</button>
            <button onclick="setCalendarViewMode('week')" id="cal-mode-week" class="px-2.5 py-1 rounded bg-zinc-800 text-zinc-300 font-bold text-[10px]">WEEK</button>
            <button onclick="setCalendarViewMode('list')" id="cal-mode-list" class="px-2.5 py-1 rounded bg-zinc-800 text-zinc-300 font-bold text-[10px]">LIST</button>
            <button onclick="applyPendingCalendarEvents()" class="ml-2 px-3 py-1 rounded bg-emerald-500 text-zinc-950 font-extrabold text-[10px]">APPLY CHANGES</button>
          </div>
        </div>
        <div class="flex flex-col sm:flex-row gap-3">
          <div class="w-full sm:w-44 shrink-0 bg-zinc-950 border border-zinc-800 p-2.5 rounded-lg space-y-2">
            <div class="text-[10px] font-bold text-zinc-400 uppercase">DRAG TEMPLATES</div>
            <div id="cal-templates-sidebar" class="space-y-1.5"></div>
          </div>
          <div id="cal-grid-container" class="flex-1 bg-zinc-950 border border-zinc-800 rounded-lg overflow-auto max-h-96"></div>
        </div>
      </div>

      <div class="flex justify-end pt-2 border-t border-zinc-800"><button type="button" onclick="closeTimersModal()" class="px-4 py-1.5 rounded bg-zinc-800 text-zinc-200 font-bold">DONE</button></div>
    </div>
  </div>

  <!-- NEW VIEW FOLDER MODAL -->
  <div id="view-folder-modal" class="hidden fixed inset-0 z-50 bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-md w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 class="font-extrabold text-sm text-zinc-100 uppercase">NEW PATCHBAY VIEW FOLDER</h3>
        <button onclick="closeNewViewModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <form onsubmit="submitNewPatchView(event)" class="space-y-3">
        <div>
          <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">VIEW FOLDER NAME</label>
          <input id="new-view-folder-name" type="text" required placeholder="e.g., Newsroom, VX Calls, Syndication" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
        </div>
        <div class="flex justify-end gap-2 pt-2 border-t border-zinc-800">
          <button type="button" onclick="closeNewViewModal()" class="px-3 py-1.5 rounded bg-zinc-800 text-zinc-300 font-bold">CANCEL</button>
          <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">CREATE VIEW</button>
        </div>
      </form>
    </div>
  </div>

  <!-- NEW CALENDAR MODAL -->
  <div id="new-calendar-modal" class="hidden fixed inset-0 z-[60] bg-black/75 backdrop-blur-sm flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-md w-full p-5 shadow-2xl space-y-4 font-mono-tech text-xs">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 class="font-extrabold text-sm text-zinc-100 uppercase">NEW SCHEDULE CALENDAR</h3>
        <button type="button" onclick="closeNewCalendarModal()" class="text-zinc-400 hover:text-white text-sm px-2">&times;</button>
      </div>
      <form onsubmit="submitNewCalendar(event)" class="space-y-3">
        <div>
          <label class="block text-[10px] font-bold text-zinc-400 uppercase mb-1">CALENDAR NAME</label>
          <input id="new-calendar-name" type="text" required placeholder="e.g., Newsroom, Studio A, Syndication" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
        </div>
        <div class="flex justify-end gap-2 pt-2 border-t border-zinc-800">
          <button type="button" onclick="closeNewCalendarModal()" class="px-3 py-1.5 rounded bg-zinc-800 text-zinc-300 font-bold">CANCEL</button>
          <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">CREATE CALENDAR</button>
        </div>
      </form>
    </div>
  </div>
          <div class="flex flex-wrap items-center gap-4 shrink-0">
            ${hasAudio ? `<div class="flex flex-col gap-1 min-w-[110px]"><div class="flex justify-between text-[9px] font-mono-tech font-bold"><span class="text-sky-300">VU (${dev.lw_channel})</span><span class="text-zinc-400">${dbVal <= -59 ? '-INF' : dbVal.toFixed(0) + ' dB'}</span></div><div class="w-full h-3.5 bg-zinc-900 border border-zinc-700 rounded-[2px] p-[1px]"><div style="width:${dbToVuPercent(dbVal)}%" class="h-full ${vuColor}"></div></div></div>` : ''}
            ${hasGpio && (isNode || isConsole) ? `<div class="flex flex-col items-center gap-1"><span class="text-[9px] font-mono-tech font-bold text-zinc-400">INPUTS</span><div class="flex gap-1">${inSquares}</div></div>` : ''}
            ${hasGpio ? `<div class="flex flex-col items-center gap-1"><span class="text-[9px] font-mono-tech font-bold text-zinc-400">OUTPUTS</span><div class="flex gap-1">${outSquares}</div></div>` : ''}
            <div class="flex items-center gap-2">
              <button onclick="openDeviceModal('${dev.id}')" class="px-3 py-1.5 rounded bg-sky-950/70 border border-sky-800 text-sky-300 font-mono-tech font-bold text-xs">EDIT</button>
              <button onclick="deleteDevice('${dev.id}')" class="px-3 py-1.5 rounded bg-red-950/70 border border-red-800 text-red-300 font-mono-tech font-bold text-xs">DELETE</button>
            </div>
          </div>
        </div>`;
      }).join('');
    }

    function onParentXnodeChange() {
      const pid = document.getElementById('dev-parent-id').value;
      const netSec = document.getElementById('network-host-section');
      if (netSec) netSec.classList.toggle('hidden', !!pid);
      if (pid) {
        const p = devices.find(d => d.id === pid);
        if (p) {
          document.getElementById('dev-host').value = p.host || '';
          document.getElementById('dev-port').value = p.port || 93;
        }
      }
    }

    function toggleDeviceTypeFields() {
      const t = document.getElementById('dev-type').value;
      const isFixture = (t === 'litt' || t === 'titus_bpl');
      const g = isFixture ? true : document.getElementById('dev-enable-gpio').checked;
      const a = isFixture ? false : document.getElementById('dev-enable-audio').checked;
      document.getElementById('parent-xnode-section').classList.toggle('hidden', !isFixture);
      document.getElementById('capability-toggles-section').classList.toggle('hidden', isFixture);
      if (isFixture) {
        onParentXnodeChange();
      } else {
        document.getElementById('network-host-section').classList.remove('hidden');
      }
      document.getElementById('gpio-settings-section').classList.toggle('hidden', !g);
      document.getElementById('audio-settings-section').classList.toggle('hidden', !a);
      document.getElementById('litt-pin-fields').classList.toggle('hidden', !g || t !== 'litt');
      document.getElementById('bpl-pin-fields').classList.toggle('hidden', !g || t !== 'titus_bpl');
    }

    function openDeviceModal(id) {
      const parentSel = document.getElementById('dev-parent-id');
      if (parentSel) {
        const xnodes = devices.filter(d => d.device_type === 'axia_node' || d.device_type === 'axia_console');
        parentSel.innerHTML = `<option value="">-- STANDALONE / MANUAL IP --</option>` + xnodes.map(x => `<option value="${x.id}">${x.name} (${x.host})</option>`).join('');
      }
      if (id) {
        const d = devices.find(x => x.id === id);
        if (!d) return;
        document.getElementById('device-modal-title').textContent = `EDIT: ${d.name}`;
        document.getElementById('edit-device-id').value = d.id;
        document.getElementById('dev-type').value = d.device_type || 'axia_node';
        document.getElementById('dev-parent-id').value = d.parent_device_id || '';
        document.getElementById('dev-name').value = d.name;
        document.getElementById('dev-host').value = d.host;
        document.getElementById('dev-port').value = d.port;
        document.getElementById('dev-enable-gpio').checked = d.enable_gpio !== false;
        document.getElementById('dev-enable-audio').checked = !!d.enable_audio;
        document.getElementById('dev-gpio').value = d.gpio_port;
        document.getElementById('dev-polarity').value = d.active_low ? 'true' : 'false';
        document.getElementById('dev-lw-channel').value = d.lw_channel || '';
        const pm = d.segment_pin_map || { red: 1, yellow: 2, green: 3, blue: 4, white: 5 };
        ['red', 'yellow', 'green', 'blue', 'white'].forEach((c, i) => {
          document.getElementById(`pin-${c}`).value = pm[c] || (i + 1);
          const lm = d.segment_labels || {};
          document.getElementById(`lbl-${c}`).value = Object.prototype.hasOwnProperty.call(lm, c) ? (lm[c] ?? '') : '';
        });
      } else {
        document.getElementById('device-modal-title').textContent = 'ADD NEW DEVICE / FIXTURE';
        document.getElementById('edit-device-id').value = '';
        document.getElementById('device-form').reset();
        document.getElementById('dev-type').value = 'axia_node';
        document.getElementById('dev-parent-id').value = '';
        document.getElementById('dev-port').value = 93;
        document.getElementById('dev-enable-gpio').checked = true;
        ['red', 'yellow', 'green', 'blue', 'white'].forEach(c => { document.getElementById(`lbl-${c}`).value = ''; });
      }
      toggleDeviceTypeFields();
      document.getElementById('device-modal').classList.remove('hidden');
    }

    function closeDeviceModal() { document.getElementById('device-modal').classList.add('hidden'); }

    async function handleSaveDevice(e) {
      e.preventDefault();
      const editId = document.getElementById('edit-device-id').value;
      const devType = document.getElementById('dev-type').value;
      const isFixture = (devType === 'litt' || devType === 'titus_bpl');
      const parentId = isFixture ? document.getElementById('dev-parent-id').value : '';
      const payload = {
        name: document.getElementById('dev-name').value.trim().toUpperCase(),
        device_type: devType,
        parent_device_id: parentId,
        host: document.getElementById('dev-host').value.trim(),
        port: parseInt(document.getElementById('dev-port').value, 10) || 93,
        enable_gpio: isFixture ? true : document.getElementById('dev-enable-gpio').checked,
        enable_audio: isFixture ? false : document.getElementById('dev-enable-audio').checked,
        gpio_port: document.getElementById('dev-gpio').value.trim() || '1',
        active_low: document.getElementById('dev-polarity').value === 'true',
        segment_pin_map: {
          red: parseInt(document.getElementById('pin-red').value, 10) || 1,
          yellow: parseInt(document.getElementById('pin-yellow').value, 10) || 2,
          green: parseInt(document.getElementById('pin-green').value, 10) || 3,
          blue: parseInt(document.getElementById('pin-blue').value, 10) || 4,
          white: parseInt(document.getElementById('pin-white').value, 10) || 5
        },
        segment_labels: {
          red: document.getElementById('lbl-red').value.trim().toUpperCase(),
          yellow: document.getElementById('lbl-yellow').value.trim().toUpperCase(),
          green: document.getElementById('lbl-green').value.trim().toUpperCase(),
          blue: document.getElementById('lbl-blue').value.trim().toUpperCase(),
          white: document.getElementById('lbl-white').value.trim().toUpperCase()
        },
        onair85_pin_map: {
          in1: parseInt(document.getElementById('bpl-in1').value, 10) || 1,
          in2: parseInt(document.getElementById('bpl-in2').value, 10) || 2,
          in3: parseInt(document.getElementById('bpl-in3').value, 10) || 3,
          in4: parseInt(document.getElementById('bpl-in4').value, 10) || 4
        },
        standby_blue: document.getElementById('bpl-standby-blue').value === 'true',
        lw_channel: document.getElementById('dev-enable-audio').checked ? document.getElementById('dev-lw-channel').value.trim() : ''
      };
      const url = editId ? `/api/devices/${editId}` : '/api/devices';
      const method = editId ? 'PUT' : 'POST';
      await fetch(url, { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
      closeDeviceModal();
      await refreshStateFromApi();
      showToast(`Saved device "${payload.name}".`);
    }

    async function deleteDevice(id) {
      await fetch(`/api/devices/${id}`, { method: 'DELETE' });
      await refreshStateFromApi();
      showToast('Device removed.');
    }
      box.innerHTML = list.map(f => {
        const inputs = (f.nodes || []).filter(n => n.kind === 'input');
        const isTesting = inputs.length > 0 && inputs.some(n => !!n.simActive || !!(window.simInputs && window.simInputs[n.id]));
        return `<div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3 bg-zinc-950 border border-zinc-800 rounded-lg px-4 py-3">
        <div class="space-y-1"><div class="flex items-center gap-2"><span class="w-2 h-2 rounded-full ${f.enabled ? 'bg-emerald-500' : 'bg-zinc-600'}"></span><span class="font-mono-tech font-extrabold text-sm text-zinc-100">${f.name}</span><span class="text-[10px] font-mono-tech px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-sky-300">${(f.view || 'Studios').toUpperCase()}</span></div><div class="text-[11px] font-mono-tech text-zinc-400">${(f.nodes || []).length} COMPONENTS &bull; ${(f.wires || []).length} PATCH CORDS</div></div>
        <div class="flex items-center gap-2">
          <button onclick="toggleFlowTest('${f.id}')" class="px-3 py-1.5 rounded font-mono-tech font-bold text-xs ${isTesting ? 'bg-emerald-500 text-zinc-950 border border-emerald-400' : 'bg-emerald-950/70 hover:bg-emerald-900 border border-emerald-700 text-emerald-300'}">${isTesting ? 'STOP TEST' : 'TEST'}</button>
          <button onclick="toggleFlowEnabled('${f.id}')" class="px-3 py-1.5 rounded bg-zinc-900 border border-zinc-700 text-zinc-300 font-mono-tech font-bold text-xs">${f.enabled ? 'BYPASS' : 'ENGAGE'}</button>
          <button onclick="openFlowEditor('${f.id}')" class="px-3 py-1.5 rounded bg-sky-950/70 border border-sky-800 text-sky-300 font-mono-tech font-bold text-xs">EDIT</button>
          <button onclick="deleteSavedFlow('${f.id}')" class="px-3 py-1.5 rounded bg-red-950/70 border border-red-800 text-red-300 font-mono-tech font-bold text-xs">DELETE</button>
        </div>
      </div>`;
      }).join('');
    }

    async function toggleFlowTest(id) {
      const f = flows.find(x => x.id === id);
      if (!f) return;
      const inputs = (f.nodes || []).filter(n => n.kind === 'input');
      if (!inputs.length) {
        showToast('No Start Point inputs found in this patch.', true);
        return;
      }
      for (const inp of inputs) {
        const res = await fetch(`/api/sim-input/${inp.id}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({})
        });
        if (res.ok) {
          const data = await res.json();
          inp.simActive = !!data.active;
          window.simInputs = window.simInputs || {};
          window.simInputs[inp.id] = !!data.active;
        }
      }
      await refreshStateFromApi();
      renderSavedFlowsList();
    }

    async function toggleFlowEnabled(id) {
      const f = flows.find(x => x.id === id);
      if (!f) return;
      await fetch(`/api/flows/${id}`, { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ...f, enabled: !f.enabled }) });
      await refreshStateFromApi();
    }

    async function deleteSavedFlow(id) {
      await fetch(`/api/flows/${id}`, { method: 'DELETE' });
      await refreshStateFromApi();
      showToast('Patch deleted.');
    }

    function openFlowEditor(flowId) {
      editingFlowId = flowId;
      const viewSel = document.getElementById('flow-editor-view');
      const folders = patchViews.filter(v => v !== 'All Patches');
      viewSel.innerHTML = folders.map(v => `<option value="${v}">${v.toUpperCase()}</option>`).join('');
      if (flowId) {
        const f = flows.find(x => x.id === flowId);
        if (!f) return;
        document.getElementById('flow-editor-name').value = f.name;
        viewSel.value = folders.includes(f.view) ? f.view : 'Studios';
        document.getElementById('flow-editor-enabled').checked = f.enabled;
        draftNodes = JSON.parse(JSON.stringify(f.nodes || []));
        draftWires = JSON.parse(JSON.stringify(f.wires || []));
      } else {
        document.getElementById('flow-editor-name').value = 'New Studio Patch';
        viewSel.value = activePatchView !== 'All Patches' ? activePatchView : 'Studios';
        document.getElementById('flow-editor-enabled').checked = true;
        draftNodes = [];
        draftWires = [];
      }
      document.getElementById('flows-list-view').classList.add('hidden');
      document.getElementById('flows-builder-view').classList.remove('hidden');
      renderFlowCanvas();
    }

    function closeFlowEditor() {
      document.getElementById('flows-builder-view').classList.add('hidden');
      document.getElementById('flows-list-view').classList.remove('hidden');
      renderSavedFlowsList();
    }

    async function saveCurrentFlow() {
      const payload = {
        name: document.getElementById('flow-editor-name').value.trim() || 'Untitled Patch',
        view: document.getElementById('flow-editor-view').value || 'Studios',
        enabled: document.getElementById('flow-editor-enabled').checked,
        nodes: draftNodes,
        wires: draftWires
      };
      const url = editingFlowId ? `/api/flows/${editingFlowId}` : '/api/flows';
      const method = editingFlowId ? 'PUT' : 'POST';
      await fetch(url, { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
      closeFlowEditor();
      await refreshStateFromApi();
      showToast(`Saved & applied patch "${payload.name}".`);
    }

    function onPaletteDragStart(e, kind) { draggedPaletteKind = kind; e.dataTransfer.setData('text/plain', kind); }
    function onCanvasDrop(e) {
      e.preventDefault();
      const kind = draggedPaletteKind || e.dataTransfer.getData('text/plain');
      if (!kind) return;
      const c = document.getElementById('flow-canvas'), r = c.getBoundingClientRect();
      createNodeAndPromptConfig(kind, snap(e.clientX - r.left + c.scrollLeft - 100), snap(e.clientY - r.top + c.scrollTop - 30));
      draggedPaletteKind = null;
    }
    function addNodeAtCenter(kind) { const o = (draftNodes.length % 5) * 40; createNodeAndPromptConfig(kind, snap(80 + o), snap(80 + o)); }

    function createNodeAndPromptConfig(kind, x, y) {
      const id = 'node-' + Math.random().toString(36).substring(2, 7);
      const titles = { input: 'Start Point', translator: 'ListTranslator', gate: 'AND Combiner', delay: 'Delay Combiner', output: 'End Point' };
      const configs = {
        input: { source_type: 'fader', fader_host: '', fader_channels: '1,2,3', fader_mode: 'any', host: '', gpi_port: '1', gpi_pin: 1, active_low: true, memory_slot_id: memorySlots[0]?.id || '', timer_id: timers[0]?.id || '', timer_prop: 'Elapsed' },
        translator: { tr_mode: 'list', rules: [{ from: 'Low', to: 'True' }, { from: '*', to: 'False' }], tr_expr: 'IN1 AND NOT IN2', skip_startup: false, recursion: '20/1000' },
        gate: { gate_type: 'gate_and', raise_output: 'on_change', case_insensitive: true },
        delay: { delay_ms: 1000, reset_on_change: true, output_value_mode: 'start', cancel_value: '', clear_after: false, clear_value: 'False' },
        output: { device_id: devices[0]?.id || '', segment: 'red', action: 'follow', pattern: 'solid', bpl_mode: 'steady_on', gpo_pin: 1, memory_slot_id: memorySlots[0]?.id || '', mem_action: 'trigger', timer_id: timers[0]?.id || '', timer_action: 'Enabled' }
      };
      draftNodes.push({ id, kind, enabled: true, title: titles[kind] || 'Node', x, y, config: configs[kind] || {}, simActive: false });
      renderFlowCanvas();
      openNodeConfigModal(id);
    }

    function renderTranslatorRulesList() {
      document.getElementById('nm-tr-rules-list').innerHTML = draftTranslatorRules.map((r, i) => `
        <div class="flex items-center gap-1.5">
          <input type="text" value="${r.from}" onchange="draftTranslatorRules[${i}].from=this.value" class="flex-1 bg-black border border-zinc-700 px-2 py-1 text-zinc-100 text-[11px]" />
          <span class="text-purple-400 font-bold">&rArr;</span>
          <input type="text" value="${r.to}" onchange="draftTranslatorRules[${i}].to=this.value" class="flex-1 bg-black border border-zinc-700 px-2 py-1 text-emerald-300 text-[11px]" />
          <button type="button" onclick="if(draftTranslatorRules.length>1){draftTranslatorRules.splice(${i},1);renderTranslatorRulesList();}" class="px-1.5 py-1 bg-red-950/70 border border-red-800 text-red-300 rounded">&times;</button>
        </div>
      `).join('');
    }
    function applyFaderDevicePreset(id) {
      const d = devices.find(x => x.id === id);
      if (!d) return;
      document.getElementById('nm-fader-host').value = d.host;
    }
    function applyGpiDevicePreset(id) {
      const d = devices.find(x => x.id === id);
      if (!d) return;
      document.getElementById('nm-gpi-host').value = d.host;
      document.getElementById('nm-gpi-port').value = d.gpio_port;
      document.getElementById('nm-gpi-low').value = d.active_low ? 'true' : 'false';
    }
    function applySilenceDevicePreset(id) {
      const d = devices.find(x => x.id === id);
      if (d && d.lw_channel) document.getElementById('nm-sil-src').value = d.lw_channel;
    }

    function openNodeConfigModal(nodeId) {
      const n = draftNodes.find(x => x.id === nodeId);
      if (!n) return;
      editingNodeId = nodeId;
      document.getElementById('nm-title').value = n.title;
      document.getElementById('nm-node-enabled').checked = n.enabled !== false;
      ['input', 'gate', 'translator', 'delay', 'output'].forEach(k => document.getElementById(`nm-${k}-fields`).classList.toggle('hidden', n.kind !== k));

      if (n.kind === 'input') {
        const consoles = devices.filter(d => d.device_type === 'axia_console');
        const netDevs = devices.filter(d => d.device_type === 'axia_node' || d.device_type === 'axia_console');
        document.getElementById('nm-fader-device-preset').innerHTML = `<option value="">-- MANUAL --</option>` + (consoles.length ? consoles : netDevs).map(d => `<option value="${d.id}">${d.name} (${d.host})</option>`).join('');
        document.getElementById('nm-gpi-device-preset').innerHTML = `<option value="">-- MANUAL --</option>` + netDevs.map(d => `<option value="${d.id}">${d.name} (${d.host})</option>`).join('');
        document.getElementById('nm-sil-device-preset').innerHTML = `<option value="">-- MANUAL --</option>` + devices.filter(d => d.lw_channel).map(d => `<option value="${d.id}">${d.name} (${d.lw_channel})</option>`).join('');
        document.getElementById('nm-mem-in-slot').innerHTML = memorySlots.map(m => `<option value="${m.id}">${m.name}</option>`).join('');
        document.getElementById('nm-timer-in-id').innerHTML = timers.map(t => `<option value="${t.id}">${t.name}</option>`).join('');
        document.getElementById('nm-in-source').value = n.config.source_type || 'gpi';
        document.getElementById('nm-fader-host').value = n.config.fader_host || '';
        document.getElementById('nm-fader-channels').value = n.config.fader_channels || '1,2,3';
        document.getElementById('nm-fader-mode').value = n.config.fader_mode || 'any';
        document.getElementById('nm-gpi-host').value = n.config.host || '';
        document.getElementById('nm-gpi-port').value = n.config.gpi_port || '1';
        document.getElementById('nm-gpi-pin').value = n.config.gpi_pin || 1;
        document.getElementById('nm-gpi-low').value = n.config.active_low !== false ? 'true' : 'false';
        document.getElementById('nm-vx-host').value = n.config.vx_host || '';
        document.getElementById('nm-vx-show').value = n.config.vx_show || '';
        document.getElementById('nm-vx-line').value = n.config.vx_line ?? 1;
        document.getElementById('nm-vx-state').value = n.config.vx_state || 'RINGING';
        document.getElementById('nm-sil-src').value = n.config.sil_src || '1001';
        document.getElementById('nm-sil-db').value = n.config.sil_db ?? -50;
        document.getElementById('nm-sil-delay').value = n.config.sil_delay ?? 10;
        if (n.config.memory_slot_id) document.getElementById('nm-mem-in-slot').value = n.config.memory_slot_id;
        if (n.config.timer_id) document.getElementById('nm-timer-in-id').value = n.config.timer_id;
        document.getElementById('nm-timer-in-prop').value = n.config.timer_prop || 'Elapsed';
        toggleNodeInputSubfields();
      } else if (n.kind === 'gate') {
        const sel = document.getElementById('nm-gate-type');
        sel.innerHTML = Object.entries(ALL_GATE_DEFINITIONS).map(([k, v]) => `<option value="${k}">${v.label} — ${v.desc}</option>`).join('');
        sel.value = n.config.gate_type || 'gate_and';
        document.getElementById('nm-raise-output').value = n.config.raise_output || 'on_change';
        document.getElementById('nm-eq-case-insensitive').checked = n.config.case_insensitive !== false;
        toggleCombinerSubfields();
      } else if (n.kind === 'translator') {
        document.getElementById('nm-tr-mode').value = n.config.tr_mode || 'list';
        draftTranslatorRules = JSON.parse(JSON.stringify(n.config.rules || [{ from: 'Low', to: 'True' }, { from: '*', to: 'False' }]));
        renderTranslatorRulesList();
        document.getElementById('nm-tr-expr').value = n.config.tr_expr || 'IN1 AND NOT IN2';
        document.getElementById('nm-tr-skip-startup').checked = !!n.config.skip_startup;
        document.getElementById('nm-tr-recursion').value = n.config.recursion || '20/1000';
        toggleTranslatorStatementField();
      } else if (n.kind === 'delay') {
        document.getElementById('nm-delay-ms').value = n.config.delay_ms ?? 1000;
        document.getElementById('nm-delay-out-val').value = n.config.output_value_mode || 'start';
        document.getElementById('nm-delay-reset').checked = n.config.reset_on_change !== false;
        document.getElementById('nm-delay-cancel-val').value = n.config.cancel_value || '';
        document.getElementById('nm-delay-bypass-vals').value = n.config.bypass_values || '';
        document.getElementById('nm-delay-clear-after').checked = !!n.config.clear_after;
        document.getElementById('nm-delay-clear-val').value = n.config.clear_value || 'False';
      } else if (n.kind === 'output') {
        const devSel = document.getElementById('nm-out-device');
        devSel.innerHTML = devices.map(d => `<option value="${d.id}">${d.name}</option>`).join('') + `<option value="__memory_slot__">MEMORY SLOT</option><option value="__timer__">TIMER CONTROL</option>`;
        if (n.config.device_id) devSel.value = n.config.device_id;
        document.getElementById('nm-out-segment').value = n.config.segment || 'red';
        document.getElementById('nm-out-litt-action').value = n.config.action || 'follow';
        document.getElementById('nm-out-pattern').value = n.config.pattern || 'solid';
        document.getElementById('nm-out-node-pin').value = n.config.gpo_pin || 1;
        document.getElementById('nm-out-node-action').value = n.config.action || 'follow';
        document.getElementById('nm-out-bpl-action').value = n.config.action || 'follow';
        document.getElementById('nm-out-bpl-mode').innerHTML = Object.entries(ONAIR85_MODES).map(([k, v]) => `<option value="${k}">${String(v).toUpperCase()}</option>`).join('');
        document.getElementById('nm-out-bpl-mode').value = n.config.bpl_mode || 'steady_on';
        document.getElementById('nm-out-mem-slot').innerHTML = memorySlots.map(m => `<option value="${m.id}">${m.name}</option>`).join('');
        if (n.config.memory_slot_id) document.getElementById('nm-out-mem-slot').value = n.config.memory_slot_id;
        document.getElementById('nm-out-mem-action').value = n.config.mem_action || 'trigger';
        document.getElementById('nm-out-timer-id').innerHTML = timers.map(t => `<option value="${t.id}">${t.name}</option>`).join('');
        if (n.config.timer_id) document.getElementById('nm-out-timer-id').value = n.config.timer_id;
        document.getElementById('nm-out-timer-action').value = n.config.timer_action || 'Enabled';
        toggleNodeOutputSubfields();
      }
      document.getElementById('node-modal').classList.remove('hidden');
    }

    function toggleNodeInputSubfields() {
      const s = document.getElementById('nm-in-source').value;
      document.getElementById('nm-in-fader').classList.toggle('hidden', s !== 'fader');
      document.getElementById('nm-in-gpi').classList.toggle('hidden', s !== 'gpi');
      document.getElementById('nm-in-vx').classList.toggle('hidden', s !== 'telos_vx');
      document.getElementById('nm-in-silence').classList.toggle('hidden', s !== 'silence');
      document.getElementById('nm-in-memory').classList.toggle('hidden', s !== 'memory_slot');
      document.getElementById('nm-in-timer').classList.toggle('hidden', s !== 'timer');
    }

    function toggleNodeOutputSubfields() {
      const id = document.getElementById('nm-out-device').value;
      const dev = devices.find(d => d.id === id);
      const isMem = id === '__memory_slot__', isTmr = id === '__timer__';
      const isBpl = dev && dev.device_type === 'titus_bpl', isNode = dev && (dev.device_type === 'axia_node' || dev.device_type === 'axia_console');
      document.getElementById('nm-out-litt-wrap').classList.toggle('hidden', isMem || isTmr || isBpl || isNode);
      document.getElementById('nm-out-bpl-wrap').classList.toggle('hidden', isMem || isTmr || !isBpl);
      document.getElementById('nm-out-node-wrap').classList.toggle('hidden', isMem || isTmr || !isNode);
      document.getElementById('nm-out-memory-wrap').classList.toggle('hidden', !isMem);
      document.getElementById('nm-out-timer-wrap').classList.toggle('hidden', !isTmr);
    }

    function closeNodeModal() { document.getElementById('node-modal').classList.add('hidden'); editingNodeId = null; }
    function deleteEditingNode() {
      draftNodes = draftNodes.filter(n => n.id !== editingNodeId);
      draftWires = draftWires.filter(w => w.from !== editingNodeId && w.to !== editingNodeId);
      closeNodeModal();
      renderFlowCanvas();
    }

    function saveNodeModal() {
      const n = draftNodes.find(x => x.id === editingNodeId);
      if (!n) return;
      n.title = document.getElementById('nm-title').value.trim() || n.title;
      n.enabled = document.getElementById('nm-node-enabled').checked;
      if (n.kind === 'input') {
        n.config = {
          source_type: document.getElementById('nm-in-source').value,
          fader_host: document.getElementById('nm-fader-host').value.trim(),
          fader_channels: document.getElementById('nm-fader-channels').value.trim() || '1',
          fader_mode: document.getElementById('nm-fader-mode').value,
          host: document.getElementById('nm-gpi-host').value.trim(),
          gpi_port: document.getElementById('nm-gpi-port').value.trim() || '1',
          gpi_pin: parseInt(document.getElementById('nm-gpi-pin').value, 10) || 1,
          active_low: document.getElementById('nm-gpi-low').value === 'true',
          vx_host: document.getElementById('nm-vx-host').value.trim(),
          vx_show: document.getElementById('nm-vx-show').value.trim(),
          vx_line: parseInt(document.getElementById('nm-vx-line').value, 10) || 0,
          vx_state: document.getElementById('nm-vx-state').value,
          sil_src: document.getElementById('nm-sil-src').value.trim(),
          sil_db: parseFloat(document.getElementById('nm-sil-db').value) || -50,
          sil_delay: parseInt(document.getElementById('nm-sil-delay').value, 10) || 10,
          memory_slot_id: document.getElementById('nm-mem-in-slot').value,
          timer_id: document.getElementById('nm-timer-in-id').value,
          timer_prop: document.getElementById('nm-timer-in-prop').value
        };
      } else if (n.kind === 'gate') {
        n.config = {
          gate_type: document.getElementById('nm-gate-type').value,
          raise_output: document.getElementById('nm-raise-output').value,
          case_insensitive: document.getElementById('nm-eq-case-insensitive').checked
        };
      } else if (n.kind === 'translator') {
        n.config = {
          tr_mode: document.getElementById('nm-tr-mode').value,
          rules: draftTranslatorRules,
          tr_expr: document.getElementById('nm-tr-expr').value.trim() || 'IN1',
          skip_startup: document.getElementById('nm-tr-skip-startup').checked,
          recursion: document.getElementById('nm-tr-recursion').value.trim() || '20/1000'
        };
      } else if (n.kind === 'delay') {
        n.config = {
          delay_ms: parseInt(document.getElementById('nm-delay-ms').value, 10) || 0,
          output_value_mode: document.getElementById('nm-delay-out-val').value,
          reset_on_change: document.getElementById('nm-delay-reset').checked,
          cancel_value: document.getElementById('nm-delay-cancel-val').value.trim(),
          bypass_values: document.getElementById('nm-delay-bypass-vals').value,
          clear_after: document.getElementById('nm-delay-clear-after').checked,
          clear_value: document.getElementById('nm-delay-clear-val').value.trim() || 'False'
        };
      } else if (n.kind === 'output') {
        const devId = document.getElementById('nm-out-device').value;
        const dev = devices.find(d => d.id === devId);
        const action = (dev && dev.device_type === 'titus_bpl') ? document.getElementById('nm-out-bpl-action').value : ((dev && dev.device_type === 'axia_node') ? document.getElementById('nm-out-node-action').value : document.getElementById('nm-out-litt-action').value);
        n.config = {
          device_id: devId,
          segment: document.getElementById('nm-out-segment').value,
          action,
          pattern: document.getElementById('nm-out-pattern').value,
          bpl_mode: document.getElementById('nm-out-bpl-mode').value,
          gpo_pin: parseInt(document.getElementById('nm-out-node-pin').value, 10) || 1,
          memory_slot_id: document.getElementById('nm-out-mem-slot').value,
          mem_action: document.getElementById('nm-out-mem-action').value,
          timer_id: document.getElementById('nm-out-timer-id').value,
          timer_action: document.getElementById('nm-out-timer-action').value
        };
      }
      closeNodeModal();
      renderFlowCanvas();
    }

    function toggleNodeBypass(id, e) {
      e.stopPropagation();
      const n = draftNodes.find(x => x.id === id);
      if (n) { n.enabled = n.enabled === false ? true : false; renderFlowCanvas(); }
    }

    async function toggleDraftInputSim(id, e) {
      e.stopPropagation();
      const n = draftNodes.find(x => x.id === id);
      if (n) n.simActive = !n.simActive;
      renderFlowCanvas();
      try {
        const draftPayload = {
          id: editingFlowId || '__draft_preview__',
          name: document.getElementById('flow-editor-name').value.trim() || 'Draft Patch',
          view: document.getElementById('flow-editor-view').value || 'Studios',
          enabled: true,
          nodes: draftNodes,
          wires: draftWires
        };
        const res = await fetch(`/api/sim-input/${id}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ draft_flow: draftPayload })
        });
        if (res.ok) {
          const data = await res.json();
          if (n) n.simActive = !!data.active;
          renderFlowCanvas();
          await refreshStateFromApi();
        }
      } catch (_) {}
    }

    function getPortCenterCoords(nodeId, type) {
      const c = document.getElementById('flow-canvas');
      const el = c ? c.querySelector(`[data-${type === 'out' ? 'output' : 'input'}-port-node="${nodeId}"]`) : null;
      if (c && el) {
        const cr = c.getBoundingClientRect(), pr = el.getBoundingClientRect();
        return { x: (pr.left - cr.left) + c.scrollLeft + pr.width / 2, y: (pr.top - cr.top) + c.scrollTop + pr.height / 2 };
      }
      const n = draftNodes.find(x => x.id === nodeId);
      return n ? { x: type === 'out' ? n.x + 200 : n.x, y: n.y + 38 } : { x: 0, y: 0 };
    }

    function startWireFromPort(id, e) {
      e.stopPropagation();
      e.preventDefault();
      pendingWireSourceId = id;
      document.getElementById('flow-wire-hint').classList.remove('hidden');
      const canvas = document.getElementById('flow-canvas');
      const onMove = (ev) => {
        const r = canvas.getBoundingClientRect();
        wireDragMousePos = { x: ev.clientX - r.left + canvas.scrollLeft, y: ev.clientY - r.top + canvas.scrollTop };
        renderFlowWiresOnly();
      };
      const onUp = (ev) => {
        window.removeEventListener('mousemove', onMove);
        window.removeEventListener('mouseup', onUp);
        const tp = ev.target && ev.target.closest ? ev.target.closest('[data-input-port-node]') : null;
        if (tp) finishWireConnection(tp.getAttribute('data-input-port-node'));
        wireDragMousePos = null;
        renderFlowWiresOnly();
      };
      window.addEventListener('mousemove', onMove);
      window.addEventListener('mouseup', onUp);
    }

    function finishWireConnection(targetId) {
      if (pendingWireSourceId && targetId && pendingWireSourceId !== targetId && !draftWires.some(w => w.from === pendingWireSourceId && w.to === targetId)) {
        draftWires.push({ id: 'w-' + Math.random().toString(36).substring(2, 7), from: pendingWireSourceId, to: targetId });
      }
      pendingWireSourceId = null;
      wireDragMousePos = null;
      document.getElementById('flow-wire-hint').classList.add('hidden');
      renderFlowCanvas();
    }

    function completeWireToPort(targetId, e) {
      e.stopPropagation();
      e.preventDefault();
      finishWireConnection(targetId);
    }

    function cancelPendingWire(e) {
      if (['flow-canvas', 'flow-wires-svg', 'flow-nodes-layer'].includes(e.target.id)) {
        if (pendingWireSourceId) {
          pendingWireSourceId = null;
          wireDragMousePos = null;
          document.getElementById('flow-wire-hint').classList.add('hidden');
        }
        selectedWireId = null;
        updateDeleteWireButton();
        renderFlowWiresOnly();
      }
    }

    let selectedWireId = null;
    let hoveredWireIdForInsert = null;

    function updateDeleteWireButton() {
      const btn = document.getElementById('btn-delete-selected-wire');
      if (btn) btn.classList.toggle('hidden', !selectedWireId);
    }

    function selectDraftWire(id, e) {
      if (e) e.stopPropagation();
      selectedWireId = (selectedWireId === id) ? null : id;
      updateDeleteWireButton();
      renderFlowWiresOnly();
    }

    function deleteSelectedWire() {
      if (!selectedWireId) return;
      draftWires = draftWires.filter(w => w.id !== selectedWireId);
      selectedWireId = null;
      updateDeleteWireButton();
      renderFlowCanvas();
    }

    function removeDraftWire(id) {
      draftWires = draftWires.filter(w => w.id !== id);
      if (selectedWireId === id) selectedWireId = null;
      updateDeleteWireButton();
      renderFlowCanvas();
    }

    function distToBezierApprox(px, py, p1, p2) {
      const dx = Math.max(40, Math.abs(p2.x - p1.x) * 0.5);
      const cp1x = p1.x + dx, cp1y = p1.y;
      const cp2x = p2.x - dx, cp2y = p2.y;
      let minDist = Infinity;
      for (let i = 0; i <= 16; i++) {
        const t = i / 16, mt = 1 - t;
        const bx = mt*mt*mt*p1.x + 3*mt*mt*t*cp1x + 3*mt*t*t*cp2x + t*t*t*p2.x;
        const by = mt*mt*mt*p1.y + 3*mt*mt*t*cp1y + 3*mt*t*t*cp2y + t*t*t*p2.y;
        const d = Math.hypot(px - bx, py - by);
        if (d < minDist) minDist = d;
      }
      return minDist;
    }

    function findWireUnderNode(node) {
      if (!node || node.kind === 'input' || node.kind === 'output') return null;
      const cx = node.x + 100, cy = node.y + 36;
      let bestId = null, bestDist = 42;
      draftWires.forEach(w => {
        if (w.from === node.id || w.to === node.id) return;
        const p1 = getPortCenterCoords(w.from, 'out');
        const p2 = getPortCenterCoords(w.to, 'in');
        const d = distToBezierApprox(cx, cy, p1, p2);
        if (d < bestDist) { bestDist = d; bestId = w.id; }
      });
      return bestId;
    }

    function spliceNodeIntoWire(nodeId, wireId) {
      const w = draftWires.find(x => x.id === wireId);
      if (!w || w.from === nodeId || w.to === nodeId) return;
      const fromId = w.from, toId = w.to;
      draftWires = draftWires.filter(x => x.id !== wireId);
      if (!draftWires.some(x => x.from === fromId && x.to === nodeId)) {
        draftWires.push({ id: 'w-' + Math.random().toString(36).substring(2, 7), from: fromId, to: nodeId });
      }
      if (!draftWires.some(x => x.from === nodeId && x.to === toId)) {
        draftWires.push({ id: 'w-' + Math.random().toString(36).substring(2, 7), from: nodeId, to: toId });
      }
      showToast('Node spliced between existing wire connection.');
    }

    function beginDragFlowNode(e, id) {
      if (e.target.closest('.flow-port') || e.target.tagName === 'BUTTON') return;
      const n = draftNodes.find(x => x.id === id);
      if (!n) return;
      const sx = e.clientX - n.x, sy = e.clientY - n.y;
      const mv = (ev) => {
        n.x = snap(ev.clientX - sx);
        n.y = snap(ev.clientY - sy);
        hoveredWireIdForInsert = findWireUnderNode(n);
        renderFlowCanvas();
      };
      const up = () => {
        window.removeEventListener('mousemove', mv);
        window.removeEventListener('mouseup', up);
        if (hoveredWireIdForInsert) {
          spliceNodeIntoWire(n.id, hoveredWireIdForInsert);
          hoveredWireIdForInsert = null;
          renderFlowCanvas();
        }
      };
      window.addEventListener('mousemove', mv);
      window.addEventListener('mouseup', up);
    }

    function renderFlowWiresOnly() {
      const svg = document.getElementById('flow-wires-svg');
      if (!svg) return;
      const activeIds = new Set(draftNodes.filter(n => n.simActive && n.enabled !== false).map(n => n.id));
      for (let i = 0; i < draftNodes.length; i++) {
        draftWires.forEach(w => { if (activeIds.has(w.from)) activeIds.add(w.to); });
      }
      let html = draftWires.map(w => {
        const p1 = getPortCenterCoords(w.from, 'out'), p2 = getPortCenterCoords(w.to, 'in'), dx = Math.max(40, Math.abs(p2.x - p1.x) * 0.5);
        const isActive = activeIds.has(w.from);
        const isSelected = w.id === selectedWireId;
        const isHoveredInsert = w.id === hoveredWireIdForInsert;
        const stroke = isHoveredInsert ? '#f59e0b' : (isSelected ? '#38bdf8' : (isActive ? '#10b981' : '#52525b'));
        const width = isHoveredInsert || isSelected ? '3.5' : (isActive ? '3' : '2.2');
        const dash = isHoveredInsert ? 'stroke-dasharray="6,4"' : '';
        return `<g class="cursor-pointer" onclick="selectDraftWire('${w.id}', event)" ondblclick="removeDraftWire('${w.id}')">
          <path d="M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${p2.x - dx} ${p2.y}, ${p2.x} ${p2.y}" fill="none" stroke="transparent" stroke-width="14"/>
          <path d="M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${p2.x - dx} ${p2.y}, ${p2.x} ${p2.y}" fill="none" stroke="${stroke}" stroke-width="${width}" ${dash}/>
        </g>`;
      }).join('');
      if (pendingWireSourceId && wireDragMousePos) {
        const p1 = getPortCenterCoords(pendingWireSourceId, 'out'), dx = Math.max(40, Math.abs(wireDragMousePos.x - p1.x) * 0.5);
        html += `<path d="M ${p1.x} ${p1.y} C ${p1.x + dx} ${p1.y}, ${wireDragMousePos.x - dx} ${wireDragMousePos.y}, ${wireDragMousePos.x} ${wireDragMousePos.y}" fill="none" stroke="#38bdf8" stroke-width="2" stroke-dasharray="5,4"/>`;
      }
      svg.innerHTML = html;
    }

    function renderFlowCanvas() {
      const layer = document.getElementById('flow-nodes-layer');
      const svg = document.getElementById('flow-wires-svg');
      if (!layer || !svg) return;
      const activeIds = new Set(draftNodes.filter(n => n.simActive && n.enabled !== false).map(n => n.id));
      for (let i = 0; i < draftNodes.length; i++) {
        draftWires.forEach(w => { if (activeIds.has(w.from)) activeIds.add(w.to); });
      }

      layer.innerHTML = draftNodes.map(node => {
        const isBypassed = node.enabled === false;
        const active = !isBypassed && activeIds.has(node.id);
        const isInput = node.kind === 'input';
        const isOutput = node.kind === 'output';
        const isGate = node.kind === 'gate';
        const isTranslator = node.kind === 'translator';
        const isDelay = node.kind === 'delay';
        const headerColor = isInput
          ? 'bg-emerald-950/90 border-emerald-800 text-emerald-300'
          : (isOutput
            ? 'bg-sky-950/90 border-sky-800 text-sky-300'
            : (isTranslator
              ? (active ? 'bg-emerald-950/90 border-emerald-700 text-emerald-300' : 'bg-purple-950/90 border-purple-800 text-purple-300')
              : (isDelay
                ? 'bg-cyan-950/90 border-cyan-800 text-cyan-300'
                : 'bg-amber-950/90 border-amber-800 text-amber-300')));

        let bodyText = '';
        if (isInput) {
          const src = node.config.source_type || 'gpi';
          if (src === 'fader') bodyText = `FADER ${node.config.fader_channels || '1'} (${node.config.fader_host || 'CONSOLE'})`;
          else if (src === 'gpi') bodyText = `GPI ${node.config.host || 'NODE'} P${node.config.gpi_pin || 1}`;
          else if (src === 'telos_vx') bodyText = `VX L${node.config.vx_line || 1} ${node.config.vx_state || 'RINGING'}`;
          else if (src === 'silence') bodyText = `SILENCE ${node.config.sil_src || '1001'}`;
          else if (src === 'memory_slot') {
            const slot = memorySlots.find(m => m.id === node.config.memory_slot_id);
            bodyText = `SLOT: ${slot ? slot.name : 'NONE'}`;
          } else {
            const tmr = timers.find(t => t.id === node.config.timer_id);
            bodyText = `TIMER: ${tmr ? tmr.name : 'NONE'}`;
          }
        } else if (isGate) {
          const gDef = ALL_GATE_DEFINITIONS[node.config.gate_type || 'gate_and'] || ALL_GATE_DEFINITIONS.gate_and;
          bodyText = gDef.label;
        } else if (isTranslator) {
          bodyText = node.config.tr_mode === 'statement' ? (node.config.tr_expr || 'IN1') : 'LIST RULES';
        } else if (isDelay) {
          bodyText = `${node.config.delay_ms ?? 1000} ms`;
        } else {
          if (node.config.device_id === '__memory_slot__') {
            const slot = memorySlots.find(m => m.id === node.config.memory_slot_id);
            bodyText = `MEM: ${slot ? slot.name : 'SLOT'}`;
          } else if (node.config.device_id === '__timer__') {
            const tmr = timers.find(t => t.id === node.config.timer_id);
            bodyText = `TMR: ${tmr ? tmr.name : 'TIMER'}`;
          } else {
            const dev = devices.find(d => d.id === node.config.device_id);
            if (dev && dev.device_type === 'titus_bpl') bodyText = `${dev.name} (${(node.config.bpl_mode || 'steady_on').toUpperCase()})`;
            else if (dev && (dev.device_type === 'axia_node' || dev.device_type === 'axia_console')) bodyText = `${dev.name} (GPO P${node.config.gpo_pin || 1})`;
            else bodyText = `${dev ? dev.name : 'LITT'} (${(node.config.segment || 'red').toUpperCase()})`;
          }
        }

        const inPortRing = pendingWireSourceId && pendingWireSourceId !== node.id ? 'ring-2 ring-sky-400 border-sky-400 bg-sky-950' : '';
        return `
          <div id="${node.id}" onmousedown="beginDragFlowNode(event, '${node.id}')" ondblclick="openNodeConfigModal('${node.id}')"
               style="left: ${node.x}px; top: ${node.y}px;"
               class="flow-node ${active ? 'node-active' : ''} ${isBypassed ? 'node-bypassed' : ''} font-mono-tech select-none">
            <div class="${headerColor} px-2.5 py-1 border-b text-[10px] font-extrabold flex justify-between items-center rounded-t-[5px]">
              <span class="truncate">${node.title}</span>
              <div class="flex items-center gap-1 shrink-0">
                ${isInput ? `<button onclick="toggleDraftInputSim('${node.id}', event)" class="px-1.5 py-0.5 rounded text-[9px] font-extrabold ${node.simActive ? 'bg-emerald-500 text-zinc-950' : 'bg-zinc-800 text-zinc-300'}">TEST</button>` : ''}
                <button onclick="toggleNodeBypass('${node.id}', event)" class="px-1 text-[9px] ${isBypassed ? 'text-amber-400' : 'text-zinc-400 hover:text-amber-300'}" title="Bypass">&#9208;</button>
                <button onclick="event.stopPropagation(); openNodeConfigModal('${node.id}')" class="px-1 text-zinc-300 hover:text-white" title="Configure">&#9881;</button>
              </div>
            </div>
            <div class="px-2.5 py-2 flex items-center justify-between gap-2 text-[10px] text-zinc-300">
              ${!isInput ? `<div data-input-port-node="${node.id}" onmousedown="completeWireToPort('${node.id}', event)" onclick="completeWireToPort('${node.id}', event)" class="flow-port ${inPortRing} -ml-4 shrink-0"></div>` : '<span class="w-1"></span>'}
              <span class="truncate text-center flex-1">${bodyText}</span>
              ${!isOutput ? `<div data-output-port-node="${node.id}" onmousedown="startWireFromPort('${node.id}', event)" onclick="startWireFromPort('${node.id}', event)" class="flow-port -mr-4 shrink-0"></div>` : '<span class="w-1"></span>'}
            </div>
          </div>`;
      }).join('');

      renderFlowWiresOnly();
    }

    document.addEventListener('keydown', (e) => {
      if ((e.key === 'Delete' || e.key === 'Backspace') && selectedWireId) {
        const tag = (document.activeElement && document.activeElement.tagName || '').toLowerCase();
        if (tag === 'input' || tag === 'textarea' || tag === 'select') return;
        e.preventDefault();
        deleteSelectedWire();
      }
    });

    // Timers & Calendar Scheduling
    function switchSchedSubtab(tab) {
      ['timers', 'resources', 'templates', 'calendars'].forEach(t => {
        document.getElementById(`sched-pane-${t}`).classList.toggle('hidden', t !== tab);
        document.getElementById(`sched-subtab-${t}`).className = t === tab
          ? 'px-2.5 py-1 rounded text-[10px] font-bold bg-cyan-500 text-zinc-950'
          : 'px-2.5 py-1 rounded text-[10px] font-bold text-zinc-300 hover:text-white';
      });
      if (tab === 'resources') renderSchedResourcesList();
      if (tab === 'templates') renderSchedTemplatesList();
      if (tab === 'calendars') renderCalendarWorkspace();
    }

    function toggleTimerFormFields() {
      const t = document.getElementById('new-timer-type').value;
      document.getElementById('timer-dow-fields').classList.toggle('hidden', t !== 'day_of_week');
      document.getElementById('timer-repeat-fields').classList.toggle('hidden', t !== 'repeat_interval');
      document.getElementById('timer-interval-fields').classList.toggle('hidden', t !== 'interval');
      document.getElementById('timer-datetime-fields').classList.toggle('hidden', t !== 'date_time');
    }
    function openTimersModal(tab = 'timers') {
      const slotOpts = `<option value="">-- NONE --</option>` + memorySlots.map(m => `<option value="${m.id}">${m.name}</option>`).join('');
      ['res-start-slot', 'res-end-slot', 'tpl-start-slot', 'tpl-end-slot'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.innerHTML = slotOpts;
      });
      toggleTimerFormFields();
      renderTimersList();
      switchSchedSubtab(tab);
      document.getElementById('timers-modal').classList.remove('hidden');
    }
    function closeTimersModal() { document.getElementById('timers-modal').classList.add('hidden'); }
    function renderTimersList() {
      document.getElementById('timers-list').innerHTML = timers.map(t => `<div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
        <div><span class="font-bold text-zinc-100">${t.name}</span> <span class="text-[9px] px-1.5 py-0.5 bg-zinc-900 border border-zinc-700 text-cyan-300 uppercase">${t.timer_type}</span><div class="text-[10px] text-zinc-400">Elapsed: <span class="${t.elapsed ? 'text-emerald-400 font-bold' : ''}">${t.elapsed ? 'True' : 'False'}</span></div></div>
        <button onclick="deleteTimer('${t.id}')" class="px-2 py-1 rounded bg-red-950/70 border border-red-800 text-red-300 font-bold text-[10px]">DEL</button>
      </div>`).join('');
    }
    async function deleteTimer(id) { await fetch(`/api/timers/${id}`, { method: 'DELETE' }); await refreshStateFromApi(); renderTimersList(); }
    async function createTimer(e) {
      e.preventDefault();
      const days = Array.from(document.querySelectorAll('input[name="timer-dow"]:checked')).map(c => parseInt(c.value, 10));
      await fetch('/api/timers', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name: document.getElementById('new-timer-name').value.trim(),
          timer_type: document.getElementById('new-timer-type').value,
          days,
          start_time: document.getElementById('new-timer-start-time').value,
          end_time: document.getElementById('new-timer-end-time').value,
          interval_ms: parseInt(document.getElementById('new-timer-ms').value, 10) || 5000,
          autoreset: document.getElementById('new-timer-autoreset').checked,
          repeat_minutes: parseInt(document.getElementById('new-timer-repeat-min').value, 10) || 30,
          duration_minutes: parseInt(document.getElementById('new-timer-duration-min').value, 10) || 5,
          offset_minutes: parseInt(document.getElementById('new-timer-offset-min').value, 10) || 0,
          start_dt: document.getElementById('new-timer-start-dt').value,
          end_dt: document.getElementById('new-timer-end-dt').value,
          enabled: document.getElementById('new-timer-enabled').checked
        })
      });
      document.getElementById('new-timer-name').value = '';
      await refreshStateFromApi();
      renderTimersList();
    }

    function renderSchedResourcesList() {
      document.getElementById('sched-resources-list').innerHTML = schedResources.map(r => `
        <div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
          <div class="flex items-center gap-2"><span class="w-3 h-3 rounded" style="background:${r.color}"></span><div><div class="font-bold text-zinc-100">${r.name}</div><div class="text-[10px] text-zinc-400">${r.description || ''}</div></div></div>
          <button onclick="deleteSchedResource('${r.id}')" class="px-2 py-1 rounded bg-red-950/70 border border-red-800 text-red-300 text-[10px] font-bold">DEL</button>
        </div>
      `).join('');
    }
    async function deleteSchedResource(id) { await fetch(`/api/sched/resources/${id}`, { method: 'DELETE' }); await refreshStateFromApi(); renderSchedResourcesList(); }
    async function createSchedResource(e) {
      e.preventDefault();
      await fetch('/api/sched/resources', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name: document.getElementById('res-name').value.trim(),
          description: document.getElementById('res-desc').value.trim(),
          color: document.getElementById('res-color').value,
          start_slot_id: document.getElementById('res-start-slot').value,
          start_value: document.getElementById('res-start-val').value.trim(),
          end_slot_id: document.getElementById('res-end-slot').value,
          end_value: document.getElementById('res-end-val').value.trim()
        })
      });
      document.getElementById('res-name').value = '';
      await refreshStateFromApi();
      renderSchedResourcesList();
    }

    function renderSchedTemplatesList() {
      document.getElementById('sched-templates-list').innerHTML = schedTemplates.map(t => `
        <div class="flex items-center justify-between bg-zinc-950 border border-zinc-800 px-3 py-2 rounded">
          <div class="flex items-center gap-2"><span class="w-3 h-3 rounded" style="background:${t.color}"></span><div><div class="font-bold text-zinc-100">${t.name} <span class="text-[9px] text-cyan-300">[${t.timer_type.toUpperCase()} &bull; ${t.duration}]</span></div><div class="text-[10px] text-zinc-400">Start Val: ${t.start_val_by_res ? '&lt;AssignedByResource&gt;' : (t.start_value || '—')} &bull; End Val: ${t.end_val_by_res ? '&lt;AssignedByResource&gt;' : (t.end_value || '—')}</div></div></div>
          <div class="flex items-center gap-1.5">
            <button onclick="editSchedTemplate('${t.id}')" class="px-2 py-1 rounded bg-sky-950/70 border border-sky-800 text-sky-300 text-[10px] font-bold">EDIT</button>
            <button onclick="deleteSchedTemplate('${t.id}')" class="px-2 py-1 rounded bg-red-950/70 border border-red-800 text-red-300 text-[10px] font-bold">DEL</button>
          </div>
        </div>
      `).join('');
    }
    function editSchedTemplate(id) {
      const t = schedTemplates.find(x => x.id === id);
      if (!t) return;
      document.getElementById('tpl-edit-id').value = t.id;
      document.getElementById('tpl-form-heading').textContent = `EDIT TEMPLATE: ${t.name}`;
      document.getElementById('tpl-cancel-edit-btn').classList.remove('hidden');
      document.getElementById('tpl-submit-btn').textContent = 'SAVE TEMPLATE';
      document.getElementById('tpl-name').value = t.name;
      document.getElementById('tpl-type').value = t.timer_type || 'one_time';
      document.getElementById('tpl-duration').value = t.duration || '01:00:00';
      document.getElementById('tpl-color').value = t.color || '#16a34a';
      document.getElementById('tpl-color-by-res').checked = !!t.color_by_resource;
      document.getElementById('tpl-sp-res').checked = !!t.start_prop_by_res;
      document.getElementById('tpl-start-slot').value = t.start_slot_id || '';
    function onTemplateDragStart(e, tplId) { draggedTemplateId = tplId; draggedEventId = null; }
    let draggedEventId = null;

    function onCalendarEventDragStart(e, evId) {
      e.stopPropagation();
      draggedEventId = evId;
      draggedTemplateId = null;
      try { e.dataTransfer.setData('text/plain', `ev:${evId}`); } catch (_) {}
    }

    async function deleteCalendarEvent(evId, e) {
      if (e) e.stopPropagation();
      const pendingIdx = pendingCalendarEvents.findIndex(x => x.id === evId);
      if (pendingIdx !== -1) {
        pendingCalendarEvents.splice(pendingIdx, 1);
        renderCalendarWorkspace();
        showToast('Removed staged event from calendar.');
        return;
      }
      await fetch(`/api/timers/${evId}`, { method: 'DELETE' });
      await refreshStateFromApi();
      renderTimersList();
      renderCalendarWorkspace();
      showToast('Deleted scheduled event from calendar.');
    }

    async function onCalendarCellDrop(e, resId, hour) {
      e.preventDefault();
      const pad = n => String(n).padStart(2, '0');
      const dateStr = calCursorDate.toISOString().slice(0, 10);

      // Move an existing event (pending or saved)
      if (draggedEventId) {
        const target = pendingCalendarEvents.find(x => x.id === draggedEventId) || timers.find(x => x.id === draggedEventId);
        if (target) {
          const stOld = parseInt(String(target.start_time || '00').slice(0, 2), 10) || 0;
          const etOld = parseInt(String(target.end_time || '01').slice(0, 2), 10) || (stOld + 1);
          const durH = Math.max(1, etOld - stOld);
          const endHour = Math.min(23, hour + durH);
          target.start_time = `${pad(hour)}:00:00`;
          target.end_time = `${pad(endHour)}:00:00`;
          target.start_dt = `${dateStr}T${pad(hour)}:00:00`;
          target.end_dt = `${dateStr}T${pad(endHour)}:00:00`;
          if (resId) target.resource_id = resId;
          const resObj = schedResources.find(r => r.id === target.resource_id);
          const tplObj = schedTemplates.find(t => t.id === target.template_id);
          if (resObj && tplObj && tplObj.color_by_resource) target.color = resObj.color;
          const isPending = pendingCalendarEvents.some(x => x.id === draggedEventId);
          if (!isPending) {
            await fetch(`/api/timers/${target.id}`, { method: 'DELETE' });
            await fetch('/api/timers', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(target) });
            await refreshStateFromApi();
          }
          showToast(`Moved "${target.name}" to ${pad(hour)}:00.`);
        }
        draggedEventId = null;
        renderCalendarWorkspace();
        return;
      }

      if (!draggedTemplateId) return;
      const tpl = schedTemplates.find(t => t.id === draggedTemplateId);
      const res = schedResources.find(r => r.id === resId) || schedResources[0];
      if (!tpl || !res) return;
      const durParts = String(tpl.duration || '01:00:00').split(':').map(Number);
      const durHours = Math.max(1, (durParts[0] || 1) + ((durParts[1] || 0) / 60));
      const endHour = Math.min(23, Math.floor(hour + durHours));
      pendingCalendarEvents.push({
        id: 'pending-' + Math.random().toString(36).substring(2, 7),
        name: `${tpl.name}_${res.name}_${Math.random().toString(36).substring(2, 6)}`,
        timer_type: tpl.timer_type === 'recurring' ? 'recurring_resource' : 'resource_event',
        days: tpl.days || [1, 2, 3, 4, 5],
        start_time: `${pad(hour)}:00:00`,
        end_time: `${pad(endHour)}:00:00`,
        start_dt: `${dateStr}T${pad(hour)}:00:00`,
        end_dt: `${dateStr}T${pad(endHour)}:00:00`,
        color: tpl.color_by_resource ? res.color : tpl.color,
        resource_id: res.id,
        template_id: tpl.id,
        enabled: true
      });
      draggedTemplateId = null;
      renderCalendarWorkspace();
      showToast(`Staged "${tpl.name}" on ${res.name} (${pad(hour)}:00). Click APPLY CHANGES to commit.`);
    }

    async function applyPendingCalendarEvents() {
      for (const ev of pendingCalendarEvents) {
        await fetch('/api/timers', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(ev) });
      }
      pendingCalendarEvents = [];
      await refreshStateFromApi();
      renderTimersList();
      renderCalendarWorkspace();
      showToast('Applied scheduled Resource Events to PULSEGRID Timer Engine.');
    }

    function renderCalendarWorkspace() {
      const sel = document.getElementById('active-calendar-select');
      if (sel && schedCalendars.length) {
        const curVal = sel.value;
        sel.innerHTML = schedCalendars.map(c => `<option value="${c.id}">${c.name}</option>`).join('');
        if (schedCalendars.some(c => c.id === curVal)) sel.value = curVal;
      }
      document.getElementById('cal-current-date-label').textContent = calCursorDate.toDateString();
      const cal = schedCalendars.find(c => c.id === (sel ? sel.value : '')) || schedCalendars[0];
      const resources = cal ? schedResources.filter(r => cal.resource_ids.includes(r.id)) : schedResources;
      const templates = cal ? schedTemplates.filter(t => cal.template_ids.includes(t.id)) : schedTemplates;

      document.getElementById('cal-templates-sidebar').innerHTML = templates.map(t => `
        <div draggable="true" ondragstart="onTemplateDragStart(event,'${t.id}')" class="p-2 rounded bg-zinc-900 border border-zinc-700 hover:border-cyan-400 cursor-grab text-[11px] font-bold text-zinc-100 flex items-center justify-between">
          <span>${t.name}</span><span class="w-2.5 h-2.5 rounded-full" style="background:${t.color}"></span>
        </div>
      `).join('');

      const allEvents = [...timers.filter(t => t.resource_id), ...pendingCalendarEvents];
      const grid = document.getElementById('cal-grid-container');
      if (calViewMode === 'list') {
        grid.innerHTML = allEvents.length
          ? allEvents.map(ev => `<div class="p-2.5 border-b border-zinc-800 flex items-center justify-between gap-2">
              <span class="font-bold truncate" style="color:${ev.color || '#38bdf8'}">${ev.name}</span>
              <div class="flex items-center gap-2 shrink-0">
                <span class="text-zinc-400">${ev.start_time || ev.start_dt} &rarr; ${ev.end_time || ev.end_dt}</span>
                <button type="button" onclick="deleteCalendarEvent('${ev.id}', event)" class="px-1.5 py-0.5 rounded bg-red-950/70 hover:bg-red-900 border border-red-800 text-red-300 text-[10px] font-bold" title="Delete event">&times;</button>
              </div>
            </div>`).join('')
          : `<div class="p-6 text-center text-zinc-500">No scheduled Resource Events yet. Drag a Template onto a Resource slot in DAY view.</div>`;
        return;
      }

      if (calViewMode === 'day' && resources.length === 0) {
        grid.innerHTML = `<div class="p-8 text-center text-zinc-400 space-y-2">
          <div class="font-bold text-amber-300 uppercase">No Resource Columns Created Yet</div>
          <div class="text-[11px] text-zinc-500">Go to the <strong class="text-zinc-200">RESOURCES</strong> tab and add at least one Resource (e.g. Newsroom Litt) so you have a column to drop templates onto.</div>
        </div>`;
        return;
      }

      const hours = Array.from({ length: 24 }, (_, i) => i);
      const cols = calViewMode === 'week'
        ? ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].map((d, idx) => ({ id: resources[0]?.id || '', label: d, dow: idx }))
        : resources.map(r => ({ id: r.id, label: r.name, dow: calCursorDate.getDay() }));

      let html = `<table class="w-full border-collapse text-[10px]"><thead><tr class="bg-zinc-900 border-b border-zinc-800"><th class="p-2 w-16 text-zinc-400">TIME</th>`;
      cols.forEach(c => { html += `<th class="p-2 border-l border-zinc-800 text-zinc-100 font-bold">${c.label}</th>`; });
      html += `</tr></thead><tbody>`;
      hours.forEach(h => {
        const label = `${String(h).padStart(2, '0')}:00`;
        html += `<tr class="border-b border-zinc-900"><td class="p-1.5 text-zinc-500 text-right pr-2">${label}</td>`;
        cols.forEach(c => {
          const matching = allEvents.filter(ev => {
            const stH = parseInt(String(ev.start_time || '00').slice(0, 2), 10);
            const etH = parseInt(String(ev.end_time || String(stH + 1)).slice(0, 2), 10) || (stH + 1);
            const dayMatch = calViewMode !== 'week' || !Array.isArray(ev.days) || ev.days.includes(c.dow);
            const resMatch = calViewMode === 'week' || !c.id || !ev.resource_id || ev.resource_id === c.id;
            return dayMatch && resMatch && h >= stH && h < Math.max(stH + 1, etH);
          });
          const badges = matching.map(ev => `<div draggable="true" ondragstart="onCalendarEventDragStart(event,'${ev.id}')" class="group px-1.5 py-1 rounded text-white font-bold mb-0.5 flex items-center justify-between gap-1 cursor-grab active:cursor-grabbing" style="background:${ev.color || '#0284c7'}">
            <span class="truncate">${ev.name}</span>
            <button type="button" onclick="deleteCalendarEvent('${ev.id}', event)" class="px-1 rounded hover:bg-black/40 text-white/80 hover:text-white text-[11px] leading-none shrink-0" title="Remove from schedule">&times;</button>
          </div>`).join('');
          html += `<td ondragover="event.preventDefault()" ondrop="onCalendarCellDrop(event,'${c.id}',${h})" class="p-1 border-l border-zinc-800 hover:bg-zinc-900/70 min-w-[120px] h-8 align-top">${badges}</td>`;
        });
        html += `</tr>`;
      });
      html += `</tbody></table>`;
      grid.innerHTML = html;
    }

    function renderEventLogs() {
      const box = document.getElementById('event-logs-console');
      box.innerHTML = eventLogs.slice().reverse().map(e => `<div class="flex gap-2 border-b border-zinc-900 pb-1"><span class="text-zinc-500 shrink-0">${e.ts}</span><span class="text-emerald-400 font-bold shrink-0">[${e.level}]</span><span class="text-sky-400 shrink-0">[${e.category}]</span><span class="text-zinc-200 break-all">${e.message}</span></div>`).join('');
    }
    async function saveSyslogConfig(e) {
      e.preventDefault();
      await fetch('/api/syslog', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ enabled: document.getElementById('syslog-enabled').checked, host: document.getElementById('syslog-host').value.trim(), port: parseInt(document.getElementById('syslog-port').value, 10) || 514 }) });
      await refreshStateFromApi();
      showToast('Syslog settings saved.');
    }
    async function sendTestSyslog() { await fetch('/api/syslog/test', { method: 'POST' }); await refreshStateFromApi(); showToast('Test syslog packet sent.'); }
    function exportPlaintextLogs() {
      const blob = new Blob([eventLogs.map(e => `${e.ts} [${e.level}] [${e.category}] ${e.message}`).join('\n') + '\n'], { type: 'text/plain;charset=utf-8' });
      const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = 'pulsegrid-logs.txt'; a.click();
    }
    async function clearEventLogs() { await fetch('/api/logs/clear', { method: 'POST' }); await refreshStateFromApi(); showToast('Logs cleared.'); }

    function openNewCalendarModal() {
      document.getElementById('new-calendar-name').value = '';
      document.getElementById('new-calendar-modal').classList.remove('hidden');
      setTimeout(() => document.getElementById('new-calendar-name').focus(), 40);
    }
    function closeNewCalendarModal() { document.getElementById('new-calendar-modal').classList.add('hidden'); }
    async function submitNewCalendar(e) {
      e.preventDefault();
      const name = (document.getElementById('new-calendar-name').value || '').trim();
      if (!name) return;
      const res = await fetch('/api/sched/calendars', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name })
      });
      if (res.ok) {
        const cal = await res.json();
        closeNewCalendarModal();
        await refreshStateFromApi();
        const sel = document.getElementById('active-calendar-select');
        if (sel) sel.value = cal.id;
        renderCalendarWorkspace();
        showToast(`Created calendar "${name}".`);
      }
    }
    async function deleteActiveCalendar() {
      const sel = document.getElementById('active-calendar-select');
      if (!sel || !sel.value) return;
      if (schedCalendars.length <= 1) {
        showToast('At least one calendar must remain.', true);
        return;
      }
      const res = await fetch(`/api/sched/calendars/${sel.value}`, { method: 'DELETE' });
      if (res.ok) {
        await refreshStateFromApi();
        renderCalendarWorkspace();
        showToast('Calendar deleted.');
      }
    }

    window.addEventListener('DOMContentLoaded', async () => {
      await refreshStateFromApi();
      connectWs();
    });
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def serve_index() -> HTMLResponse:
    return HTMLResponse(content=INDEX_HTML)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=int(os.environ.get("PORT", 8180)), reload=False)