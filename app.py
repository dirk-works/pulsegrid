# ==============================================================================
# PULSEGRID — Broadcast Telemetry, Patchbay & Scheduling Controller
# Self-contained FastAPI backend + embedded single-page Web UI
# Supports: Yellowtec Litt, ON-AIR 85 / Titus BPL, Axia xNodes & Consoles (LWRP),
#           Livewire RTP Audio, Telos VX, NTP Time Sync, and UDP Syslog.
# ==============================================================================
import asyncio
import datetime
import json
import os
import socket
import struct
import time
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

# ------------------------------------------------------------------------------
# Configuration & Persistence
# ------------------------------------------------------------------------------
DATA_DIR = os.environ.get("DATA_DIR", "/data")
os.makedirs(DATA_DIR, exist_ok=True)
STATE_FILE = os.path.join(DATA_DIR, "pulsegrid_state.json")

DEFAULT_STATE: Dict[str, Any] = {
    "devices": [
        {
            "id": "dev-litt-1",
            "name": "STUDIO A LITT",
            "device_type": "litt",
            "host": "192.168.1.50",
            "port": 93,
            "enable_gpio": True,
            "enable_audio": False,
            "gpio_port": "LP-1",
            "active_low": True,
            "connected": True,
            "segment_pin_map": {"red": 1, "yellow": 2, "green": 3, "blue": 4, "white": 5},
            "segment_labels": {"red": "ON AIR", "yellow": "HOT MIC", "green": "PHONE", "blue": "CODEC", "white": "DOOR"},
            "segment_states": {"red": False, "yellow": False, "green": False, "blue": False, "white": False},
            "segment_patterns": {"red": "solid", "yellow": "solid", "green": "solid", "blue": "solid", "white": "solid"},
            "pin_states": {"1": False, "2": False, "3": False, "4": False, "5": False},
            "onair85_pin_map": {"in1": 1, "in2": 2, "in3": 3, "in4": 4},
            "standby_blue": True,
            "onair85_mode": "off",
            "sign_active": False,
            "audio_db": -60.0,
        },
        {
            "id": "dev-node-1",
            "name": "STUDIO A XNODE",
            "device_type": "axia_node",
            "host": "192.168.1.40",
            "port": 93,
            "enable_gpio": True,
            "enable_audio": True,
            "gpio_port": "1",
            "active_low": True,
            "connected": True,
            "lw_channel": "1001",
            "segment_pin_map": {"red": 1, "yellow": 2, "green": 3, "blue": 4, "white": 5},
            "segment_labels": {"red": "", "yellow": "", "green": "", "blue": "", "white": ""},
            "segment_states": {"red": False, "yellow": False, "green": False, "blue": False, "white": False},
            "segment_patterns": {"red": "solid", "yellow": "solid", "green": "solid", "blue": "solid", "white": "solid"},
            "pin_states": {"1": False, "2": False, "3": False, "4": False, "5": False},
            "gpi_states": {"1": False, "2": False, "3": False, "4": False, "5": False},
            "onair85_pin_map": {"in1": 1, "in2": 2, "in3": 3, "in4": 4},
            "standby_blue": True,
            "onair85_mode": "off",
            "sign_active": False,
            "audio_db": -18.0,
        },
    ],
    "patch_views": ["All Patches", "Studios", "On-Air Tallies"],
    "flows": [],
    "memory_slots": [
        {
            "id": "mem-1",
            "type": "latching",
            "name": "StudioA_Mode",
            "value": False,
            "startup_state": "LastKnown",
            "persistent": True,
        }
    ],
    "timers": [],
    "sched_resources": [],
    "sched_templates": [],
    "sched_calendars": [
        {
            "id": "cal-default",
            "name": "AirChains",
            "description": "Primary schedule",
            "resource_ids": [],
            "template_ids": [],
        }
    ],
    "syslog": {"enabled": False, "host": "", "port": 514},
    "ntp": {
        "enabled": False,
        "server": "pool.ntp.org",
        "port": 123,
        "sync_interval_min": 60,
        "tz_offset": "local",
        "offset_ms": 0.0,
        "last_sync": "",
        "last_status": "NOT SYNCED",
    },
    "logs": [],
}


def load_state() -> Dict[str, Any]:
    """Load persisted controller state from disk, filling any missing defaults."""
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            for k, v in DEFAULT_STATE.items():
                if k not in data:
                    data[k] = json.loads(json.dumps(v))
            return data
        except Exception:
            pass
    return json.loads(json.dumps(DEFAULT_STATE))


def save_state(state: Dict[str, Any]) -> None:
    """Atomically write controller state to JSON on disk."""
    try:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
        os.replace(tmp, STATE_FILE)
    except Exception:
        pass


# ------------------------------------------------------------------------------
# Pure-Python UDP NTP Client (No extra pip dependencies required)
# ------------------------------------------------------------------------------
def query_ntp_offset_ms(host: str, port: int = 123, timeout: float = 3.0) -> float:
    """Query an NTP server over UDP port 123 and return clock offset in ms."""
    ntp_epoch_delta = 2208988800  # Seconds between 1900-01-01 and 1970-01-01
    packet = b"\x1b" + 47 * b"\0"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        t1 = time.time()
        sock.sendto(packet, (host, port))
        data, _ = sock.recvfrom(1024)
        t4 = time.time()
    if len(data) < 48:
        raise ValueError("Invalid NTP response packet")
    unpacked = struct.unpack("!12I", data[:48])
    t3 = (unpacked[10] - ntp_epoch_delta) + (unpacked[11] / float(2 ** 32))
    offset_sec = t3 - ((t1 + t4) / 2.0)
    return round(offset_sec * 1000.0, 2)


# ------------------------------------------------------------------------------
# Core Controller Class
# ------------------------------------------------------------------------------
class PulseGridController:
    def __init__(self) -> None:
        self.state: Dict[str, Any] = load_state()
        self.ws_clients: List[WebSocket] = []
        self.record_log("SYSTEM", "PULSEGRID Broadcast Telemetry & Patchbay Controller ready")

    def synced_now(self) -> datetime.datetime:
        """Return current station clock adjusted by NTP offset and configured UTC offset."""
        ntp_cfg = self.state.get("ntp", {})
        offset_ms = float(ntp_cfg.get("offset_ms", 0.0)) if ntp_cfg.get("enabled") else 0.0
        ts = time.time() + (offset_ms / 1000.0)
        tz_offset = str(ntp_cfg.get("tz_offset", "local")).strip().lower()
        if tz_offset and tz_offset != "local":
            try:
                hours = float(tz_offset)
                tz = datetime.timezone(datetime.timedelta(hours=hours))
                return datetime.datetime.fromtimestamp(ts, tz=tz)
            except ValueError:
                pass
        return datetime.datetime.fromtimestamp(ts)

    def record_log(self, category: str, message: str, level: str = "INFO") -> None:
        """Append an entry to the circular event log and optionally forward via UDP Syslog."""
        entry = {
            "ts": self.synced_now().strftime("%H:%M:%S.%f")[:-3],
            "level": level,
            "category": category,
            "message": message,
        }
        logs = self.state.setdefault("logs", [])
        logs.append(entry)
        if len(logs) > 250:
            del logs[:-250]

        syslog_cfg = self.state.get("syslog", {})
        if syslog_cfg.get("enabled") and syslog_cfg.get("host"):
            self._send_udp_syslog(syslog_cfg["host"], int(syslog_cfg.get("port", 514)), entry)

    def _send_udp_syslog(self, host: str, port: int, entry: Dict[str, str]) -> None:
        try:
            payload = f"<14>PULSEGRID [{entry['level']}] [{entry['category']}] {entry['message']}".encode("utf-8")
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.sendto(payload, (host, port))
        except Exception:
            pass

    async def broadcast_state(self) -> None:
        """Broadcast current JSON state to all connected WebSocket clients."""
        if not self.ws_clients:
            return
        payload = json.dumps({"type": "state", "state": self.state})
        stale: List[WebSocket] = []
        for ws in list(self.ws_clients):
            try:
                await ws.send_text(payload)
            except Exception:
                stale.append(ws)
        for ws in stale:
            if ws in self.ws_clients:
                self.ws_clients.remove(ws)

    def sync_ntp(self) -> Dict[str, Any]:
        """Perform an immediate UDP NTP sync against the configured server."""
        ntp_cfg = self.state.setdefault("ntp", {})
        server = str(ntp_cfg.get("server", "pool.ntp.org")).strip() or "pool.ntp.org"
        port = int(ntp_cfg.get("port", 123))
        try:
            offset_ms = query_ntp_offset_ms(server, port)
            ntp_cfg["offset_ms"] = offset_ms
            ntp_cfg["last_sync"] = self.synced_now().strftime("%Y-%m-%d %H:%M:%S")
            sign = "+" if offset_ms >= 0 else ""
            ntp_cfg["last_status"] = f"SYNCED ({sign}{offset_ms} ms)"
            self.record_log("NTP", f"Synced with {server}:{port} (offset={sign}{offset_ms} ms)")
        except Exception as exc:
            ntp_cfg["last_status"] = f"ERROR: {exc}"
            self.record_log("NTP", f"Sync failed with {server}:{port}: {exc}", "ERROR")
        save_state(self.state)
        return ntp_cfg


controller = PulseGridController()
app = FastAPI(title="PULSEGRID Controller")


# ------------------------------------------------------------------------------
# Background Scheduler Loop (NTP-Adjusted)
# ------------------------------------------------------------------------------
async def scheduler_loop() -> None:
    last_ntp_check = 0.0
    while True:
        try:
            now_dt = controller.synced_now()
            # Periodic NTP sync
            ntp_cfg = controller.state.get("ntp", {})
            if ntp_cfg.get("enabled"):
                interval_sec = max(60, int(ntp_cfg.get("sync_interval_min", 60)) * 60)
                if time.time() - last_ntp_check >= interval_sec:
                    last_ntp_check = time.time()
                    controller.sync_ntp()

            # Evaluate Day-of-Week & Date-Time timers
            dow = (now_dt.weekday() + 1) % 7  # Sun=0..Sat=6 to match JS getDay()
            hhmmss = now_dt.strftime("%H:%M:%S")
            changed = False
            for tmr in controller.state.get("timers", []):
                if not tmr.get("enabled", True):
                    continue
                ttype = tmr.get("timer_type", "day_of_week")
                if ttype in ("day_of_week", "resource_event", "recurring_resource"):
                    days = tmr.get("days", [1, 2, 3, 4, 5])
                    st = tmr.get("start_time", "00:00:00")
                    et = tmr.get("end_time", "23:59:59")
                    active = (dow in days) and (st <= hhmmss < et)
                    if bool(tmr.get("elapsed", False)) != active:
                        tmr["elapsed"] = active
                        tmr["elapsed_end"] = not active
                        changed = True
                        controller.record_log(
                            "TIMER",
                            f"Schedule '{tmr.get('name', tmr.get('id'))}' -> {'ACTIVE' if active else 'ENDED'}",
                        )
            if changed:
                save_state(controller.state)
                await controller.broadcast_state()
        except Exception:
            pass
        await asyncio.sleep(1.0)


@app.on_event("startup")
async def on_startup() -> None:
    asyncio.create_task(scheduler_loop())


# ------------------------------------------------------------------------------
# REST & WebSocket API Endpoints
# ------------------------------------------------------------------------------
@app.get("/api/state")
async def get_state() -> JSONResponse:
    return JSONResponse(controller.state)


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    controller.ws_clients.append(ws)
    try:
        await ws.send_text(json.dumps({"type": "state", "state": controller.state}))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        if ws in controller.ws_clients:
            controller.ws_clients.remove(ws)


# -- Patchbay View Folders --
@app.post("/api/views")
async def add_patch_view(payload: Dict[str, Any]) -> JSONResponse:
    name = str(payload.get("name", "")).strip()
    if name and name not in controller.state["patch_views"]:
        controller.state["patch_views"].append(name)
        controller.record_log("PATCHBAY", f"Created view folder '{name}'")
        save_state(controller.state)
        await controller.broadcast_state()
    return JSONResponse({"patch_views": controller.state["patch_views"]})


@app.delete("/api/views/{view_name}")
async def delete_patch_view(view_name: str) -> JSONResponse:
    clean = str(view_name).strip()
    if clean and clean != "All Patches" and clean in controller.state["patch_views"]:
        controller.state["patch_views"] = [v for v in controller.state["patch_views"] if v != clean]
        fallback = "Studios" if "Studios" in controller.state["patch_views"] else "All Patches"
        for fl in controller.state.get("flows", []):
            if fl.get("view") == clean:
                fl["view"] = fallback
        controller.record_log("PATCHBAY", f"Deleted view folder '{clean}' (patches moved to '{fallback}')")
        save_state(controller.state)
        await controller.broadcast_state()
    return JSONResponse({"patch_views": controller.state["patch_views"]})


# -- NTP & System Settings --
@app.post("/api/ntp")
async def save_ntp_settings(payload: Dict[str, Any]) -> JSONResponse:
    ntp_cfg = controller.state.setdefault("ntp", {})
    ntp_cfg["enabled"] = bool(payload.get("enabled", False))
    ntp_cfg["server"] = str(payload.get("server", "pool.ntp.org")).strip() or "pool.ntp.org"
    ntp_cfg["port"] = int(payload.get("port", 123))
    ntp_cfg["sync_interval_min"] = max(1, int(payload.get("sync_interval_min", 60)))
    ntp_cfg["tz_offset"] = str(payload.get("tz_offset", "local")).strip() or "local"
    save_state(controller.state)
    if ntp_cfg["enabled"]:
        controller.sync_ntp()
    await controller.broadcast_state()
    return JSONResponse({"ntp": ntp_cfg})


@app.post("/api/ntp/sync")
async def trigger_ntp_sync() -> JSONResponse:
    ntp_cfg = controller.sync_ntp()
    await controller.broadcast_state()
    return JSONResponse({"ntp": ntp_cfg})


# -- Syslog & Event Logs --
@app.post("/api/syslog")
async def save_syslog(payload: Dict[str, Any]) -> JSONResponse:
    controller.state["syslog"] = {
        "enabled": bool(payload.get("enabled", False)),
        "host": str(payload.get("host", "")).strip(),
        "port": int(payload.get("port", 514)),
    }
    controller.record_log("SYSLOG", f"Syslog updated: {controller.state['syslog']}")
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"syslog": controller.state["syslog"]})


@app.post("/api/syslog/test")
async def test_syslog() -> JSONResponse:
    controller.record_log("SYSLOG", "Test syslog packet dispatched from PULSEGRID")
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


@app.get("/api/logs/export")
async def export_logs() -> PlainTextResponse:
    lines = [
        f"{e.get('ts', '')} [{e.get('level', 'INFO')}] [{e.get('category', 'SYS')}] {e.get('message', '')}"
        for e in controller.state.get("logs", [])
    ]
    return PlainTextResponse("\n".join(lines) + "\n")


@app.delete("/api/logs")
async def clear_logs() -> JSONResponse:
    controller.state["logs"] = []
    controller.record_log("SYSTEM", "Log buffer cleared by user")
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


# -- State Sync Helper (Devices, Flows, Memory, Timers, Calendars) --
@app.post("/api/state/sync")
async def sync_full_state(payload: Dict[str, Any]) -> JSONResponse:
    for key in ("devices", "patch_views", "flows", "memory_slots", "timers", "sched_resources", "sched_templates", "sched_calendars"):
        if key in payload:
            controller.state[key] = payload[key]
    save_state(controller.state)
    await controller.broadcast_state()
    return JSONResponse({"ok": True})


# ------------------------------------------------------------------------------
# Embedded Web UI
# ------------------------------------------------------------------------------
INDEX_HTML = r"""<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PULSEGRID — Broadcast Telemetry, Patchbay &amp; Scheduling Controller</title>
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
    .seg-on-red { background-color: #ef4444; box-shadow: 0 0 22px rgba(239,68,68,0.75); color: #fff; }
    .seg-on-yellow { background-color: #eab308; box-shadow: 0 0 22px rgba(234,179,8,0.75); color: #18181b; }
    .seg-on-green { background-color: #22c55e; box-shadow: 0 0 22px rgba(34,197,94,0.75); color: #fff; }
    .seg-on-blue { background-color: #3b82f6; box-shadow: 0 0 22px rgba(59,130,246,0.75); color: #fff; }
    .seg-on-white { background-color: #f8fafc; box-shadow: 0 0 24px rgba(248,250,252,0.85); color: #09090b; }
    .bpl-acrylic-blade { border-radius: 3px; transition: all 0.14s ease; }
    .bpl-standby-blue { background: rgba(29,78,216,0.32); border: 1.5px solid #3b82f6; box-shadow: 0 0 22px rgba(37,99,235,0.65); }
    .bpl-onair-red { background: rgba(239,68,68,0.36); border: 1.5px solid #ef4444; box-shadow: 0 0 22px rgba(239,68,68,0.75); }
    .bpl-dark-off { background: rgba(39,39,42,0.35); border: 1.5px solid #3f3f46; }
    @keyframes pg-flash { 0%, 49% { opacity: 1; } 50%, 100% { opacity: 0.22; } }
    @keyframes pg-flash-inv { 0%, 49% { opacity: 0.22; } 50%, 100% { opacity: 1; } }
    .anim-flash_slow { animation: pg-flash 1.8s infinite; }
    .anim-flash_slow_inv { animation: pg-flash-inv 1.8s infinite; }
    .anim-flash { animation: pg-flash 0.35s infinite; }
    .anim-flash_inv { animation: pg-flash-inv 0.35s infinite; }
    .flow-grid-bg { background-color: #09090b; background-image: radial-gradient(rgba(161,161,170,0.14) 1.25px, transparent 1.25px); background-size: 20px 20px; }
    .flow-node { position: absolute; width: 200px; border-radius: 6px; background: #141417; border: 1px solid #3f3f46; cursor: grab; z-index: 10; }
    .flow-node.node-active { border-color: #10b981; box-shadow: 0 0 16px rgba(16,185,129,0.45); }
    .flow-node.node-bypassed { opacity: 0.48; border-style: dashed; }
    .flow-port { width: 14px; height: 14px; border-radius: 9999px; background: #27272a; border: 2px solid #a1a1aa; cursor: crosshair; }
    .flow-port:hover { transform: scale(1.25); background: #10b981; border-color: #fff; }
  </style>
</head>
<body class="min-h-screen flex flex-col">
  <header class="border-b border-zinc-800 bg-zinc-950/90 backdrop-blur sticky top-0 z-30">
    <div class="max-w-7xl mx-auto px-4 sm:px-6 h-16 flex items-center justify-between gap-4">
      <div class="flex items-center gap-3">
        <div class="w-9 h-9 rounded-lg bg-zinc-900 border border-emerald-500/40 flex items-center justify-center">
          <svg class="w-6 h-6" viewBox="0 0 32 32" fill="none">
            <g fill="#ef4444"><circle cx="12.5" cy="7.5" r="1.3"/><circle cx="16" cy="7.5" r="1.3"/><circle cx="19.5" cy="7.5" r="1.3"/></g>
            <g fill="#eab308"><circle cx="12.5" cy="11.5" r="1.3"/><circle cx="16" cy="11.5" r="1.3"/><circle cx="19.5" cy="11.5" r="1.3"/></g>
            <g fill="#22c55e"><circle cx="12.5" cy="15.5" r="1.3"/><circle cx="16" cy="15.5" r="1.3"/><circle cx="19.5" cy="15.5" r="1.3"/></g>
            <g fill="#3b82f6"><circle cx="12.5" cy="19.5" r="1.3"/><circle cx="16" cy="19.5" r="1.3"/><circle cx="19.5" cy="19.5" r="1.3"/></g>
          </svg>
        </div>
        <div>
          <div class="flex items-center gap-2">
            <h1 class="font-mono-tech font-extrabold text-lg tracking-widest text-zinc-100">PULSE<span class="text-emerald-400">GRID</span></h1>
            <div id="header-live-stats" class="flex items-center gap-2 text-[10px] font-mono-tech uppercase px-2.5 py-0.5 rounded bg-zinc-900 text-zinc-300 border border-zinc-700/80">
              <span class="w-1.5 h-1.5 rounded-full bg-emerald-400"></span><span>0/0 DEVICES ONLINE</span><span class="text-zinc-600">&bull;</span><span class="text-sky-300">0 ACTIVE</span>
            </div>
          </div>
          <p class="text-[11px] text-zinc-400 hidden sm:block">Broadcast Telemetry, Patchbay &amp; Studio Signal Matrix</p>
        </div>
      </div>
      <nav class="flex items-center gap-1.5 bg-zinc-900 p-1 rounded-lg border border-zinc-800">
        <button id="tab-monitor" onclick="switchTab('monitor')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700">SIGNAL MONITOR</button>
        <button id="tab-flows" onclick="switchTab('flows')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100">PATCHBAY</button>
        <button id="tab-devices" onclick="switchTab('devices')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100">DEVICES</button>
        <button id="tab-system" onclick="switchTab('system')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100">SYSTEM</button>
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
            <p class="text-xs text-zinc-400 mt-0.5">Click TEST on any patch row to trigger it live, or EDIT to wire nodes.</p>
          </div>
          <div class="flex flex-wrap items-center gap-2 shrink-0">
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
        <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-4 flex flex-wrap items-center justify-between gap-3">
          <div class="flex flex-wrap items-center gap-3">
            <button onclick="closeFlowEditor()" class="px-3 py-1.5 rounded-lg bg-zinc-800 border border-zinc-700 text-zinc-200 font-mono-tech font-bold text-xs">&larr; BACK</button>
            <input id="flow-editor-name" type="text" value="New Studio Patch" class="bg-black border border-zinc-700 rounded px-2.5 py-1 text-xs font-mono-tech font-bold text-zinc-100" />
            <select id="flow-editor-view" class="bg-black border border-zinc-700 rounded px-2.5 py-1 text-xs font-mono-tech font-bold text-zinc-100"></select>
            <label class="flex items-center gap-2 text-xs font-mono-tech text-zinc-300"><input id="flow-editor-enabled" type="checkbox" checked class="accent-emerald-500" /> ENABLED</label>
          </div>
          <button onclick="saveCurrentFlow()" class="px-4 py-2 rounded-lg bg-emerald-500 text-zinc-950 font-mono-tech font-extrabold text-xs uppercase">SAVE &amp; APPLY</button>
        </div>
        <div id="flow-canvas" class="relative w-full h-[460px] rounded-xl border border-zinc-800 flow-grid-bg overflow-auto select-none">
          <svg id="flow-wires-svg" class="absolute inset-0 w-full h-full z-0"></svg>
          <div id="flow-nodes-layer" class="relative w-full h-full z-10"></div>
        </div>
      </div>
    </section>

    <!-- DEVICES -->
    <section id="view-devices" class="hidden space-y-6">
      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5">
        <div class="flex items-center justify-between pb-4 border-b border-zinc-800">
          <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">REGISTERED HARDWARE DEVICES</h2>
        </div>
        <div id="registered-devices-list" class="mt-4 space-y-2.5"></div>
      </div>
    </section>

    <!-- SYSTEM (NTP + EVENT LOGS & SYSLOG) -->
    <section id="view-system" class="hidden space-y-6">
      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 space-y-4 font-mono-tech text-xs">
        <div class="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-zinc-800">
          <div>
            <h2 class="font-bold text-sm text-zinc-100 uppercase tracking-wider">SYSTEM TIME &amp; NTP SYNC</h2>
            <p class="text-[11px] font-sans text-zinc-400 mt-0.5">Keep timers and calendar schedules synchronized to an NTP server and station UTC offset.</p>
          </div>
          <span id="ntp-status-pill" class="text-[10px] font-bold uppercase px-2.5 py-1 rounded bg-zinc-950 border border-zinc-700 text-zinc-300">NOT SYNCED</span>
        </div>
        <form onsubmit="saveNtpConfig(event)" class="bg-zinc-950 border border-zinc-800 rounded-lg p-4 space-y-3">
          <label class="flex items-center gap-2 text-zinc-200 font-bold cursor-pointer">
            <input id="ntp-enabled" type="checkbox" class="accent-emerald-500 w-4 h-4" /> ENABLE NTP TIME SYNCHRONIZATION
          </label>
          <div class="grid grid-cols-1 sm:grid-cols-4 gap-3">
            <div><label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">NTP SERVER</label><input id="ntp-server" type="text" value="pool.ntp.org" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">UDP PORT</label><input id="ntp-port" type="number" value="123" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div><label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">INTERVAL (MIN)</label><input id="ntp-interval" type="number" value="60" min="1" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" /></div>
            <div>
              <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">TIMEZONE / UTC OFFSET</label>
              <select id="ntp-tz-offset" onchange="updateStationClockDisplay()" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-amber-300 font-bold">
                <option value="local">System Local</option>
                <option value="0">UTC (00:00)</option>
                <option value="-4">UTC-4 (EDT / AST)</option>
                <option value="-5">UTC-5 (EST / CDT)</option>
                <option value="-6">UTC-6 (CST / MDT)</option>
                <option value="-7">UTC-7 (MST / PDT)</option>
                <option value="-8">UTC-8 (PST / AKDT)</option>
                <option value="-9">UTC-9 (AKST)</option>
                <option value="-10">UTC-10 (HST)</option>
                <option value="1">UTC+1 (CET)</option>
                <option value="2">UTC+2 (EET)</option>
                <option value="8">UTC+8 (AWST)</option>
                <option value="9">UTC+9 (JST)</option>
                <option value="10">UTC+10 (AEST)</option>
              </select>
            </div>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-3 gap-3 pt-2 border-t border-zinc-800 text-[11px]">
            <div><span class="text-zinc-500">STATION CLOCK:</span> <span id="ntp-station-clock" class="text-emerald-400 font-bold">—</span></div>
            <div><span class="text-zinc-500">OFFSET:</span> <span id="ntp-offset-val" class="text-cyan-300 font-bold">0.00 ms</span></div>
            <div><span class="text-zinc-500">LAST SYNC:</span> <span id="ntp-last-sync" class="text-zinc-200">—</span></div>
          </div>
          <div class="flex flex-wrap gap-2 pt-1">
            <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">SAVE NTP SETTINGS</button>
            <button type="button" onclick="syncNtpNow()" class="px-3.5 py-1.5 rounded bg-sky-950 border border-sky-700 text-sky-300 font-bold uppercase">SYNC NOW</button>
          </div>
        </form>
      </div>

      <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5 space-y-4">
        <div class="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-zinc-800">
          <h2 class="font-mono-tech font-bold text-sm text-zinc-100 uppercase tracking-wider">CONTROLLER EVENT LOGS &amp; SYSLOG</h2>
          <div class="flex gap-2">
            <a href="/api/logs/export" download class="px-3 py-1.5 rounded bg-sky-950 border border-sky-700 text-sky-300 font-mono-tech font-bold text-xs uppercase">EXPORT .TXT</a>
            <button onclick="clearEventLogs()" class="px-3 py-1.5 rounded bg-red-950 border border-red-800 text-red-300 font-mono-tech font-bold text-xs uppercase">CLEAR LOGS</button>
          </div>
        </div>
        <form onsubmit="saveSyslogConfig(event)" class="bg-zinc-950 border border-zinc-800 rounded-lg p-3 flex flex-wrap items-end gap-3 font-mono-tech text-xs">
          <label class="flex items-center gap-2 text-zinc-200 font-bold pb-1"><input id="syslog-enabled" type="checkbox" class="accent-emerald-500" /> SYSLOG (UDP)</label>
          <input id="syslog-host" type="text" placeholder="192.168.1.100" class="flex-1 min-w-[160px] bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
          <input id="syslog-port" type="number" value="514" class="w-24 bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
          <button type="submit" class="px-3.5 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">SAVE</button>
          <button type="button" onclick="sendTestSyslog()" class="px-3 py-1.5 rounded bg-zinc-800 border border-zinc-700 text-zinc-200 font-bold uppercase">TEST</button>
        </form>
        <div id="event-logs-console" class="h-72 overflow-y-auto bg-black border border-zinc-800 rounded-lg p-3 font-mono-tech text-[11px] space-y-1.5"></div>
      </div>
    </section>
  </main>

  <!-- NEW VIEW FOLDER MODAL -->
  <div id="view-folder-modal" class="hidden fixed inset-0 z-50 bg-black/75 flex items-center justify-center p-4">
    <div class="bg-zinc-900 border border-zinc-700 rounded-xl max-w-md w-full p-5 space-y-4 font-mono-tech text-xs">
      <div class="flex items-center justify-between border-b border-zinc-800 pb-3">
        <h3 class="font-extrabold text-sm text-zinc-100 uppercase">NEW VIEW FOLDER</h3>
        <button onclick="document.getElementById('view-folder-modal').classList.add('hidden')" class="text-zinc-400 hover:text-white">&times;</button>
      </div>
      <form onsubmit="submitNewPatchView(event)" class="space-y-3">
        <input id="new-view-folder-name" type="text" required placeholder="e.g., Newsroom" class="w-full bg-black border border-zinc-700 px-2.5 py-2 text-zinc-100" />
        <div class="flex justify-end gap-2">
          <button type="button" onclick="document.getElementById('view-folder-modal').classList.add('hidden')" class="px-3 py-1.5 rounded bg-zinc-800 text-zinc-300 font-bold">CANCEL</button>
          <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 text-zinc-950 font-extrabold uppercase">CREATE</button>
        </div>
      </form>
    </div>
  </div>

  <script>
    let state = { devices: [], patch_views: ['All Patches', 'Studios'], flows: [], ntp: {}, syslog: {}, logs: [] };
    let activePatchView = 'All Patches';
    let editingFlowId = null;

    function showToast(msg, isError = false) {
      const bar = document.getElementById('toast-bar'), box = document.getElementById('toast-msg');
      box.textContent = msg;
      box.className = isError ? 'px-3 py-2 rounded-lg border text-xs font-mono-tech bg-red-950 border-red-700 text-red-200' : 'px-3 py-2 rounded-lg border text-xs font-mono-tech bg-emerald-950 border-emerald-700 text-emerald-200';
      bar.classList.remove('hidden');
      clearTimeout(window._tt);
      window._tt = setTimeout(() => bar.classList.add('hidden'), 3000);
    }

    function switchTab(tab) {
      ['monitor', 'flows', 'devices', 'system'].forEach(v => {
        document.getElementById(`view-${v}`).classList.toggle('hidden', v !== tab);
        document.getElementById(`tab-${v}`).className = v === tab
          ? 'px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700'
          : 'px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold text-zinc-400 hover:text-zinc-100';
      });
      if (tab === 'system') { renderNtpSettings(); renderEventLogs(); }
    }

    function updateHeaderLiveStats() {
      const el = document.getElementById('header-live-stats');
      const devs = state.devices || [];
      const online = devs.filter(d => d.connected).length;
      const active = devs.filter(d => d.sign_active || Object.values(d.segment_states || {}).some(Boolean)).length;
      el.innerHTML = `<span class="w-1.5 h-1.5 rounded-full ${online ? 'bg-emerald-400' : 'bg-red-500'}"></span><span>${online}/${devs.length} DEVICES ONLINE</span><span class="text-zinc-600">&bull;</span><span class="text-sky-300">${active} ACTIVE</span>`;
    }

    function updateStationClockDisplay() {
      const el = document.getElementById('ntp-station-clock');
      if (!el) return;
      const tzVal = (document.getElementById('ntp-tz-offset') || {}).value || (state.ntp && state.ntp.tz_offset) || 'local';
      const offMs = (state.ntp && state.ntp.enabled) ? Number(state.ntp.offset_ms || 0) : 0;
      const now = new Date(Date.now() + offMs);
      if (tzVal === 'local') el.textContent = `${now.toTimeString().slice(0, 8)} (Local)`;
      else {
        const hrs = parseFloat(tzVal) || 0;
        const shifted = new Date(now.getTime() + hrs * 3600000);
        el.textContent = `${shifted.toISOString().slice(11, 19)} (UTC${hrs >= 0 ? '+' : ''}${hrs})`;
      }
    }
    setInterval(updateStationClockDisplay, 1000);

    function renderNtpSettings() {
      const cfg = state.ntp || {};
      document.getElementById('ntp-enabled').checked = !!cfg.enabled;
      document.getElementById('ntp-server').value = cfg.server || 'pool.ntp.org';
      document.getElementById('ntp-port').value = cfg.port || 123;
      document.getElementById('ntp-interval').value = cfg.sync_interval_min || 60;
      document.getElementById('ntp-tz-offset').value = cfg.tz_offset || 'local';
      document.getElementById('ntp-offset-val').textContent = `${Number(cfg.offset_ms || 0).toFixed(2)} ms`;
      document.getElementById('ntp-last-sync').textContent = cfg.last_sync || '—';
      document.getElementById('ntp-status-pill').textContent = cfg.last_status || 'NOT SYNCED';
      updateStationClockDisplay();
    }

    async function saveNtpConfig(e) {
      e.preventDefault();
      const res = await fetch('/api/ntp', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          enabled: document.getElementById('ntp-enabled').checked,
          server: document.getElementById('ntp-server').value.trim(),
          port: parseInt(document.getElementById('ntp-port').value, 10) || 123,
          sync_interval_min: parseInt(document.getElementById('ntp-interval').value, 10) || 60,
          tz_offset: document.getElementById('ntp-tz-offset').value || 'local'
        })
      });
      const data = await res.json();
      state.ntp = data.ntp;
      renderNtpSettings();
      showToast('NTP settings saved.');
    }

    async function syncNtpNow() {
      const res = await fetch('/api/ntp/sync', { method: 'POST' });
      const data = await res.json();
      state.ntp = data.ntp;
      renderNtpSettings();
      showToast(state.ntp.last_status || 'NTP synced.');
    }

    function renderEventLogs() {
      const box = document.getElementById('event-logs-console');
      if (!box) return;
      box.innerHTML = (state.logs || []).slice().reverse().map(e =>
        `<div class="flex gap-2 border-b border-zinc-900 pb-1"><span class="text-zinc-500">${e.ts}</span><span class="text-emerald-400 font-bold">[${e.level}]</span><span class="text-sky-400">[${e.category}]</span><span class="text-zinc-200">${e.message}</span></div>`
      ).join('');
    }

    async function saveSyslogConfig(e) {
      e.preventDefault();
      await fetch('/api/syslog', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          enabled: document.getElementById('syslog-enabled').checked,
          host: document.getElementById('syslog-host').value.trim(),
          port: parseInt(document.getElementById('syslog-port').value, 10) || 514
        })
      });
      showToast('Syslog settings saved.');
    }
    async function sendTestSyslog() { await fetch('/api/syslog/test', { method: 'POST' }); showToast('Test syslog sent.'); }
    async function clearEventLogs() { await fetch('/api/logs', { method: 'DELETE' }); showToast('Logs cleared.'); }

    function renderPatchViewsTabs() {
      const box = document.getElementById('patchbay-views-tabs');
      box.innerHTML = (state.patch_views || ['All Patches']).map(v => {
        const isActive = v === activePatchView;
        const canDel = v !== 'All Patches';
        return `<div class="inline-flex items-center rounded text-[10px] font-bold uppercase ${isActive ? 'bg-emerald-500 text-zinc-950' : 'bg-zinc-900 text-zinc-300 border border-zinc-800'}">
          <button type="button" onclick="activePatchView='${v.replace(/'/g, "\\'")}';renderSavedFlowsList();" class="px-2.5 py-1 uppercase">${v}</button>
          ${canDel ? `<button type="button" onclick="deletePatchView('${v.replace(/'/g, "\\'")}', event)" class="ml-1 px-1 hover:text-red-400">&times;</button>` : ''}
        </div>`;
      }).join('');
    }

    function promptNewPatchView() {
      document.getElementById('new-view-folder-name').value = '';
      document.getElementById('view-folder-modal').classList.remove('hidden');
    }

    async function submitNewPatchView(e) {
      e.preventDefault();
      const name = document.getElementById('new-view-folder-name').value.trim();
      if (!name) return;
      const res = await fetch('/api/views', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name }) });
      const data = await res.json();
      state.patch_views = data.patch_views;
      activePatchView = name;
      document.getElementById('view-folder-modal').classList.add('hidden');
      renderSavedFlowsList();
      showToast(`Created view folder "${name}".`);
    }

    async function deletePatchView(name, e) {
      if (e) e.stopPropagation();
      const res = await fetch(`/api/views/${encodeURIComponent(name)}`, { method: 'DELETE' });
      const data = await res.json();
      state.patch_views = data.patch_views;
      if (activePatchView === name) activePatchView = 'All Patches';
      renderSavedFlowsList();
      showToast(`Deleted view folder "${name}".`);
    }

    function renderSavedFlowsList() {
      renderPatchViewsTabs();
      const box = document.getElementById('saved-flows-list');
      const list = activePatchView === 'All Patches' ? (state.flows || []) : (state.flows || []).filter(f => (f.view || 'Studios') === activePatchView);
      if (!list.length) {
        box.innerHTML = `<div class="text-center py-8 text-zinc-500 font-mono-tech text-xs border border-dashed border-zinc-800 rounded-lg">No patches in "${activePatchView}".</div>`;
        return;
      }
      box.innerHTML = list.map(f => {
        const inputs = (f.nodes || []).filter(n => n.kind === 'input');
        const isTesting = inputs.some(n => !!n.simActive);
        return `<div class="flex flex-wrap items-center justify-between gap-3 bg-zinc-950 border border-zinc-800 rounded-lg px-4 py-3">
          <div><div class="font-mono-tech font-extrabold text-sm text-zinc-100">${f.name}</div><div class="text-[11px] font-mono-tech text-zinc-400">${(f.nodes || []).length} COMPONENTS &bull; ${(f.wires || []).length} PATCH CORDS</div></div>
          <div class="flex gap-2">
            <button onclick="toggleFlowTest('${f.id}')" class="px-3 py-1.5 rounded font-mono-tech font-bold text-xs ${isTesting ? 'bg-emerald-500 text-zinc-950' : 'bg-emerald-950 border border-emerald-700 text-emerald-300'}">${isTesting ? 'STOP TEST' : 'TEST'}</button>
            <button onclick="toggleFlowEnabled('${f.id}')" class="px-3 py-1.5 rounded bg-zinc-900 border border-zinc-700 text-zinc-300 font-mono-tech font-bold text-xs">${f.enabled ? 'BYPASS' : 'ENGAGE'}</button>
            <button onclick="openFlowEditor('${f.id}')" class="px-3 py-1.5 rounded bg-sky-950 border border-sky-800 text-sky-300 font-mono-tech font-bold text-xs">EDIT</button>
            <button onclick="deleteSavedFlow('${f.id}')" class="px-3 py-1.5 rounded bg-red-950 border border-red-800 text-red-300 font-mono-tech font-bold text-xs">DELETE</button>
          </div>
        </div>`;
      }).join('');
    }

    async function pushState() {
      await fetch('/api/state/sync', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(state) });
    }
    function toggleFlowTest(id) {
      const f = (state.flows || []).find(x => x.id === id);
      if (!f) return;
      const inputs = (f.nodes || []).filter(n => n.kind === 'input');
      const next = !inputs.some(n => !!n.simActive);
      inputs.forEach(n => { n.simActive = next; });
      renderSavedFlowsList();
      pushState();
    }
    function toggleFlowEnabled(id) {
      const f = (state.flows || []).find(x => x.id === id);
      if (f) { f.enabled = !f.enabled; renderSavedFlowsList(); pushState(); }
    }
    function deleteSavedFlow(id) {
      state.flows = (state.flows || []).filter(x => x.id !== id);
      renderSavedFlowsList();
      pushState();
    }
    function openFlowEditor(id) {
      editingFlowId = id;
      document.getElementById('flows-list-view').classList.add('hidden');
      document.getElementById('flows-builder-view').classList.remove('hidden');
    }
    function closeFlowEditor() {
      document.getElementById('flows-builder-view').classList.add('hidden');
      document.getElementById('flows-list-view').classList.remove('hidden');
      renderSavedFlowsList();
    }
    function saveCurrentFlow() { closeFlowEditor(); pushState(); }

    function renderAll() {
      updateHeaderLiveStats();
      renderSavedFlowsList();
      renderNtpSettings();
      renderEventLogs();
      const grid = document.getElementById('devices-grid');
      const devs = (state.devices || []).filter(d => d.device_type !== 'axia_node');
      grid.innerHTML = devs.map(d => `<div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-5"><h3 class="font-mono-tech font-extrabold text-sm text-zinc-100">${d.name}</h3><p class="text-[11px] font-mono-tech text-zinc-400">${d.host}:${d.port}</p></div>`).join('');
      const rlist = document.getElementById('registered-devices-list');
      rlist.innerHTML = (state.devices || []).map(d => `<div class="bg-zinc-950 border border-zinc-800 rounded-lg px-4 py-3 font-mono-tech text-xs flex justify-between"><span>${d.name} (${d.host}:${d.port})</span><span class="text-sky-300">${d.device_type}</span></div>`).join('');
    }

    async function boot() {
      const res = await fetch('/api/state');
      state = await res.json();
      renderAll();
      const proto = location.protocol === 'https:' ? 'wss' : 'ws';
      const ws = new WebSocket(`${proto}://${location.host}/ws`);
      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(ev.data);
          if (msg.type === 'state') { state = msg.state; renderAll(); }
        } catch (_) {}
      };
    }
    boot();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def serve_index() -> HTMLResponse:
    return HTMLResponse(INDEX_HTML)


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8180"))
    uvicorn.run(app, host="0.0.0.0", port=port)