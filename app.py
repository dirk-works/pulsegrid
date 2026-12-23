# ... existing code ...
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
    }
# ... existing code ...
class SyslogIn(BaseModel):
    enabled: bool = False
    host: str = ""
    port: int = 514


class NtpIn(BaseModel):
    enabled: bool = False
    server: str = "pool.ntp.org"
    port: int = 123
    sync_interval_min: int = 60
    tz_offset: str = "local"

def query_ntp_offset_ms(server: str, port: int = 123, timeout: float = 3.0) -> float:
    """Query an NTP server over UDP (no external dependencies) and return clock offset in ms."""
    ntp_epoch = 2208988800  # seconds between 1900-01-01 and 1970-01-01
    packet = b"\x1b" + 47 * b"\0"
    t1 = time.time()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(timeout)
        s.sendto(packet, (server.strip(), int(port)))
        data, _ = s.recvfrom(1024)
    t4 = time.time()
    if len(data) < 48:
        raise ValueError("Invalid NTP response packet")
    tx_sec, tx_frac = struct.unpack("!II", data[40:48])
    rx_sec, rx_frac = struct.unpack("!II", data[32:40])
    t2 = (rx_sec - ntp_epoch) + (rx_frac / 2**32)
    t3 = (tx_sec - ntp_epoch) + (tx_frac / 2**32)
    offset_sec = ((t2 - t1) + (t3 - t4)) / 2.0
    return round(offset_sec * 1000.0, 2)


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
        self._last_ntp_check: float = 0.0

    def synced_now(self) -> datetime:
        """Return current station datetime adjusted by NTP offset and optional fixed UTC offset."""
        ntp = self.state.get("ntp", {})
        offset_sec = (float(ntp.get("offset_ms", 0.0)) / 1000.0) if ntp.get("enabled") else 0.0
        ts = time.time() + offset_sec
        tz_setting = str(ntp.get("tz_offset", "local") or "local").strip().lower()
        if tz_setting == "local":
            return datetime.fromtimestamp(ts)
        try:
            hours = float(tz_setting)
            from datetime import timezone, timedelta
            return datetime.fromtimestamp(ts, tz=timezone(timedelta(hours=hours)))
        except Exception:
            return datetime.fromtimestamp(ts)
            ntp["last_status"] = f"SYNCED ({offset_ms:+.2f} ms)"
            self.logger.log("NTP", f"Synced with {server}:{port} (offset={offset_ms:+.2f} ms)", "INFO", self.state.get("syslog"))
        except Exception as exc:
            ntp["last_status"] = f"ERROR: {exc}"
            self.logger.log("NTP", f"Failed to sync with {server}:{port}: {exc}", "WARN", self.state.get("syslog"))
        self._last_ntp_check = time.monotonic()
        save_state(self.state)
        await self.broadcast_state()
        return ntp
# ... existing code ...
    async def _periodic_engine_loop(self) -> None:
        while True:
            try:
                ntp_cfg = self.state.get("ntp", {})
                if ntp_cfg.get("enabled") and ntp_cfg.get("server"):
                    interval_sec = max(60, int(ntp_cfg.get("sync_interval_min", 60) or 60) * 60)
                    if (time.monotonic() - self._last_ntp_check) >= interval_sec:
                        await self.sync_ntp_now()
                now_dt = self.synced_now()
                dow = (now_dt.weekday() + 1) % 7  # Sun=0 .. Sat=6
                hhmmss = now_dt.strftime("%H:%M:%S")
# ... existing code ...
            "syslog": self.state.get("syslog", {"enabled": False, "host": "", "port": 514}),
            "ntp": self.state.get("ntp", default_state()["ntp"]),
            "logs": self.logger.entries[-300:],
            "sim_inputs": self.sim_inputs,
        }
# ... existing code ...
@app.post("/api/syslog")
async def save_syslog(payload: SyslogIn) -> JSONResponse:
    controller.state["syslog"] = payload.dict()
    save_state(controller.state)
    controller.logger.log("SYSLOG", f"Syslog config updated (enabled={payload.enabled})", "INFO", controller.state.get("syslog"))
    await controller.broadcast_state()
    return JSONResponse(controller.state["syslog"])


@app.post("/api/ntp")
async def save_ntp(payload: NtpIn) -> JSONResponse:
    ntp = controller.state.setdefault("ntp", default_state()["ntp"])
    ntp.update(payload.dict())
    save_state(controller.state)
    if ntp.get("enabled") and ntp.get("server"):
        await controller.sync_ntp_now()
    else:
        await controller.broadcast_state()
    return JSONResponse(ntp)


@app.post("/api/ntp/sync")
async def trigger_ntp_sync() -> JSONResponse:
    ntp = await controller.sync_ntp_now()
    return JSONResponse(ntp)
# ... existing code ...
      <nav class="flex items-center gap-1.5 bg-zinc-900 p-1 rounded-lg border border-zinc-800">
        <button id="tab-monitor" onclick="switchTab('monitor')" class="px-3 py-1.5 rounded-md text-xs font-mono-tech font-bold bg-zinc-800 text-emerald-400 border border-zinc-700">SIGNAL MONITOR</button>
          <div class="grid grid-cols-1 sm:grid-cols-4 gap-3">
            <div>
              <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">NTP SERVER HOST / IP</label>
              <input id="ntp-server" type="text" value="pool.ntp.org" placeholder="pool.ntp.org or 192.168.1.10" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
            </div>
            <div>
              <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">UDP PORT</label>
              <input id="ntp-port" type="number" value="123" min="1" max="65535" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
            </div>
            <div>
              <label class="block text-[9px] font-bold text-zinc-400 uppercase mb-1">SYNC INTERVAL (MINUTES)</label>
              <input id="ntp-interval" type="number" value="60" min="1" max="1440" class="w-full bg-black border border-zinc-700 px-2.5 py-1.5 text-zinc-100" />
            </div>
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
                <option value="8">UTC+8 (AWST / CST)</option>
                <option value="9">UTC+9 (JST)</option>
                <option value="10">UTC+10 (AEST)</option>
              </select>
            </div>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-3 gap-3 pt-2 border-t border-zinc-800 text-[11px]">
            <div><span class="text-zinc-500">STATION CLOCK:</span> <span id="ntp-station-clock" class="text-emerald-400 font-bold">—</span></div>
            <div><span class="text-zinc-500">MEASURED OFFSET:</span> <span id="ntp-offset-val" class="text-cyan-300 font-bold">0.00 ms</span></div>
            <div><span class="text-zinc-500">LAST SYNC:</span> <span id="ntp-last-sync" class="text-zinc-200">—</span></div>
          </div>
          <div class="flex flex-wrap items-center gap-2 pt-1">
            <button type="submit" class="px-4 py-1.5 rounded bg-emerald-500 hover:bg-emerald-400 text-zinc-950 font-extrabold uppercase">SAVE NTP SETTINGS</button>
            <button type="button" onclick="syncNtpNow()" class="px-3.5 py-1.5 rounded bg-sky-950/80 hover:bg-sky-900 border border-sky-700 text-sky-300 font-bold uppercase">SYNC NOW</button>
          </div>
        </form>
      </div>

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
    let ntpCfg = { enabled: false, server: 'pool.ntp.org', port: 123, sync_interval_min: 60, tz_offset: 'local', offset_ms: 0, last_sync: '', last_status: 'NOT SYNCED' };
    function updateStationClockDisplay() {
      const el = document.getElementById('ntp-station-clock');
      if (!el) return;
      const tzSel = document.getElementById('ntp-tz-offset');
      const tzVal = tzSel ? tzSel.value : (ntpCfg.tz_offset || 'local');
      const offsetMs = ntpCfg.enabled ? Number(ntpCfg.offset_ms || 0) : 0;
      const now = new Date(Date.now() + offsetMs);
      if (tzVal === 'local') {
        el.textContent = `${now.toTimeString().slice(0, 8)} (Local)`;
      } else {
        const hrs = parseFloat(tzVal) || 0;
        const shifted = new Date(now.getTime() + (hrs * 3600000));
        const sign = hrs >= 0 ? '+' : '';
        el.textContent = `${shifted.toISOString().slice(11, 19)} (UTC${sign}${hrs})`;
      }
    }
    setInterval(updateStationClockDisplay, 1000);
    function renderNtpSettings() {
      const en = document.getElementById('ntp-enabled');
      if (!en) return;
      en.checked = !!ntpCfg.enabled;
      document.getElementById('ntp-server').value = ntpCfg.server || 'pool.ntp.org';
      document.getElementById('ntp-port').value = ntpCfg.port || 123;
      document.getElementById('ntp-interval').value = ntpCfg.sync_interval_min || 60;
      const tzEl = document.getElementById('ntp-tz-offset');
      if (tzEl) tzEl.value = ntpCfg.tz_offset || 'local';
      document.getElementById('ntp-offset-val').textContent = `${Number(ntpCfg.offset_ms || 0).toFixed(2)} ms`;
      document.getElementById('ntp-last-sync').textContent = ntpCfg.last_sync || '—';
      updateStationClockDisplay();
      const pill = document.getElementById('ntp-status-pill');
      if (pill) {
        pill.textContent = ntpCfg.last_status || 'NOT SYNCED';
        pill.className = String(ntpCfg.last_status || '').startsWith('SYNCED')
          ? 'text-[10px] font-mono-tech font-bold uppercase px-2.5 py-1 rounded bg-emerald-950/80 border border-emerald-700 text-emerald-300'
          : 'text-[10px] font-mono-tech font-bold uppercase px-2.5 py-1 rounded bg-zinc-950 border border-zinc-700 text-zinc-300';
      }
    }
    async function saveNtpConfig(e) {
      e.preventDefault();
      const res = await fetch('/api/ntp', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          enabled: document.getElementById('ntp-enabled').checked,
          server: document.getElementById('ntp-server').value.trim() || 'pool.ntp.org',
          port: parseInt(document.getElementById('ntp-port').value, 10) || 123,
          sync_interval_min: parseInt(document.getElementById('ntp-interval').value, 10) || 60,
          tz_offset: document.getElementById('ntp-tz-offset').value || 'local'
        })
      });
      if (res.ok) ntpCfg = await res.json();
      renderNtpSettings();
      showToast('NTP settings saved.');
    }
    async function syncNtpNow() {
      const res = await fetch('/api/ntp/sync', { method: 'POST' });
      if (res.ok) ntpCfg = await res.json();
      renderNtpSettings();
      showToast(ntpCfg.last_status || 'NTP sync complete.');
    }
# ... existing code ...