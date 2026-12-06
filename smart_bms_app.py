import asyncio
import csv
import datetime
import io
import json
import os
import shutil
import struct
import subprocess
import threading
import webbrowser
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from bleak import BleakScanner, BleakClient
from bleak.exc import BleakError

try:
    from bleak.exc import BleakBluetoothNotAvailableError
except ImportError:
    BleakBluetoothNotAvailableError = BleakError

try:
    import webview  # Optional: pip install pywebview for native desktop window
    HAS_WEBVIEW = True
except ImportError:
    HAS_WEBVIEW = False


# Standard Smart BMS BLE Service & Characteristic UUIDs
BMS_CHARACTERISTICS = [
    ("0000ff01-0000-1000-8000-00805f9b34fb", "0000ff02-0000-1000-8000-00805f9b34fb", "JBD"),
    ("0000ffe1-0000-1000-8000-00805f9b34fb", "0000ffe1-0000-1000-8000-00805f9b34fb", "JK"),
    ("0000fff1-0000-1000-8000-00805f9b34fb", "0000fff2-0000-1000-8000-00805f9b34fb", "DALY"),
]

CMD_JBD_BASIC_INFO = bytearray([0xDD, 0xA5, 0x03, 0x00, 0xFF, 0xFD, 0x77])
CMD_JBD_CELL_VOLT  = bytearray([0xDD, 0xA5, 0x04, 0x00, 0xFF, 0xFC, 0x77])
CMD_DALY_STATUS    = bytearray([0xA5, 0x40, 0x90, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x7D])


def build_jk_command(cmd_byte: int, value: int = 0, length: int = 0, counter: int = 0) -> bytearray:
    frame = bytearray(20)
    frame[0:4] = b"\xAA\x55\x90\xEB"
    frame[4] = cmd_byte & 0xFF
    frame[5] = length & 0xFF
    if length == 4:
        struct.pack_into("<I", frame, 6, value)
    frame[16] = counter & 0xFF
    frame[19] = sum(frame[:19]) & 0xFF
    return frame


def build_jbd_mos_command(chg_on: bool, dsg_on: bool) -> bytearray:
    ctrl = (0 if chg_on else 0x01) | (0 if dsg_on else 0x02)
    chk = (0x10000 - (0xE1 + 0x02 + 0x00 + ctrl)) & 0xFFFF
    return bytearray([0xDD, 0x5A, 0xE1, 0x02, 0x00, ctrl, (chk >> 8) & 0xFF, chk & 0xFF, 0x77])


CMD_JK_CELL_INFO   = build_jk_command(0x96)
CMD_JK_DEVICE_INFO = build_jk_command(0x97)


class BMSBackend:
    """Thread-safe asyncio BLE worker for JBD, JK, and DALY Smart BMS."""

    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()

        self.lock = threading.Lock()
        self.rx_buffer = bytearray()
        self.stop_event = None
        self.active_client = None
        self.write_uuid = None
        self.write_with_response = True
        self.jk_counter = 1

        self.power_history = deque(maxlen=40)
        self.log_rows = deque(maxlen=1000)
        self.session_stats = {
            "min_v": None, "max_v": None, "peak_power": 0.0,
            "max_delta_mv": 0, "samples": 0
        }
        self.state = {
            "status": "disconnected",
            "status_text": "Ready — Click 'Scan BMS' to begin",
            "error": None,
            "scanning": False,
            "devices": [],
            "connected_name": None,
            "protocol": None,
            "device_info": None,
            "telemetry": {},
            "alerts": [],
        }

    def _run_loop(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def get_state(self) -> dict:
        with self.lock:
            return {
                **self.state,
                "power_history": list(self.power_history),
                "session_stats": dict(self.session_stats),
                "log_count": len(self.log_rows),
            }

    def export_csv_bytes(self) -> bytes:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["Timestamp", "Protocol", "Voltage_V", "Current_A", "Power_W", "SOC_%", "Cells_V"])
        with self.lock:
            writer.writerows(self.log_rows)
        return buf.getvalue().encode("utf-8")

    def scan(self):
        asyncio.run_coroutine_threadsafe(self._scan_async(), self.loop)

    def connect(self, address: str, name: str):
        asyncio.run_coroutine_threadsafe(self._connect_async(address, name), self.loop)

    def disconnect(self):
        if self.stop_event and not self.stop_event.is_set():
            self.loop.call_soon_threadsafe(self.stop_event.set)

    def set_switch(self, target: str, enable: bool):
        asyncio.run_coroutine_threadsafe(self._set_switch_async(target, enable), self.loop)

    async def _set_switch_async(self, target: str, enable: bool):
        if not self.active_client or not self.active_client.is_connected or not self.write_uuid:
            return
        proto = self.state.get("protocol")
        try:
            if proto == "JK":
                reg_map = {"charge": 0x1D, "discharge": 0x1E, "balancer": 0x1F}
                if target in reg_map:
                    cmd = build_jk_command(reg_map[target], 1 if enable else 0, length=4, counter=self.jk_counter)
                    self.jk_counter = (self.jk_counter + 1) & 0xFF
                    await self.active_client.write_gatt_char(self.write_uuid, cmd, response=self.write_with_response)
            elif proto == "JBD":
                t = self.state.get("telemetry", {})
                chg = enable if target == "charge" else bool(t.get("chg_mos", True))
                dsg = enable if target == "discharge" else bool(t.get("dsg_mos", True))
                cmd = build_jbd_mos_command(chg, dsg)
                await self.active_client.write_gatt_char(self.write_uuid, cmd, response=self.write_with_response)
        except BleakError as e:
            with self.lock:
                self.state["error"] = f"Switch command failed: {e}"

    async def _scan_async(self):
        with self.lock:
            self.state["scanning"] = True
            self.state["error"] = None
            self.state["status_text"] = "Scanning nearby Bluetooth BMS devices (5s)..."
        try:
            devices = await BleakScanner.discover(timeout=5.0)
            result = [{"name": d.name or "Unknown Device", "address": d.address} for d in devices]
            with self.lock:
                self.state["devices"] = result
                self.state["status_text"] = f"Found {len(result)} Bluetooth device(s)."
        except BleakBluetoothNotAvailableError:
            with self.lock:
                self.state["devices"] = []
                self.state["error"] = "Bluetooth adapter nahi mila! Windows Settings > Bluetooth ON karein."
                self.state["status_text"] = "Bluetooth adapter not found."
        except BleakError as e:
            with self.lock:
                self.state["devices"] = []
                self.state["error"] = f"Bluetooth scan error: {e}"
                self.state["status_text"] = "Scan failed."
        finally:
            with self.lock:
                self.state["scanning"] = False

    def _handle_notification(self, sender, data: bytearray):
        self.rx_buffer.extend(data)
        while len(self.rx_buffer) > 0:
            if self.rx_buffer[:4] == b"\x55\xAA\xEB\x90":
                if len(self.rx_buffer) >= 300:
                    self._parse_jk(self.rx_buffer[:300])
                    del self.rx_buffer[:300]
                else:
                    break
            elif self.rx_buffer[0] == 0xA5:
                if len(self.rx_buffer) >= 13:
                    self._parse_daly(self.rx_buffer[:13])
                    del self.rx_buffer[:13]
                else:
                    break
            elif self.rx_buffer[0] == 0xDD:
                if len(self.rx_buffer) < 7:
                    break
                payload_len = self.rx_buffer[3]
                expected_len = 4 + payload_len + 3
                if len(self.rx_buffer) >= expected_len:
                    if self.rx_buffer[expected_len - 1] == 0x77:
                        self._parse_jbd(self.rx_buffer[:expected_len])
                        del self.rx_buffer[:expected_len]
                    else:
                        del self.rx_buffer[0]
                else:
                    break
            else:
                del self.rx_buffer[0]

    def _evaluate_alerts(self, t: dict) -> list:
        alerts = []
        soc = t.get("soc")
        if soc is not None and soc <= 20:
            alerts.append(f"Low Battery SOC ({soc}%)")
        for temp in t.get("temps", []):
            if temp["value"] >= 45.0:
                alerts.append(f"High Temp ({temp['label']}: {temp['value']}°C)")
        cells = t.get("cells") or []
        if cells:
            c_min, c_max = min(cells), max(cells)
            delta_mv = round((c_max - c_min) * 1000)
            if delta_mv >= 50:
                alerts.append(f"High Cell Imbalance ({delta_mv} mV)")
            if c_min <= 3.00:
                alerts.append(f"Low Cell Voltage ({c_min:.3f} V)")
            if c_max >= 4.22:
                alerts.append(f"High Cell Voltage ({c_max:.3f} V)")
        return alerts

    def _record_telemetry(self, updates: dict):
        with self.lock:
            t = dict(self.state["telemetry"])
            t.update(updates)
            self.state["telemetry"] = t
            self.state["alerts"] = self._evaluate_alerts(t)

            v = t.get("voltage")
            p = t.get("power")
            if p is not None:
                self.power_history.append(p)
                if abs(p) > abs(self.session_stats["peak_power"]):
                    self.session_stats["peak_power"] = p
            if v is not None:
                if self.session_stats["min_v"] is None or v < self.session_stats["min_v"]:
                    self.session_stats["min_v"] = v
                if self.session_stats["max_v"] is None or v > self.session_stats["max_v"]:
                    self.session_stats["max_v"] = v
            cells = t.get("cells") or []
            if cells:
                delta_mv = round((max(cells) - min(cells)) * 1000)
                if delta_mv > self.session_stats["max_delta_mv"]:
                    self.session_stats["max_delta_mv"] = delta_mv

            self.session_stats["samples"] += 1
            ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            cells_str = ";".join(f"{c:.3f}" for c in cells)
            self.log_rows.append([
                ts, t.get("protocol", ""), v or "", t.get("current", ""),
                p or "", t.get("soc", ""), cells_str
            ])

    def _parse_jbd(self, data: bytearray):
        if len(data) < 7 or data[0] != 0xDD:
            return
        cmd = data[1]
        if cmd == 0x03 and len(data) >= 27:
            voltage = round(struct.unpack(">H", data[4:6])[0] * 0.01, 2)
            current = round(struct.unpack(">h", data[6:8])[0] * 0.01, 2)
            rem_ah  = round(struct.unpack(">H", data[8:10])[0] * 0.01, 1)
            nom_ah  = round(struct.unpack(">H", data[10:12])[0] * 0.01, 1)
            cycles  = struct.unpack(">H", data[12:14])[0]
            soc     = data[23]
            fet     = data[24]
            num_temps = data[26]

            temps = []
            for i in range(num_temps):
                idx = 27 + i * 2
                if idx + 2 <= len(data) - 3:
                    raw_t = struct.unpack(">H", data[idx:idx + 2])[0]
                    temps.append({"label": f"T{i+1}", "value": round((raw_t - 2731) * 0.1, 1)})

            self._record_telemetry({
                "protocol": "JBD",
                "voltage": voltage,
                "current": current,
                "power": round(voltage * current, 1),
                "soc": soc,
                "soh": None,
                "rem_ah": rem_ah,
                "nom_ah": nom_ah,
                "cycles": cycles,
                "chg_mos": bool(fet & 0x01),
                "dsg_mos": bool(fet & 0x02),
                "bal_active": None,
                "bal_current": None,
                "temps": temps,
            })
        elif cmd == 0x04:
            num_cells = data[3] // 2
            cells = []
            for i in range(num_cells):
                idx = 4 + i * 2
                if idx + 2 <= len(data) - 3:
                    cells.append(round(struct.unpack(">H", data[idx:idx + 2])[0] / 1000.0, 3))
            if cells:
                self._record_telemetry({"cells": cells})

    def _parse_daly(self, data: bytearray):
        if len(data) >= 13 and data[0] == 0xA5 and data[2] == 0x90:
            voltage = round(struct.unpack(">H", data[4:6])[0] * 0.1, 2)
            current = round((struct.unpack(">H", data[8:10])[0] - 30000) * 0.1, 2)
            soc     = round(struct.unpack(">H", data[10:12])[0] * 0.1, 1)
            self._record_telemetry({
                "protocol": "DALY",
                "voltage": voltage,
                "current": current,
                "power": round(voltage * current, 1),
                "soc": soc,
                "soh": None,
                "rem_ah": None,
                "nom_ah": None,
                "cycles": None,
                "chg_mos": None,
                "dsg_mos": None,
                "bal_active": None,
                "bal_current": None,
                "temps": [],
                "cells": [],
            })

    def _parse_jk(self, data: bytearray):
        if len(data) < 300 or (sum(data[:299]) & 0xFF) != data[299]:
            return
        frame_type = data[4]
        if frame_type == 0x03:
            vendor = data[6:22].split(b"\x00", 1)[0].decode("ascii", errors="ignore")
            hw     = data[22:30].split(b"\x00", 1)[0].decode("ascii", errors="ignore")
            sw     = data[30:38].split(b"\x00", 1)[0].decode("ascii", errors="ignore")
            with self.lock:
                self.state["device_info"] = f"{vendor} (HW {hw} • SW {sw})"
        elif frame_type == 0x02:
            cell_mask = struct.unpack_from("<I", data, 70)[0]
            cells = []
            for i in range(32):
                if (cell_mask >> i) & 1:
                    v = round(struct.unpack_from("<H", data, 6 + i * 2)[0] * 0.001, 3)
                    if v > 0:
                        cells.append(v)

            voltage = round(struct.unpack_from("<I", data, 150)[0] * 0.001, 2)
            current = round(struct.unpack_from("<i", data, 158)[0] * 0.001, 2)
            mos_t   = struct.unpack_from("<h", data, 144)[0]
            t1      = struct.unpack_from("<h", data, 162)[0]
            t2      = struct.unpack_from("<h", data, 164)[0]

            temps = []
            for label, raw_t in [("MOS", mos_t), ("T1", t1), ("T2", t2)]:
                if raw_t != -2000:
                    temps.append({"label": label, "value": round(raw_t * 0.1, 1)})

            self._record_telemetry({
                "protocol": "JK",
                "voltage": voltage,
                "current": current,
                "power": round(voltage * current, 1),
                "soc": data[173],
                "soh": data[190],
                "rem_ah": round(struct.unpack_from("<I", data, 174)[0] * 0.001, 1),
                "nom_ah": round(struct.unpack_from("<I", data, 178)[0] * 0.001, 1),
                "cycles": struct.unpack_from("<I", data, 182)[0],
                "chg_mos": bool(data[198]),
                "dsg_mos": bool(data[199]),
                "bal_active": bool(data[172]),
                "bal_current": round(struct.unpack_from("<h", data, 170)[0] * 0.001, 3),
                "temps": temps,
                "cells": cells,
            })

    async def _connect_async(self, address: str, name: str):
        self.stop_event = asyncio.Event()
        self.rx_buffer.clear()
        with self.lock:
            self.state["status"] = "connecting"
            self.state["error"] = None
            self.state["status_text"] = f"Connecting to {name}..."
            self.state["telemetry"] = {}
            self.state["alerts"] = []
            self.state["device_info"] = None
            self.power_history.clear()
            self.session_stats = {"min_v": None, "max_v": None, "peak_power": 0.0, "max_delta_mv": 0, "samples": 0}

        try:
            async with BleakClient(address, timeout=15.0) as client:
                if not client.is_connected:
                    with self.lock:
                        self.state["error"] = "Connection fail ho gaya!"
                        self.state["status"] = "disconnected"
                    return

                char_map = {c.uuid.lower(): c for s in client.services for c in s.characteristics}
                notify_uuid = write_uuid = proto = None
                write_with_response = True
                for n_uuid, w_uuid, p in BMS_CHARACTERISTICS:
                    if n_uuid in char_map and w_uuid in char_map:
                        notify_uuid, write_uuid, proto = n_uuid, w_uuid, p
                        props = char_map[w_uuid].properties
                        write_with_response = "write" in props and "write-without-response" not in props
                        break

                if not notify_uuid:
                    with self.lock:
                        self.state["error"] = "Standard BMS UUID nahi mila (JBD/JK/DALY)."
                        self.state["status"] = "disconnected"
                    return

                self.active_client = client
                self.write_uuid = write_uuid
                self.write_with_response = write_with_response

                with self.lock:
                    self.state["status"] = "connected"
                    self.state["connected_name"] = name
                    self.state["protocol"] = proto
                    self.state["status_text"] = f"Live telemetry streaming from {name} ({proto})"

                await client.start_notify(notify_uuid, self._handle_notification)

                if proto == "JK":
                    await client.write_gatt_char(write_uuid, CMD_JK_DEVICE_INFO, response=write_with_response)
                    await asyncio.sleep(0.3)
                    await client.write_gatt_char(write_uuid, CMD_JK_CELL_INFO, response=write_with_response)

                try:
                    while client.is_connected and not self.stop_event.is_set():
                        if proto == "DALY":
                            self.rx_buffer.clear()
                            await client.write_gatt_char(write_uuid, CMD_DALY_STATUS, response=write_with_response)
                        elif proto == "JBD":
                            self.rx_buffer.clear()
                            await client.write_gatt_char(write_uuid, CMD_JBD_BASIC_INFO, response=write_with_response)
                            await asyncio.sleep(0.4)
                            await client.write_gatt_char(write_uuid, CMD_JBD_CELL_VOLT, response=write_with_response)
                        await asyncio.sleep(2.0)
                finally:
                    try:
                        if client.is_connected:
                            await client.stop_notify(notify_uuid)
                    except Exception:
                        pass

        except BleakBluetoothNotAvailableError:
            with self.lock:
                self.state["error"] = "Bluetooth adapter nahi mila! Windows Bluetooth check karein."
        except BleakError as e:
            with self.lock:
                self.state["error"] = f"Connection error: {e}"
        finally:
            self.active_client = None
            self.write_uuid = None
            with self.lock:
                self.state["status"] = "disconnected"
                self.state["connected_name"] = None
                self.state["protocol"] = None
                self.state["status_text"] = "Disconnected."


DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Smart BMS Monitor</title>
<style>
  :root {
    --bg: #060913;
    --panel: rgba(15, 23, 42, 0.80);
    --card: rgba(20, 30, 52, 0.88);
    --cell: rgba(11, 18, 34, 0.94);
    --border: rgba(56, 189, 248, 0.16);
    --text: #f8fafc;
    --dim: #94a3b8;
    --cyan: #38bdf8;
    --green: #22c55e;
    --amber: #f59e0b;
    --red: #ef4444;
    --purple: #a855f7;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: 'Segoe UI', system-ui, -apple-system, sans-serif;
    background:
      radial-gradient(circle at 15% 10%, rgba(56, 189, 248, 0.13), transparent 35%),
      radial-gradient(circle at 85% 90%, rgba(34, 197, 94, 0.11), transparent 35%),
      var(--bg);
    color: var(--text);
    min-height: 100vh;
    padding: 12px 16px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .header {
    background: var(--panel);
    backdrop-filter: blur(12px);
    border: 1px solid var(--border);
    border-radius: 14px;
    padding: 10px 14px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }
  .brand { display: flex; align-items: center; gap: 11px; }
  .logo {
    width: 38px; height: 38px; border-radius: 10px;
    background: linear-gradient(135deg, #0284c7, #22c55e);
    display: grid; place-items: center;
    box-shadow: 0 0 18px rgba(56, 189, 248, 0.35);
  }
  .brand h1 { font-size: 16px; font-weight: 700; letter-spacing: 0.4px; }
  .brand p { font-size: 11px; color: var(--cyan); opacity: 0.9; }

  .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 7px; }
  .badge {
    display: inline-flex; align-items: center; gap: 6px;
    padding: 6px 11px; border-radius: 999px;
    font-size: 11px; font-weight: 700;
    background: rgba(239, 68, 68, 0.14); color: var(--red);
    border: 1px solid rgba(239, 68, 68, 0.3);
  }
  .badge.connected {
    background: rgba(34, 197, 94, 0.14); color: var(--green);
    border-color: rgba(34, 197, 94, 0.35);
  }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; }
  .badge.connected .dot { box-shadow: 0 0 8px var(--green); animation: pulse 1.6s infinite; }
  @keyframes pulse { 0%,100% { opacity: 1; } 50% { opacity: 0.35; } }

  select, button {
    font-family: inherit; font-size: 12px; border-radius: 8px; border: 1px solid var(--border); outline: none;
  }
  select {
    background: var(--cell); color: var(--text);
    padding: 6px 9px; min-width: 195px; max-width: 240px;
  }
  button {
    padding: 6px 12px; font-weight: 600; cursor: pointer;
    transition: transform 0.12s ease, filter 0.15s ease;
  }
  button:hover:not(:disabled) { filter: brightness(1.12); transform: translateY(-1px); }
  button:disabled { opacity: 0.45; cursor: not-allowed; }
  .btn-scan { background: linear-gradient(135deg, #0284c7, #2563eb); color: #fff; border: none; }
  .btn-connect { background: linear-gradient(135deg, #16a34a, #22c55e); color: #052e16; border: none; }
  .btn-disconnect { background: linear-gradient(135deg, #dc2626, #ef4444); color: #fff; border: none; }
  .btn-sec { background: rgba(51, 65, 85, 0.78); color: var(--text); }

  .alert-banner {
    display: none; align-items: center; justify-content: space-between;
    background: rgba(245, 158, 11, 0.15); border: 1px solid rgba(245, 158, 11, 0.45);
    color: #fde68a; padding: 8px 14px; border-radius: 10px; font-size: 12px; font-weight: 700;
  }
  .err-banner {
    display: none; background: rgba(239, 68, 68, 0.15); border: 1px solid rgba(239, 68, 68, 0.4);
    color: #fecaca; padding: 8px 14px; border-radius: 10px; font-size: 12px; font-weight: 600;
  }

  .top-grid { display: grid; grid-template-columns: 220px 1fr; gap: 10px; }
  .card {
    background: var(--card); backdrop-filter: blur(10px);
    border: 1px solid var(--border); border-radius: 13px; padding: 12px;
  }
  .gauge-card { display: flex; flex-direction: column; align-items: center; justify-content: space-between; text-align: center; }
  .card-title { font-size: 10.5px; font-weight: 700; letter-spacing: 0.9px; color: var(--dim); text-transform: uppercase; }
  .gauge-wrap { position: relative; width: 146px; height: 146px; margin: 4px 0; }
  .gauge-wrap svg { transform: rotate(-90deg); width: 146px; height: 146px; }
  .gauge-center { position: absolute; inset: 0; display: flex; flex-direction: column; align-items: center; justify-content: center; }
  .soc-val { font-size: 28px; font-weight: 800; line-height: 1.05; }
  .soc-state { font-size: 10.5px; font-weight: 700; letter-spacing: 0.8px; margin-top: 3px; color: var(--dim); }
  .cap-text { font-size: 12px; font-weight: 600; color: var(--cyan); }

  .right-col { display: flex; flex-direction: column; gap: 10px; }
  .kpi-grid { display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); gap: 9px; }
  .kpi {
    background: var(--card); border: 1px solid var(--border); border-radius: 11px;
    padding: 10px 11px 9px; position: relative; overflow: hidden;
  }
  .kpi::before { content: ""; position: absolute; top: 0; left: 0; right: 0; height: 3px; background: var(--accent, var(--cyan)); }
  .kpi-label { font-size: 10px; font-weight: 700; color: var(--dim); letter-spacing: 0.5px; }
  .kpi-val { font-size: 20px; font-weight: 800; margin-top: 5px; color: var(--accent, var(--text)); }

  .chart-card { flex: 1; display: flex; flex-direction: column; min-height: 110px; }
  .chart-hdr { display: flex; justify-content: space-between; align-items: center; margin-bottom: 5px; }
  .chart-hdr span { font-size: 11.5px; font-weight: 700; }
  .chart-range { font-size: 11px; color: var(--dim); }
  .chart-box {
    flex: 1; background: var(--cell); border-radius: 9px; border: 1px solid rgba(255,255,255,0.05);
    overflow: hidden; min-height: 70px;
  }
  .chart-box svg { width: 100%; height: 100%; display: block; }

  /* Interactive Control & Status Strip */
  .strip {
    background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
    padding: 8px 12px; display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 8px;
  }
  .pills { display: flex; flex-wrap: wrap; gap: 7px; align-items: center; }
  .ctrl-pill {
    padding: 5px 11px; border-radius: 8px; font-size: 11.5px; font-weight: 700;
    background: rgba(30, 41, 59, 0.85); color: var(--dim);
    border: 1px solid rgba(255,255,255,0.08); cursor: pointer;
  }
  .ctrl-pill.on { background: rgba(34, 197, 94, 0.14); color: var(--green); border-color: rgba(34, 197, 94, 0.35); }
  .ctrl-pill.off { background: rgba(239, 68, 68, 0.14); color: var(--red); border-color: rgba(239, 68, 68, 0.35); }
  .ctrl-pill.active { background: rgba(56, 189, 248, 0.14); color: var(--cyan); border-color: rgba(56, 189, 248, 0.35); }
  .temps { font-size: 11.5px; font-weight: 600; color: var(--amber); }

  .cells-section { flex: 1; display: flex; flex-direction: column; gap: 7px; }
  .cells-hdr { display: flex; justify-content: space-between; align-items: center; }
  .cells-hdr h2 { font-size: 13.5px; font-weight: 700; }
  .cell-stats { font-size: 12px; font-weight: 700; color: var(--cyan); }
  .cells-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(142px, 1fr)); gap: 9px; }
  .cell-box {
    background: var(--cell); border: 1px solid var(--border); border-radius: 10px;
    padding: 9px 11px; transition: border-color 0.25s ease;
  }
  .cell-box.high { border-color: var(--green); box-shadow: 0 0 12px rgba(34, 197, 94, 0.15); }
  .cell-box.low  { border-color: var(--amber); box-shadow: 0 0 12px rgba(245, 158, 11, 0.15); }
  .cell-top { display: flex; justify-content: space-between; align-items: center; font-size: 10.5px; color: var(--dim); font-weight: 700; }
  .cell-tag { font-size: 9px; padding: 1px 6px; border-radius: 99px; font-weight: 800; }
  .cell-tag.high { background: rgba(34, 197, 94, 0.2); color: var(--green); }
  .cell-tag.low  { background: rgba(245, 158, 11, 0.2); color: var(--amber); }
  .cell-v { font-size: 17px; font-weight: 800; margin: 4px 0 6px; }
  .cell-bar-bg { height: 5px; background: rgba(255,255,255,0.08); border-radius: 99px; overflow: hidden; }
  .cell-bar-fill { height: 100%; border-radius: 99px; background: var(--cyan); transition: width 0.35s ease; }

  .empty-box {
    background: var(--panel); border: 1px dashed var(--border); border-radius: 12px;
    padding: 24px; text-align: center; color: var(--dim); font-size: 12.5px;
  }
  .footer { display: flex; justify-content: space-between; align-items: center; font-size: 11px; color: var(--dim); padding: 2px 4px; }

  /* Session Report Modal */
  .modal-bg {
    display: none; position: fixed; inset: 0; background: rgba(2, 6, 23, 0.78);
    backdrop-filter: blur(6px); place-items: center; z-index: 50;
  }
  .modal-bg.open { display: grid; }
  .modal {
    background: #111827; border: 1px solid var(--border); border-radius: 16px;
    padding: 20px; width: 420px; max-width: 92vw;
  }
  .modal h3 { font-size: 16px; margin-bottom: 12px; color: var(--cyan); }
  .stat-row { display: flex; justify-content: space-between; padding: 8px 0; border-bottom: 1px solid rgba(255,255,255,0.06); font-size: 13px; }
  .modal-actions { display: flex; justify-content: flex-end; gap: 8px; margin-top: 16px; }
</style>
</head>
<body>
  <div class="header">
    <div class="brand">
      <div class="logo">
        <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="white" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round">
          <polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"></polygon>
        </svg>
      </div>
      <div>
        <h1>SMART BMS MONITOR</h1>
        <p>Real-Time Bluetooth Battery Management &amp; Cell Diagnostics (JBD • JK • DALY)</p>
      </div>
    </div>

    <div class="controls">
      <span id="statusBadge" class="badge"><span class="dot"></span><span id="statusLabel">DISCONNECTED</span></span>
      <button id="scanBtn" class="btn-scan" onclick="scanBMS()">Scan BMS</button>
      <select id="deviceSelect"><option value="">No devices scanned</option></select>
      <button id="connectBtn" class="btn-connect" onclick="toggleConnect()" disabled>Connect</button>
      <button class="btn-sec" onclick="openReport()">Report</button>
      <button class="btn-sec" onclick="exportCSV()">Export CSV</button>
    </div>
  </div>

  <div id="alertBanner" class="alert-banner">
    <span id="alertText"></span>
    <button class="btn-sec" style="padding:3px 9px;font-size:11px" onclick="toggleSound()" id="soundBtn">Sound: ON</button>
  </div>
  <div id="errBanner" class="err-banner"></div>

  <div class="top-grid">
    <div class="card gauge-card">
      <div class="card-title">Battery SOC</div>
      <div class="gauge-wrap">
        <svg viewBox="0 0 146 146">
          <defs>
            <linearGradient id="socGrad" x1="0%" y1="0%" x2="100%" y2="100%">
              <stop offset="0%" stop-color="#22c55e" />
              <stop offset="100%" stop-color="#38bdf8" />
            </linearGradient>
          </defs>
          <circle cx="73" cy="73" r="59" fill="none" stroke="rgba(255,255,255,0.07)" stroke-width="12" />
          <circle id="socRing" cx="73" cy="73" r="59" fill="none" stroke="url(#socGrad)" stroke-width="12"
                  stroke-linecap="round" stroke-dasharray="370.71" stroke-dashoffset="370.71"
                  style="transition: stroke-dashoffset 0.5s ease;" />
        </svg>
        <div class="gauge-center">
          <div id="socVal" class="soc-val">--%</div>
          <div id="socState" class="soc-state">IDLE</div>
        </div>
      </div>
      <div id="capText" class="cap-text">Capacity: -- / -- Ah</div>
    </div>

    <div class="right-col">
      <div class="kpi-grid">
        <div class="kpi" style="--accent: var(--cyan);">
          <div class="kpi-label">TOTAL VOLTAGE</div>
          <div id="kVolt" class="kpi-val">--.-- V</div>
        </div>
        <div class="kpi" style="--accent: var(--green);">
          <div class="kpi-label">CURRENT</div>
          <div id="kCurr" class="kpi-val">--.-- A</div>
        </div>
        <div class="kpi" style="--accent: var(--amber);">
          <div class="kpi-label">LIVE POWER</div>
          <div id="kPow" class="kpi-val">--- W</div>
        </div>
        <div class="kpi" style="--accent: #fb7185;">
          <div class="kpi-label">MAX TEMP</div>
          <div id="kTemp" class="kpi-val">--.- °C</div>
        </div>
        <div class="kpi" style="--accent: var(--purple);">
          <div class="kpi-label">CYCLES / SOH</div>
          <div id="kCyc" class="kpi-val">--</div>
        </div>
      </div>

      <div class="card chart-card">
        <div class="chart-hdr">
          <span>Live Power Trend (Watts)</span>
          <span id="chartRange" class="chart-range">Waiting for stream...</span>
        </div>
        <div class="chart-box">
          <svg id="powerChart" viewBox="0 0 600 90" preserveAspectRatio="none">
            <defs>
              <linearGradient id="areaGrad" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stop-color="#22c55e" stop-opacity="0.38" />
                <stop offset="100%" stop-color="#22c55e" stop-opacity="0.0" />
              </linearGradient>
            </defs>
            <path id="chartArea" fill="url(#areaGrad)" d=""></path>
            <path id="chartLine" fill="none" stroke="#22c55e" stroke-width="2.5" d=""></path>
          </svg>
        </div>
      </div>
    </div>
  </div>

  <div class="strip">
    <div class="pills">
      <button id="pillChg" class="ctrl-pill" onclick="toggleSwitch('charge')" disabled>Charge MOS: --</button>
      <button id="pillDsg" class="ctrl-pill" onclick="toggleSwitch('discharge')" disabled>Discharge MOS: --</button>
      <button id="pillBal" class="ctrl-pill" onclick="toggleSwitch('balancer')" disabled>Balancer: --</button>
    </div>
    <div id="tempsDetail" class="temps">Sensors: --</div>
  </div>

  <div class="cells-section">
    <div class="cells-hdr">
      <h2>Individual Cell Voltages</h2>
      <div id="cellStats" class="cell-stats">Max: -- V &nbsp;|&nbsp; Min: -- V &nbsp;|&nbsp; Delta: -- mV</div>
    </div>
    <div id="cellsWrap" class="empty-box">
      BMS connect karne ke baad har cell ka live voltage aur health bar yahan dikhega.
    </div>
  </div>

  <div class="footer">
    <span id="footerStatus">Ready — Click 'Scan BMS' to begin</span>
    <span id="footerInfo"></span>
  </div>

  <div id="reportModal" class="modal-bg" onclick="if(event.target===this) closeReport()">
    <div class="modal">
      <h3>Session Summary &amp; Health Report</h3>
      <div class="stat-row"><span>Device / Protocol</span><strong id="repProto">--</strong></div>
      <div class="stat-row"><span>Min / Max Pack Voltage</span><strong id="repVolt">--</strong></div>
      <div class="stat-row"><span>Peak Power</span><strong id="repPower">--</strong></div>
      <div class="stat-row"><span>Max Cell Imbalance</span><strong id="repDelta">--</strong></div>
      <div class="stat-row"><span>Recorded Samples</span><strong id="repSamples">0</strong></div>
      <div class="modal-actions">
        <button class="btn-sec" onclick="exportCSV()">Download CSV</button>
        <button class="btn-scan" onclick="closeReport()">Close</button>
      </div>
    </div>
  </div>

<script>
  const CIRC = 2 * Math.PI * 59;
  let currentStatus = "disconnected";
  let lastState = {};
  let lastCellCount = 0;
  let soundEnabled = true;
  let lastBeepTime = 0;

  async function postJSON(url, body = {}) {
    await fetch(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    refresh();
  }

  function scanBMS() { postJSON("/api/scan"); }

  function toggleConnect() {
    if (currentStatus === "connected" || currentStatus === "connecting") {
      postJSON("/api/disconnect");
    } else {
      const sel = document.getElementById("deviceSelect");
      const opt = sel.options[sel.selectedIndex];
      if (!opt || !opt.value) return;
      postJSON("/api/connect", { address: opt.value, name: opt.dataset.name || opt.text });
    }
  }

  function toggleSwitch(target) {
    const t = lastState.telemetry || {};
    const curMap = { charge: !!t.chg_mos, discharge: !!t.dsg_mos, balancer: !!t.bal_active };
    const nextVal = !curMap[target];
    if (confirm(`Kya aap ${target.toUpperCase()} ko ${nextVal ? "ON" : "OFF"} karna chahte hain?`)) {
      postJSON("/api/switch", { target, enable: nextVal });
    }
  }

  function exportCSV() { window.location.href = "/api/export_csv"; }

  function openReport() {
    const st = lastState.session_stats || {};
    document.getElementById("repProto").textContent = `${lastState.connected_name || "None"} (${lastState.protocol || "--"})`;
    document.getElementById("repVolt").textContent = st.min_v != null ? `${st.min_v.toFixed(2)} V / ${st.max_v.toFixed(2)} V` : "--";
    document.getElementById("repPower").textContent = `${(st.peak_power || 0).toFixed(1)} W`;
    document.getElementById("repDelta").textContent = `${st.max_delta_mv || 0} mV`;
    document.getElementById("repSamples").textContent = `${st.samples || 0}`;
    document.getElementById("reportModal").classList.add("open");
  }
  function closeReport() { document.getElementById("reportModal").classList.remove("open"); }

  function toggleSound() {
    soundEnabled = !soundEnabled;
    document.getElementById("soundBtn").textContent = `Sound: ${soundEnabled ? "ON" : "OFF"}`;
  }

  function playAlertBeep() {
    const now = Date.now();
    if (!soundEnabled || now - lastBeepTime < 6000) return;
    lastBeepTime = now;
    try {
      const ctx = new (window.AudioContext || window.webkitAudioContext)();
      const osc = ctx.createOscillator();
      osc.type = "sine"; osc.frequency.value = 880;
      osc.connect(ctx.destination); osc.start();
      setTimeout(() => { osc.stop(); ctx.close(); }, 180);
    } catch (e) {}
  }

  function drawChart(vals) {
    const line = document.getElementById("chartLine");
    const area = document.getElementById("chartArea");
    const rng  = document.getElementById("chartRange");
    if (!vals || vals.length < 2) return;

    const w = 600, h = 90, pad = 8;
    const minV = Math.min(...vals), maxV = Math.max(...vals);
    const span = Math.max(maxV - minV, 10);
    const pts = vals.map((v, i) => {
      const x = (i / (vals.length - 1)) * w;
      const y = (h - pad) - ((v - minV) / span) * (h - pad * 2);
      return [x.toFixed(1), y.toFixed(1)];
    });

    const dLine = "M " + pts.map(p => p.join(",")).join(" L ");
    const dArea = dLine + ` L ${w},${h} L 0,${h} Z`;
    const color = vals[vals.length - 1] >= 0 ? "#22c55e" : "#f59e0b";
    line.setAttribute("d", dLine); line.setAttribute("stroke", color);
    area.setAttribute("d", dArea);
    rng.textContent = `Min: ${minV.toFixed(0)} W  |  Max: ${maxV.toFixed(0)} W  |  Now: ${vals[vals.length - 1].toFixed(1)} W`;
  }

  function renderCells(cells) {
    const wrap = document.getElementById("cellsWrap");
    const stats = document.getElementById("cellStats");
    if (!cells || !cells.length) return;

    const cMax = Math.max(...cells), cMin = Math.min(...cells);
    const deltaMv = Math.round((cMax - cMin) * 1000);
    stats.textContent = `Max: ${cMax.toFixed(3)} V  |  Min: ${cMin.toFixed(3)} V  |  Delta: ${deltaMv} mV`;

    if (cells.length !== lastCellCount) {
      lastCellCount = cells.length;
      wrap.className = "cells-grid";
      wrap.innerHTML = cells.map((_, i) => `
        <div class="cell-box" id="cbox-${i}">
          <div class="cell-top"><span>Cell ${i + 1}</span><span class="cell-tag" id="ctag-${i}"></span></div>
          <div class="cell-v" id="cval-${i}">--.--- V</div>
          <div class="cell-bar-bg"><div class="cell-bar-fill" id="cbar-${i}" style="width:0%"></div></div>
        </div>
      `).join("");
    }

    cells.forEach((v, i) => {
      const box = document.getElementById(`cbox-${i}`);
      const tag = document.getElementById(`ctag-${i}`);
      const val = document.getElementById(`cval-${i}`);
      const bar = document.getElementById(`cbar-${i}`);
      val.textContent = `${v.toFixed(3)} V`;

      const pct = Math.max(5, Math.min(100, ((v - 2.8) / (4.25 - 2.8)) * 100));
      bar.style.width = `${pct.toFixed(1)}%`;

      box.classList.remove("high", "low"); tag.classList.remove("high", "low");
      tag.textContent = ""; bar.style.background = "var(--cyan)";

      if (deltaMv > 0 && v === cMax) {
        box.classList.add("high"); tag.classList.add("high"); tag.textContent = "HIGH"; bar.style.background = "var(--green)";
      } else if (deltaMv > 0 && v === cMin) {
        box.classList.add("low"); tag.classList.add("low"); tag.textContent = "LOW"; bar.style.background = "var(--amber)";
      }
    });
  }

  async function refresh() {
    try {
      const res = await fetch("/api/state");
      const s = await res.json();
      lastState = s;
      currentStatus = s.status;

      const errEl = document.getElementById("errBanner");
      if (s.error) { errEl.style.display = "block"; errEl.textContent = s.error; }
      else { errEl.style.display = "none"; }

      const alEl = document.getElementById("alertBanner");
      if (s.alerts && s.alerts.length) {
        alEl.style.display = "flex";
        document.getElementById("alertText").textContent = "ALERT: " + s.alerts.join("  •  ");
        playAlertBeep();
      } else {
        alEl.style.display = "none";
      }

      document.getElementById("footerStatus").textContent = s.status_text || "";
      document.getElementById("footerInfo").textContent = s.device_info || "";

      const scanBtn = document.getElementById("scanBtn");
      scanBtn.disabled = s.scanning;
      scanBtn.textContent = s.scanning ? "Scanning..." : "Scan BMS";

      const sel = document.getElementById("deviceSelect");
      if (s.devices && s.devices.length) {
        const prev = sel.value;
        if (sel.options.length !== s.devices.length || sel.options[0].value === "") {
          sel.innerHTML = s.devices.map(d => `<option value="${d.address}" data-name="${d.name}">${d.name} (${d.address})</option>`).join("");
          if (prev) sel.value = prev;
        }
      }

      const badge = document.getElementById("statusBadge");
      const slbl  = document.getElementById("statusLabel");
      const cbtn  = document.getElementById("connectBtn");
      if (s.status === "connected") {
        badge.classList.add("connected"); slbl.textContent = `CONNECTED (${s.protocol})`;
        cbtn.className = "btn-disconnect"; cbtn.textContent = "Disconnect"; cbtn.disabled = false;
      } else if (s.status === "connecting") {
        badge.classList.remove("connected"); slbl.textContent = "CONNECTING..."; cbtn.disabled = true;
      } else {
        badge.classList.remove("connected"); slbl.textContent = "DISCONNECTED";
        cbtn.className = "btn-connect"; cbtn.textContent = "Connect";
        cbtn.disabled = !(s.devices && s.devices.length);
      }

      const t = s.telemetry || {};
      if (t.voltage !== undefined) {
        document.getElementById("kVolt").textContent = `${t.voltage.toFixed(2)} V`;
        const curEl = document.getElementById("kCurr");
        curEl.textContent = `${t.current.toFixed(2)} A`;
        curEl.style.color = t.current > 0.05 ? "var(--green)" : (t.current < -0.05 ? "var(--amber)" : "var(--text)");
        document.getElementById("kPow").textContent = `${t.power.toFixed(1)} W`;

        if (t.soc !== undefined && t.soc !== null) {
          const soc = Math.max(0, Math.min(100, t.soc));
          document.getElementById("socVal").textContent = `${soc}%`;
          document.getElementById("socRing").style.strokeDashoffset = CIRC * (1 - soc / 100);
          const st = t.current > 0.05 ? "CHARGING" : (t.current < -0.05 ? "DISCHARGING" : "IDLE");
          const stEl = document.getElementById("socState");
          stEl.textContent = st;
          stEl.style.color = t.current > 0.05 ? "var(--green)" : (t.current < -0.05 ? "var(--amber)" : "var(--dim)");
        }

        if (t.rem_ah != null && t.nom_ah != null) {
          document.getElementById("capText").textContent = `Capacity: ${t.rem_ah.toFixed(1)} / ${t.nom_ah.toFixed(1)} Ah`;
        }
        if (t.cycles != null) {
          document.getElementById("kCyc").textContent = t.soh != null ? `${t.cycles} | ${t.soh}%` : `${t.cycles}`;
        }
        if (t.temps && t.temps.length) {
          const maxT = Math.max(...t.temps.map(x => x.value));
          document.getElementById("kTemp").textContent = `${maxT.toFixed(1)} °C`;
          document.getElementById("tempsDetail").textContent = t.temps.map(x => `${x.label}: ${x.value.toFixed(1)}°C`).join("  |  ");
        }

        const pChg = document.getElementById("pillChg");
        if (t.chg_mos != null) {
          pChg.textContent = `Charge MOS: ${t.chg_mos ? "ON" : "OFF"}`;
          pChg.className = `ctrl-pill ${t.chg_mos ? "on" : "off"}`;
          pChg.disabled = (s.protocol !== "JK" && s.protocol !== "JBD");
        }
        const pDsg = document.getElementById("pillDsg");
        if (t.dsg_mos != null) {
          pDsg.textContent = `Discharge MOS: ${t.dsg_mos ? "ON" : "OFF"}`;
          pDsg.className = `ctrl-pill ${t.dsg_mos ? "on" : "off"}`;
          pDsg.disabled = (s.protocol !== "JK" && s.protocol !== "JBD");
        }
        const pBal = document.getElementById("pillBal");
        if (t.bal_active != null) {
          pBal.textContent = `Balancer: ${t.bal_active ? "ACTIVE" : "OFF"} (${(t.bal_current || 0).toFixed(3)} A)`;
          pBal.className = `ctrl-pill ${t.bal_active ? "active" : ""}`;
          pBal.disabled = (s.protocol !== "JK");
        }

        drawChart(s.power_history);
        if (t.cells) renderCells(t.cells);
      }
    } catch (e) {}
  }

  setInterval(refresh, 700);
  refresh();
</script>
</body>
</html>
"""


def make_handler(backend: BMSBackend):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def _send(self, code: int, ctype: str, data: bytes, extra_headers=None):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/":
                self._send(200, "text/html; charset=utf-8", DASHBOARD_HTML.encode("utf-8"))
            elif self.path == "/api/state":
                self._send(200, "application/json", json.dumps(backend.get_state()).encode("utf-8"))
            elif self.path == "/api/export_csv":
                fname = f"bms_log_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
                self._send(
                    200, "text/csv; charset=utf-8", backend.export_csv_bytes(),
                    {"Content-Disposition": f'attachment; filename="{fname}"'}
                )
            else:
                self._send(404, "text/plain", b"Not Found")

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
            if self.path == "/api/scan":
                backend.scan()
            elif self.path == "/api/connect":
                backend.connect(body.get("address", ""), body.get("name", "BMS"))
            elif self.path == "/api/disconnect":
                backend.disconnect()
            elif self.path == "/api/switch":
                backend.set_switch(body.get("target", ""), bool(body.get("enable", True)))
            self._send(200, "application/json", b'{"ok":true}')

    return Handler


def open_edge_or_browser(url: str):
    for exe in [
        shutil.which("msedge"),
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        shutil.which("chrome"),
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    ]:
        if exe and os.path.exists(exe):
            subprocess.Popen([exe, f"--app={url}", "--window-size=1220,760"])
            return
    webbrowser.open(url)


if __name__ == "__main__":
    backend = BMSBackend()
    server = ThreadingHTTPServer(("127.0.0.1", 8765), make_handler(backend))
    url = "http://127.0.0.1:8765"

    if HAS_WEBVIEW:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        webview.create_window("Smart BMS Monitor", url, width=1220, height=760, min_size=(940, 650))
        webview.start()
        backend.disconnect()
        server.shutdown()
    else:
        print(f"⚡ Smart BMS Monitor running at {url} (Band karne ke liye Ctrl+C dabayein)")
        threading.Timer(0.5, open_edge_or_browser, args=(url,)).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("\n🛑 App band ho rahi hai...")
            backend.disconnect()
            server.shutdown()