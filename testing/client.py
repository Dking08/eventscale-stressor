"""
TCP Stream Client — IoT Event Sender
======================================
Generates IoT events (reuses generator from iot_stream_generator.py logic)
and streams them to the TCP server in length-prefixed batches.

Wire format (per batch):
  [4-byte LE uint32 = payload length][payload = newline-delimited JSON events]

Strategy for maximum throughput:
  - Multiple sender threads, each with its own persistent TCP connection
  - Events generated in-thread (no inter-process queue overhead)
  - Large send buffer + TCP_NODELAY disabled for batching
  - orjson used if available
"""

import os
import sys
import time
import json
import random
import socket
import struct
import signal
import argparse
import itertools
import threading
from datetime import datetime, timezone
from collections import deque

# ── optional fast JSON ────────────────────────────────────────────────────
try:
    import orjson as _ojson
    def _dumps(obj) -> bytes:
        return _ojson.dumps(obj)
except ImportError:
    _ojson = None
    def _dumps(obj) -> bytes:
        return json.dumps(obj, separators=(',', ':')).encode()

# ── ANSI ──────────────────────────────────────────────────────────────────
GRN  = "\033[92m"
YLW  = "\033[93m"
RED  = "\033[31m"
CYN  = "\033[96m"
BOLD = "\033[1m"
RST  = "\033[0m"

HEADER = struct.Struct("<I")   # 4-byte little-endian uint32

# ═══════════════════════════════════════════════════════════════════════════
#  EVENT GENERATORS  (same as iot_stream_generator.py)
# ═══════════════════════════════════════════════════════════════════════════

LOCATIONS    = ["factory_floor_a","factory_floor_b","warehouse_1","warehouse_2",
                "office_north","office_south","parking_lot","rooftop",
                "server_room","lobby","loading_dock","data_center",
                "street_sensor_1","street_sensor_2","bridge_monitor"]
DEV_STATUS   = ["online","online","online","online","degraded","warning"]
ALERT_LEVELS = [None,None,None,None,None,"info","warning","critical"]
VEHICLE_IDS  = [f"VH-{i:04d}" for i in range(1, 201)]
MACHINE_IDS  = [f"MCH-{i:03d}" for i in range(1, 51)]
METER_IDS    = [f"MTR-{i:04d}" for i in range(1, 301)]
SENSOR_IDS   = [f"SNS-{i:05d}" for i in range(1, 1001)]

def _ts():
    return datetime.now(timezone.utc).isoformat()

def gen_env_sensor(rng):
    stype = rng.choice(["temperature","humidity","pressure","light_level","noise_level"])
    vals  = {"temperature":round(rng.uniform(-10,55),2),"humidity":round(rng.uniform(20,95),2),
             "pressure":round(rng.uniform(950,1060),2),"light_level":round(rng.uniform(0,2000),1),
             "noise_level":round(rng.uniform(30,110),1)}
    units = {"temperature":"°C","humidity":"%RH","pressure":"hPa","light_level":"lux","noise_level":"dB"}
    return {"event_type":"env_sensor","sensor_id":rng.choice(SENSOR_IDS),"sensor_type":stype,
            "location":rng.choice(LOCATIONS),"value":vals[stype],"unit":units[stype],
            "status":rng.choice(DEV_STATUS),"alert":rng.choice(ALERT_LEVELS),
            "battery_pct":rng.randint(5,100),"ts":_ts()}

def gen_energy_meter(rng):
    return {"event_type":"energy_meter","meter_id":rng.choice(METER_IDS),
            "location":rng.choice(LOCATIONS),"voltage_v":round(rng.uniform(218,242),2),
            "current_a":round(rng.uniform(0.1,63),3),"power_kw":round(rng.uniform(0.05,15),3),
            "energy_kwh":round(rng.uniform(0,9999),2),"power_factor":round(rng.uniform(0.75,1),3),
            "tariff_zone":rng.choice(["peak","off-peak","shoulder"]),
            "alert":rng.choice(ALERT_LEVELS),"ts":_ts()}

def gen_gps_tracker(rng):
    return {"event_type":"gps_tracker","vehicle_id":rng.choice(VEHICLE_IDS),
            "lat":round(19.076+rng.uniform(-0.15,0.15),6),
            "lon":round(72.877+rng.uniform(-0.15,0.15),6),
            "speed_kmh":round(rng.uniform(0,120),1),"heading_deg":rng.randint(0,359),
            "engine":rng.choice(["on","on","on","off"]),"fuel_pct":rng.randint(5,100),
            "event_tag":rng.choice([None,None,None,"harsh_brake","speeding","geofence_exit"]),
            "ts":_ts()}

def gen_vibration(rng):
    rms = round(rng.uniform(0.01,15),4)
    return {"event_type":"vibration","machine_id":rng.choice(MACHINE_IDS),
            "location":rng.choice(["factory_floor_a","factory_floor_b"]),
            "rms_g":rms,"peak_g":round(rms*rng.uniform(1.2,3.5),4),
            "freq_hz":round(rng.uniform(1,1000),2),"rpm":rng.randint(100,3600),
            "health_score":rng.randint(0,100),
            "alert":"critical" if rms>12 else "warning" if rms>8 else None,"ts":_ts()}

def gen_air_quality(rng):
    pm25 = round(rng.uniform(2,350),2)
    aqi  = min(500,int(pm25*4))
    return {"event_type":"air_quality","station_id":rng.choice(SENSOR_IDS),
            "location":rng.choice(LOCATIONS),"pm2_5":pm25,
            "pm10":round(rng.uniform(5,500),2),"co2_ppm":round(rng.uniform(400,5000),1),
            "aqi":aqi,"ts":_ts()}

_GEN_FNS = [gen_env_sensor, gen_energy_meter, gen_gps_tracker, gen_vibration, gen_air_quality]


# ═══════════════════════════════════════════════════════════════════════════
#  SHARED STATS
# ═══════════════════════════════════════════════════════════════════════════

class Stats:
    def __init__(self):
        self.sent_events  = 0
        self.sent_bytes   = 0
        self.errors       = 0
        self.peak_eps     = 0.0
        self._lock        = threading.Lock()

    def add(self, events: int, nbytes: int):
        with self._lock:
            self.sent_events += events
            self.sent_bytes  += nbytes

    def err(self):
        with self._lock:
            self.errors += 1

STATS = Stats()
_STOP = threading.Event()


# ═══════════════════════════════════════════════════════════════════════════
#  SENDER THREAD
# ═══════════════════════════════════════════════════════════════════════════

def sender_thread(host: str, port: int, batch_size: int, thread_id: int):
    rng      = random.Random(thread_id * 7919 + os.getpid())
    gen_cycle = itertools.cycle(_GEN_FNS)

    while not _STOP.is_set():
        # ── (re)connect ────────────────────────────────────────────────
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 0)  # allow Nagle for batching
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 22)  # 4 MB send buffer
            sock.settimeout(5.0)
            sock.connect((host, port))
        except OSError as e:
            STATS.err()
            time.sleep(0.5)
            continue

        try:
            while not _STOP.is_set():
                # ── build batch ────────────────────────────────────────
                lines = []
                for _ in range(batch_size):
                    fn = next(gen_cycle)
                    lines.append(_dumps(fn(rng)))

                payload = b"\n".join(lines) + b"\n"
                header  = HEADER.pack(len(payload))
                frame   = header + payload

                # ── send ───────────────────────────────────────────────
                sock.sendall(frame)
                STATS.add(batch_size, len(frame))

        except (BrokenPipeError, ConnectionResetError, OSError):
            STATS.err()
        finally:
            try:
                sock.close()
            except Exception:
                pass


# ═══════════════════════════════════════════════════════════════════════════
#  STATS DISPLAY
# ═══════════════════════════════════════════════════════════════════════════

def stats_loop(interval: float, n_threads: int, host: str, port: int):
    last_events = 0
    last_bytes  = 0
    last_time   = time.perf_counter()
    history: deque[float] = deque(maxlen=10)

    print(f"\033[2J\033[H", end="")
    print(f"{BOLD}{CYN}{'═'*62}{RST}")
    print(f"{BOLD}{CYN}  TCP IoT Stream Client  →  {host}:{port}{RST}")
    print(f"{BOLD}{CYN}  Sender threads: {n_threads}{RST}")
    print(f"{BOLD}{CYN}{'═'*62}{RST}\n")

    while not _STOP.is_set():
        time.sleep(interval)
        now         = time.perf_counter()
        dt          = now - last_time
        cur_events  = STATS.sent_events
        cur_bytes   = STATS.sent_bytes

        eps  = (cur_events - last_events) / dt
        bps  = (cur_bytes  - last_bytes)  / dt
        history.append(eps)
        avg10 = sum(history) / len(history)
        if eps > STATS.peak_eps:
            STATS.peak_eps = eps

        last_events = cur_events
        last_bytes  = cur_bytes
        last_time   = now

        colour = GRN if eps >= 20_000 else YLW if eps >= 10_000 else RED
        bar_w  = 44
        filled = int(min(eps / 1_000, bar_w))
        bar    = "█" * filled + "░" * (bar_w - filled)

        print(f"\033[6;0H", end="")
        print(f"  Errors       : {RED}{STATS.errors}{RST}                       ")
        print(f"  {colour}[{bar}]{RST}")
        print(f"  Current      : {colour}{BOLD}{eps:>12,.0f}{RST} ev/s  (sent)")
        print(f"  10s avg      : {avg10:>12,.0f} ev/s")
        print(f"  Peak         : {BOLD}{STATS.peak_eps:>12,.0f}{RST} ev/s")
        print(f"  Throughput   : {bps/1_048_576:>12.2f} MB/s")
        print(f"  Total sent   : {STATS.sent_events:>12,} events")
        print(f"  Total data   : {STATS.sent_bytes/1_048_576:>12.2f} MB")
        print(f"  {'─'*54}")
        status = f"{GRN}● TARGET MET ✔{RST}" if eps >= 20_000 else f"{YLW}○ warming up…{RST}"
        #print(f"  {status}                    ", flush=True)


# ═══════════════════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="TCP IoT Stream Client")
    parser.add_argument("--host",     default="127.0.0.1", help="Server host (default: 127.0.0.1)")
    parser.add_argument("--port",     type=int, default=9876,  help="Server port (default: 9876)")
    parser.add_argument("--threads",  type=int, default=8,     help="Sender threads (default: 8)")
    parser.add_argument("--batch",    type=int, default=500,   help="Events per TCP frame (default: 500)")
    parser.add_argument("--duration", type=float, default=30.0,help="Run duration in seconds (default: 30)")
    parser.add_argument("--interval", type=float, default=1.0, help="Stats refresh interval (default: 1.0)")
    args = parser.parse_args()

    threads = []
    for tid in range(args.threads):
        t = threading.Thread(
            target=sender_thread,
            args=(args.host, args.port, args.batch, tid),
            daemon=True,
        )
        t.start()
        threads.append(t)

    # stats display thread
    st = threading.Thread(
        target=stats_loop,
        args=(args.interval, args.threads, args.host, args.port),
        daemon=True,
    )
    st.start()

    def _sigint(sig, frame):
        _STOP.set()

    signal.signal(signal.SIGINT, _sigint)

    deadline = time.perf_counter() + args.duration
    while time.perf_counter() < deadline and not _STOP.is_set():
        time.sleep(0.2)

    _STOP.set()
    time.sleep(0.5)   # let stats thread print one last update

    elapsed = args.duration
    avg     = STATS.sent_events / elapsed if elapsed > 0 else 0
    print(f"\n\n{BOLD}Done.{RST}")
    print(f"  Sent           : {STATS.sent_events:,} events in {elapsed:.1f}s")
    print(f"  Average        : {avg:,.0f} ev/s")
    print(f"  Peak           : {STATS.peak_eps:,.0f} ev/s")
    print(f"  Data sent      : {STATS.sent_bytes/1_048_576:.1f} MB")
    print(f"  Errors         : {STATS.errors}\n")
    #if avg >= 20_000:
    #    print(f"  {GRN}{BOLD}✔ 20,000+ ev/s target achieved over TCP!{RST}\n")
    #else:
        #print(f"  {YLW}Tip: try --threads 16 --batch 1000{RST}\n")


if __name__ == "__main__":
    main()
