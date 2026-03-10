> [!WARNING]
> This branch contains temp testing (may contain dumbs)

---
# Basic description of files:
## `stream_gen.py`

### What it simulates

| Event type | Fields |
|---|---|
| `env_sensor` | temp/humidity/pressure/light/noise, battery, firmware, alerts |
| `energy_meter` | voltage, current, kW, kWh, power factor, tariff zone |
| `gps_tracker` | lat/lon, speed, heading, fuel%, engine state, geofence events |
| `vibration` | RMS/peak G-force, frequency, bearing temp, machine health score |
| `air_quality` | PM2.5, PM10, CO₂, NO₂, O₃, VOC, AQI category |

---

### How to run

```bash
# Basic run (15 seconds, auto worker count)
python iot_stream_generator.py

# Run for 30s with sample events printed
python iot_stream_generator.py --duration 30 --sample

# Save to NDJSON file
python iot_stream_generator.py --output events.ndjson --duration 10

# Max throughput — tune workers/batch to your CPU
python iot_stream_generator.py --workers 8 --batch 1000 --duration 20
```

---

## `client.py` & `tcp_server.py`:

```bash
# Terminal 1 — start the server first
python tcp_server.py

# Terminal 2 — start the client
python tcp_client.py
```

Both show live dashboard that refreshes every second.

---

### Tuning knobs

| Goal | Command |
|---|---|
| Baseline run | `python tcp_client.py` |
| More throughput | `python tcp_client.py --threads 16 --batch 1000` |
| Longer test | `python tcp_client.py --duration 60` |
| Different server | `python tcp_client.py --host 192.168.x.x --port 9876` |
| Change port | `python tcp_server.py --port 5555` + `python tcp_client.py --port 5555` |

---

## `v2tcp_server.py`:

> [!CAUTION]
> Linux required

| Problem | v1 | v2 fix |
|---|---|---|
| **GIL contention** | 1 OS thread per connection, all fighting the GIL | Single `asyncio` event loop per process — zero thread switching |
| **Lock on every batch** | `threading.Lock` serialised all connections at the counter | Per-worker slots in shared memory, no lock ever taken on hot path |
| **Single-process ceiling** | One Python process = one CPU core max | `SO_REUSEPORT` — kernel load-balances connections across N worker processes |
| **Small socket buffers** | 4 MB | 8 MB recv buffer, 4096 backlog — absorbs traffic bursts |
| **Flush frequency** | Shared counter updated every batch | Local counter flushed every 5000 batches |

---

### Run it

```bash
# Terminal 1 — server (auto-detects CPU count)
python tcp_server_v2.py

# Terminal 2 — client (same as before)
python tcp_client.py --threads 32 --batch 1000

# Optional: install uvloop for 2-3x faster asyncio on Linux/macOS
pip install uvloop
```

### Tuning the worker count

```bash
# More workers = more CPU cores handling connections
python tcp_server_v2.py --workers 4   # good starting point
python tcp_server_v2.py --workers 8   # for 32+ client threads
```
