"""
TCP Stream Server v2 — High-Performance Async Edition
=======================================================
Bottleneck fixes vs v1:
  ✗ v1: one OS thread per connection  → GIL contention + context-switch overhead
  ✗ v1: threading.Lock on every batch → serialises ALL connections at the counter
  ✗ v1: small socket buffers          → kernel stalls under burst traffic

  ✓ v2: asyncio event loop            → single thread, zero GIL contention
  ✓ v2: per-loop local counters       → flushed to shared atomics every second
  ✓ v2: multiple worker processes     → true parallelism across CPU cores
  ✓ v2: SO_REUSEPORT                  → each worker binds the same port (kernel load-balances)
  ✓ v2: 8 MB kernel socket buffers    → absorbs traffic bursts without backpressure

Wire format (unchanged — compatible with tcp_client.py):
  [4-byte LE uint32 = payload length][payload = newline-delimited JSON events]
"""

import os
import sys
import time
import struct
import signal
import asyncio
import argparse
import ctypes
import multiprocessing as mp
from collections import deque

# ── ANSI ──────────────────────────────────────────────────────────────────
GRN  = "\033[92m"
YLW  = "\033[93m"
RED  = "\033[31m"
CYN  = "\033[96m"
MAG  = "\033[95m"
BOLD = "\033[1m"
RST  = "\033[0m"

HEADER_STRUCT = struct.Struct("<I")
HEADER_SIZE   = 4


# ═══════════════════════════════════════════════════════════════════════════
#  SHARED MEMORY COUNTERS  (multiprocessing-safe, no GIL needed)
# ═══════════════════════════════════════════════════════════════════════════

class SharedCounters:
    """Lock-free read of per-worker atomic counters stored in shared memory."""
    def __init__(self, n_workers: int):
        self.n = n_workers
        # Each worker writes only to its own slot → no contention
        self.events  = mp.Array(ctypes.c_uint64, n_workers, lock=False)
        self.nbytes  = mp.Array(ctypes.c_uint64, n_workers, lock=False)
        self.conns   = mp.Array(ctypes.c_int32,  n_workers, lock=False)

    def total_events(self) -> int:
        return sum(self.events)

    def total_bytes(self) -> int:
        return sum(self.nbytes)

    def total_conns(self) -> int:
        return sum(self.conns)


# ═══════════════════════════════════════════════════════════════════════════
#  ASYNC WORKER  (runs in its own process, owns one event loop)
# ═══════════════════════════════════════════════════════════════════════════

async def handle_client(reader: asyncio.StreamReader,
                        writer: asyncio.StreamWriter,
                        slot_events,   # shared array slot (c_uint64 pointer)
                        slot_bytes,
                        slot_conns):
    slot_conns.value += 1
    local_events = 0
    local_bytes  = 0
    flush_every  = 5_000   # flush local counter to shared memory every N batches

    try:
        batch_n = 0
        while True:
            # ── read 4-byte header ─────────────────────────────────────
            raw_hdr = await reader.readexactly(HEADER_SIZE)
            (payload_len,) = HEADER_STRUCT.unpack(raw_hdr)
            if payload_len == 0:
                break

            # ── read payload ───────────────────────────────────────────
            payload = await reader.readexactly(payload_len)

            # ── count events (newlines) ────────────────────────────────
            n = payload.count(b"\n")
            local_events += n
            local_bytes  += HEADER_SIZE + payload_len
            batch_n      += 1

            # flush to shared memory periodically (not every batch)
            if batch_n >= flush_every:
                slot_events.value += local_events
                slot_bytes.value  += local_bytes
                local_events = 0
                local_bytes  = 0
                batch_n      = 0

    except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
        pass
    except Exception as e:
        pass
    finally:
        # flush remaining
        slot_events.value += local_events
        slot_bytes.value  += local_bytes
        slot_conns.value  -= 1
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def run_worker(host: str, port: int, worker_id: int, shared: SharedCounters):
    # Per-worker counter proxies (avoid repeated array indexing in hot path)
    slot_events = shared.events
    slot_bytes  = shared.nbytes
    slot_conns  = shared.conns

    # Wrap shared array elements in a simple mutable box for the coroutine
    class Slot:
        __slots__ = ("arr", "idx")
        def __init__(self, arr, idx):
            self.arr = arr
            self.idx = idx
        @property
        def value(self):
            return self.arr[self.idx]
        @value.setter
        def value(self, v):
            self.arr[self.idx] = v

    se = Slot(shared.events, worker_id)
    sb = Slot(shared.nbytes, worker_id)
    sc = Slot(shared.conns,  worker_id)

    async def _client_cb(reader, writer):
        await handle_client(reader, writer, se, sb, sc)

    server = await asyncio.start_server(
        _client_cb,
        host, port,
        reuse_address=True,
        reuse_port=True,          # SO_REUSEPORT: kernel balances across workers
        backlog=4096,
        limit=1 << 23,            # 8 MB asyncio read buffer per connection
    )

    # Bump socket buffers on all listening sockets
    for sock in server.sockets:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 23)  # 8 MB

    async with server:
        await server.serve_forever()


def worker_main(host: str, port: int, worker_id: int, shared: SharedCounters):
    """Entry point for each worker process."""
    import socket   # import here so it's available after fork/spawn

    # Ignore SIGINT in workers — parent handles it
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    #if sys.platform != "win32":
    #    import uvloop   # type: ignore
    #    uvloop.install()   # 2-3× faster event loop on Linux/macOS
    #except ImportError:
    #    pass   # stdlib asyncio is fine

    asyncio.run(run_worker(host, port, worker_id, shared))


# ═══════════════════════════════════════════════════════════════════════════
#  STATS DISPLAY  (runs in the parent process)
# ═══════════════════════════════════════════════════════════════════════════

def stats_display(shared: SharedCounters, n_workers: int, host: str, port: int, interval: float):
    last_events = 0
    last_bytes  = 0
    last_time   = time.perf_counter()
    peak_eps    = 0.0
    history: deque[float] = deque(maxlen=10)

    print(f"\033[2J\033[H", end="")
    print(f"{BOLD}{CYN}{'═'*64}{RST}")
    print(f"{BOLD}{CYN}  TCP IoT Server v2  —  Async + SO_REUSEPORT  |  {host}:{port}{RST}")
    print(f"{BOLD}{CYN}  Workers : {n_workers}   (one async event loop each){RST}")
    print(f"{BOLD}{CYN}{'═'*64}{RST}\n")
    print()   # line 6 = stats start

    while True:
        time.sleep(interval)
        now         = time.perf_counter()
        dt          = now - last_time
        cur_events  = shared.total_events()
        cur_bytes   = shared.total_bytes()
        cur_conns   = shared.total_conns()

        eps   = (cur_events - last_events) / dt
        bps   = (cur_bytes  - last_bytes)  / dt
        history.append(eps)
        avg10 = sum(history) / len(history)
        if eps > peak_eps:
            peak_eps = eps

        last_events = cur_events
        last_bytes  = cur_bytes
        last_time   = now

        colour = GRN if eps >= 20_000 else YLW if eps >= 10_000 else RED
        bar_w  = 44
        # scale: each block = 10k ev/s
        filled = int(min(eps / 10_000, bar_w))
        bar    = "█" * filled + "░" * (bar_w - filled)

        # per-worker breakdown
        worker_lines = []
        for i in range(n_workers):
            worker_lines.append(
                f"    Worker-{i}  events: {shared.events[i]:>12,}  "
                f"conns: {shared.conns[i]:>3}"
            )

        print(f"\033[6;0H", end="")
        print(f"  Active conns : {BOLD}{cur_conns}{RST}                        ")
        print(f"  {colour}[{bar}]{RST}  (each █ = 10k ev/s)")
        print(f"  Current      : {colour}{BOLD}{eps:>12,.0f}{RST} ev/s   received")
        print(f"  10s avg      : {avg10:>12,.0f} ev/s")
        print(f"  Peak         : {BOLD}{peak_eps:>12,.0f}{RST} ev/s")
        print(f"  Throughput   : {bps/1_048_576:>12.2f} MB/s")
        print(f"  Total events : {cur_events:>12,}")
        print(f"  Total data   : {cur_bytes/1_048_576:>12.2f} MB")
        print(f"  {'─'*56}")
        for wl in worker_lines:
            print(f"{MAG}{wl}{RST}          ")
        print(f"  {'─'*56}")
        status = f"{GRN}{BOLD}● TARGET MET ✔{RST}" if eps >= 20_000 else f"{YLW}○ warming up…{RST}"
        print(f"  {status}                    ", flush=True)


# ═══════════════════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════════════════

import socket   # needed for SO_RCVBUF check at top level

def main():
    parser = argparse.ArgumentParser(description="TCP IoT Stream Server v2 (async + multi-worker)")
    parser.add_argument("--host",     default="127.0.0.1")
    parser.add_argument("--port",     type=int,   default=9876)
    parser.add_argument("--workers",  type=int,   default=max(2, os.cpu_count() // 2),
                        help="Async worker processes (default: CPU/2)")
    parser.add_argument("--interval", type=float, default=1.0,
                        help="Stats refresh interval in seconds (default: 1.0)")
    args = parser.parse_args()

    # Check SO_REUSEPORT availability
    has_reuseport = hasattr(socket, "SO_REUSEPORT")
    if not has_reuseport:
        print(f"{YLW}Warning: SO_REUSEPORT not available on this OS. "
              f"Using 1 worker.{RST}")
        args.workers = 1

    print(f"Starting {args.workers} async worker(s) on {args.host}:{args.port}…")
    if not has_reuseport and args.workers > 1:
        args.workers = 1

    shared = SharedCounters(args.workers)
    ctx    = mp.get_context("fork" if sys.platform != "win32" else "spawn")

    workers = []
    for wid in range(args.workers):
        p = ctx.Process(
            target=worker_main,
            args=(args.host, args.port, wid, shared),
            daemon=True,
        )
        p.start()
        workers.append(p)

    def _shutdown(sig, frame):
        print(f"\n\n{BOLD}Shutting down…{RST}")
        for p in workers:
            p.terminate()
        total_ev = shared.total_events()
        total_mb = shared.total_bytes() / 1_048_576
        print(f"  Final total : {total_ev:,} events  |  {total_mb:.1f} MB received\n")
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)

    # Stats loop in main process (no asyncio needed)
    stats_display(shared, args.workers, args.host, args.port, args.interval)


if __name__ == "__main__":
    mp.freeze_support()
    main()
