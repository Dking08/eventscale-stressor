"""
TCP Stream Server — Benchmark Mode
===================================
Accepts batched IoT events over raw TCP.
Wire format (per batch):
  [4-byte LE uint32 = payload length][payload = newline-delimited JSON events]

Measures and displays events/sec in real time.
"""

import socket
import struct
import threading
import time
import argparse
import sys
import os
from collections import deque

# ── ANSI colours ──────────────────────────────────────────────────────────
GRN  = "\033[92m"
YLW  = "\033[93m"
RED  = "\033[31m"
CYN  = "\033[96m"
BOLD = "\033[1m"
RST  = "\033[0m"

# ── Shared counters (GIL makes int reads/writes atomic enough here) ───────
class Stats:
    def __init__(self):
        self.total_events   = 0
        self.total_bytes    = 0
        self.total_batches  = 0
        self.active_conns   = 0
        self.peak_eps       = 0.0
        self._lock          = threading.Lock()

    def add(self, events: int, nbytes: int, batches: int = 1):
        with self._lock:
            self.total_events  += events
            self.total_bytes   += nbytes
            self.total_batches += batches

    def connect(self):
        with self._lock:
            self.active_conns += 1

    def disconnect(self):
        with self._lock:
            self.active_conns -= 1


STATS = Stats()


# ═══════════════════════════════════════════════════════════════════════════
#  CONNECTION HANDLER
# ═══════════════════════════════════════════════════════════════════════════

HEADER = struct.Struct("<I")   # 4-byte little-endian uint32


def recvall(sock: socket.socket, n: int) -> bytes | None:
    """Read exactly n bytes or return None on disconnect."""
    buf = bytearray(n)
    view = memoryview(buf)
    received = 0
    while received < n:
        chunk = sock.recv_into(view[received:], n - received)
        if not chunk:
            return None
        received += chunk
    return bytes(buf)


def handle_client(conn: socket.socket, addr):
    STATS.connect()
    try:
        while True:
            # ── read 4-byte length header ──────────────────────────────
            raw_hdr = recvall(conn, 4)
            if raw_hdr is None:
                break
            (payload_len,) = HEADER.unpack(raw_hdr)
            if payload_len == 0:
                break

            # ── read payload ───────────────────────────────────────────
            payload = recvall(conn, payload_len)
            if payload is None:
                break

            # ── count newlines = event count ───────────────────────────
            n_events = payload.count(b"\n")
            STATS.add(n_events, 4 + payload_len)

    except (ConnectionResetError, BrokenPipeError, OSError):
        pass
    finally:
        conn.close()
        STATS.disconnect()


# ═══════════════════════════════════════════════════════════════════════════
#  STATS DISPLAY THREAD
# ═══════════════════════════════════════════════════════════════════════════

def stats_loop(interval: float = 1.0):
    last_events = 0
    last_bytes  = 0
    last_time   = time.perf_counter()
    history: deque[float] = deque(maxlen=10)   # rolling 10s avg

    # clear screen + header
    print(f"\033[2J\033[H", end="")
    print(f"{BOLD}{CYN}{'═'*62}{RST}")
    print(f"{BOLD}{CYN}  TCP IoT Stream Server — Live Benchmark{RST}")
    print(f"{BOLD}{CYN}{'═'*62}{RST}\n")

    while True:
        time.sleep(interval)
        now          = time.perf_counter()
        dt           = now - last_time
        cur_events   = STATS.total_events
        cur_bytes    = STATS.total_bytes

        eps   = (cur_events - last_events) / dt
        bps   = (cur_bytes  - last_bytes)  / dt
        history.append(eps)
        avg10 = sum(history) / len(history)
        if eps > STATS.peak_eps:
            STATS.peak_eps = eps

        last_events = cur_events
        last_bytes  = cur_bytes
        last_time   = now

        # colour threshold
        colour = GRN if eps >= 20_000 else YLW if eps >= 10_000 else RED
        bar_w  = 44
        filled = int(min(eps / 1_000, bar_w))
        bar    = "█" * filled + "░" * (bar_w - filled)

        # move cursor to line 5 and redraw (no flicker)
        print(f"\033[5;0H", end="")
        print(f"  Connections  : {BOLD}{STATS.active_conns}{RST}")
        print(f"  {colour}[{bar}]{RST}")
        print(f"  Current      : {colour}{BOLD}{eps:>12,.0f}{RST} ev/s")
        print(f"  10s avg      : {avg10:>12,.0f} ev/s")
        print(f"  Peak         : {BOLD}{STATS.peak_eps:>12,.0f}{RST} ev/s")
        print(f"  Throughput   : {bps/1_048_576:>12.2f} MB/s")
        print(f"  Total events : {STATS.total_events:>12,}")
        print(f"  Total data   : {STATS.total_bytes/1_048_576:>12.2f} MB")
        print(f"  {'─'*54}")
        status = f"{GRN}● TARGET MET ✔{RST}" if eps >= 20_000 else f"{YLW}○ warming up…{RST}"
        #print(f"  {status}")
        print(f"\033[0K", end="", flush=True)


# ═══════════════════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="TCP IoT Stream Server (benchmark mode)")
    parser.add_argument("--host",     default="127.0.0.1", help="Bind address (default: 127.0.0.1)")
    parser.add_argument("--port",     type=int, default=9876, help="Port (default: 9876)")
    parser.add_argument("--backlog",  type=int, default=128,  help="Socket backlog")
    parser.add_argument("--interval", type=float, default=1.0, help="Stats refresh interval (s)")
    args = parser.parse_args()

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 22)   # 4 MB recv buffer
    server.bind((args.host, args.port))
    server.listen(args.backlog)

    print(f"  Listening on {args.host}:{args.port}  (Ctrl+C to stop)")

    # stats thread
    t = threading.Thread(target=stats_loop, args=(args.interval,), daemon=True)
    t.start()

    try:
        while True:
            conn, addr = server.accept()
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 22)
            ct = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
            ct.start()
    except KeyboardInterrupt:
        print(f"\n\n{BOLD}Server stopped.{RST}")
        print(f"  Final total : {STATS.total_events:,} events  |  "
              f"{STATS.total_bytes/1_048_576:.1f} MB received\n")
    finally:
        server.close()


if __name__ == "__main__":
    main()
