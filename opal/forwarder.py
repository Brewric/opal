"""Edge forwarder: stream an MCAP file *while it is being written* (e.g. by rosbag2) to Brewric.

    ros2 bag record -s mcap -a -o /bags/run-0042          # unchanged robot software
    python -m opal.forwarder --file /bags/run-0042/run-0042_0.mcap \\
        --session site-01/amr-0007/run-0042 --url http://brewric:7070

The forwarder sends every newly appended byte range as-is (no parsing, no re-encoding);
brewricd reassembles records that span fragments, indexes them on arrival and keeps a
byte-identical copy of the recording. Robot-side cost: a file read and an HTTP POST every
`--interval` seconds.
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from .client import Client


def forward(path: str, session: str, client: Client, interval: float = 0.1, idle_exit: float | None = None) -> int:
    sent = 0
    idle = 0.0
    while not os.path.exists(path):
        time.sleep(interval)
    with open(path, "rb") as f:
        while True:
            chunk = f.read(8 << 20)
            if chunk:
                client.stream(session, chunk)
                sent += len(chunk)
                idle = 0.0
                if chunk.endswith(b"\x89MCAP0\r\n") and len(chunk) >= 8:
                    # trailing magic: the writer closed the file
                    return sent
                continue
            time.sleep(interval)
            idle += interval
            if idle_exit is not None and idle >= idle_exit:
                return sent


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file", required=True, help="MCAP file being written (rosbag2 -s mcap)")
    ap.add_argument("--session", required=True, help="recording id: site/robot/run")
    ap.add_argument("--url", default="http://localhost:7070")
    ap.add_argument("--token", default=os.environ.get("BREWRIC_TOKEN"), help="pipeline ingest token (or BREWRIC_TOKEN)")
    ap.add_argument("--interval", type=float, default=0.1, help="poll interval (s)")
    ap.add_argument("--idle-exit", type=float, default=None, help="stop after this many idle seconds")
    a = ap.parse_args()
    n = forward(a.file, a.session, Client(a.url, token=a.token), a.interval, a.idle_exit)
    print(f"forwarded {n} bytes of {a.file} as {a.session}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
