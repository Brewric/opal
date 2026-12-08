"""The ``opal`` command: connect a robot or a dataset to Brewric.

    export BREWRIC_URL=https://app.brewric.com
    export BREWRIC_TOKEN=brw_...            # a pipeline's ingest token (Pipelines > Create pipeline)

    opal check                              # the URL and token work
    opal import-lerobot DATASET             # a LeRobot dataset folder or Hugging Face id
    opal watch-lerobot DATASET              # keep uploading episodes as they are recorded
    opal upload FILE.mcap                   # any MCAP recording
    opal forward --file RUN.mcap            # stream an MCAP file while it is written (rosbag2)
"""

from __future__ import annotations

import argparse
import os
import socket
import sys
import time

from . import __version__
from .client import BrewricError, Client


def _client(a: argparse.Namespace) -> Client:
    c = Client(a.url, token=a.token)
    if not c.token and not getattr(a, "out", None):
        sys.exit("opal: no token: export BREWRIC_TOKEN=brw_... (Pipelines > Create pipeline in Brewric shows one)")
    return c


def cmd_check(a: argparse.Namespace) -> int:
    c = _client(a)
    robot = a.robot or socket.gethostname()
    try:
        c.send_events([{"name": "opal.check", "t_ns": time.time_ns(), "severity": "info", "message": f"opal {__version__} on {socket.gethostname()}",
                        "resource": {"robot.id": robot}, "attributes": {"opal.version": __version__}}])
    except BrewricError as e:
        print(f"opal: {c.url} refused the token: {e}", file=sys.stderr)
        return 1
    except OSError as e:
        print(f"opal: can't reach {c.url}: {e}", file=sys.stderr)
        return 1
    print(f"ok: {c.url} accepted an event from {robot}")
    return 0


def cmd_upload(a: argparse.Namespace) -> int:
    c = _client(a)
    for path in a.files:
        rid = a.id or f"{a.site}/{a.robot or 'robot'}/{os.path.basename(path)[:-5] if path.endswith('.mcap') else os.path.basename(path)}"
        r = c.upload(path, rid)
        print(f"{path} -> {rid}: {r.get('messages', 0):,} messages indexed")
    return 0


def cmd_forward(a: argparse.Namespace) -> int:
    from .forwarder import forward

    session = a.session or f"{a.site}/{a.robot or socket.gethostname()}/{os.path.basename(a.file)[:-5] if a.file.endswith('.mcap') else os.path.basename(a.file)}"
    n = forward(a.file, session, _client(a), a.interval, a.idle_exit)
    print(f"forwarded {n} bytes of {a.file} as {session}", file=sys.stderr)
    return 0


def _options(a: argparse.Namespace):
    from .lerobot import Options, load_outcomes

    return Options(robot=a.robot, robot_type=a.robot_type, site=a.site, fleet=a.fleet, model_version=a.model_version, span_name=a.span_name,
                   camera_fps=a.camera_fps, max_width=a.max_width or None, jpeg_quality=a.jpeg_quality, video=not a.no_video,
                   outcomes=load_outcomes(a.outcomes, a.failed, a.failure_class))


def cmd_import_lerobot(a: argparse.Namespace) -> int:
    from .lerobot import Dataset, import_dataset, parse_episodes, parse_start, resolve

    root, name = resolve(a.dataset, a.revision, not a.no_video)
    ds = Dataset(root, name)
    client = None if a.out else _client(a)
    done = import_dataset(ds, client, _options(a), parse_episodes(a.episodes) or None, parse_start(a.start), a.out)
    failed = sum(1 for d in done if d["status"] == "failed")
    print(f"{len(done)} episodes of {ds.name} ({ds.version}, {ds.robot_type}, {ds.fps:g} fps)" + (f", {failed} failed" if failed else "")
          + (f" written to {a.out}" if a.out else f" sent to {client.url if client else ''}"))
    return 0 if done else 1


def cmd_watch_lerobot(a: argparse.Namespace) -> int:
    from .lerobot import watch

    try:
        watch(a.dataset, _client(a), _options(a), a.every, a.once)
    except KeyboardInterrupt:
        pass
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="opal", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--version", action="version", version=f"opal {__version__}")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--url", default=os.environ.get("BREWRIC_URL"), help="Brewric's address (or $BREWRIC_URL; default http://localhost:7070)")
    common.add_argument("--token", default=os.environ.get("BREWRIC_TOKEN"), help="a pipeline's ingest token (or $BREWRIC_TOKEN)")
    common.add_argument("--robot", help="robot id (default: from the data, or this machine's name)")
    common.add_argument("--site", default="lab", help="site id (default lab)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("check", parents=[common], help="send one event to check the URL and token")
    p.set_defaults(fn=cmd_check)

    p = sub.add_parser("upload", parents=[common], help="upload MCAP recordings")
    p.add_argument("files", nargs="+")
    p.add_argument("--id", help="recording id (site/robot/run); default <site>/<robot>/<file name>")
    p.set_defaults(fn=cmd_upload)

    p = sub.add_parser("forward", parents=[common], help="stream an MCAP file while it is being written (rosbag2 -s mcap)")
    p.add_argument("--file", required=True)
    p.add_argument("--session", help="recording id (site/robot/run); default <site>/<robot>/<file name>")
    p.add_argument("--interval", type=float, default=0.1, help="seconds between reads (0.1)")
    p.add_argument("--idle-exit", type=float, default=None, help="stop after this many idle seconds")
    p.set_defaults(fn=cmd_forward)

    lr = argparse.ArgumentParser(add_help=False)
    lr.add_argument("dataset", help="a LeRobot dataset folder (or, for import, a Hugging Face dataset id)")
    lr.add_argument("--robot-type", help="robot type (default: the dataset's robot_type)")
    lr.add_argument("--fleet", help="fleet name")
    lr.add_argument("--model-version", help="the policy or checkpoint that ran, e.g. smolvla-ft@07 (on every episode)")
    lr.add_argument("--outcomes", help="CSV: episode_index,status,failure_class[,intervention,...]")
    lr.add_argument("--failed", help="episodes that failed, e.g. 3,7,10-12")
    lr.add_argument("--failure-class", default="task.failed", help="failure class for --failed (task.failed)")
    lr.add_argument("--span-name", default="episode", help="name of each episode's span (episode)")
    lr.add_argument("--camera-fps", type=float, default=10.0, help="camera frames per second to keep (10)")
    lr.add_argument("--max-width", type=int, default=640, help="scale camera frames down to this width (640; 0 keeps them)")
    lr.add_argument("--jpeg-quality", type=int, default=80)
    lr.add_argument("--no-video", action="store_true", help="joints and spans only, no camera frames")

    p = sub.add_parser("import-lerobot", parents=[common, lr], help="upload a LeRobot dataset, one recording per episode")
    p.add_argument("--episodes", help="which episodes, e.g. 0-9,15 (default all)")
    p.add_argument("--start", help="when the first episode started (ISO 8601; default: the last one ends now)")
    p.add_argument("--revision", help="Hugging Face revision")
    p.add_argument("--out", help="write the MCAP files here instead of uploading")
    p.set_defaults(fn=cmd_import_lerobot)

    p = sub.add_parser("watch-lerobot", parents=[common, lr], help="upload a dataset's new episodes as they are saved")
    p.add_argument("--every", type=float, default=5.0, help="seconds between looks (5)")
    p.add_argument("--once", action="store_true", help="look once and exit")
    p.set_defaults(fn=cmd_watch_lerobot)

    a = ap.parse_args(argv)
    try:
        return a.fn(a)
    except BrewricError as e:
        print(f"opal: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
