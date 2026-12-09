"""LeRobot datasets into Brewric: each episode becomes one MCAP recording, uploaded and indexed.

    opal import-lerobot ~/datasets/pick_cup --robot so101-01
    opal import-lerobot lerobot/svla_so101_pickplace --episodes 0-4       # a Hugging Face dataset
    opal watch-lerobot ~/.cache/huggingface/lerobot/me/pick_cup            # new episodes as they are saved

Reads codebase_version v2.x and v3.0 straight from disk (no ``lerobot`` install):

* ``observation.state`` and ``action`` → sensor_msgs/JointState on ``/observation/state`` and
  ``/action`` (an arm per topic when there are more than 16 joints and the names say left/right);
* other numeric features → a JSON topic per feature, one column per name;
* cameras (``video`` and ``image`` features) → sensor_msgs/CompressedImage on
  ``/<camera>/image/compressed``, JPEG, at ``--camera-fps`` (10) and ``--max-width`` (640);
* depth maps (``is_depth_map``) → ``/<camera>/depth/compressed``: 16-bit frames as a 16-bit PNG
  in millimetres, which Brewric draws in colour, anything else as recorded;
* the episode → an OPAL span (``episode`` by default) carrying the task, the dataset, the episode
  index and, when known, its outcome: ``--outcomes outcomes.csv`` (``episode_index,status,
  failure_class[,intervention,...]``), ``--failed 3,7``, or a ``next.success`` column.

LeRobot stores time from each episode's start, not wall time, so episodes are placed back to back
ending now (``--start`` puts the first one elsewhere).

Needs ``pip install "opal-telemetry[lerobot]"`` (pyarrow, av, pillow; huggingface_hub for repo ids).
"""

from __future__ import annotations

import csv
import glob
import hashlib
import importlib
import io
import json
import math
import os
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterator

from mcap.writer import CompressionType, Writer

from . import cdr
from .channels import Channels, dumps
from .client import Client
from .live import depth_mm, encode_jpeg, encode_png16

JOINT_LIMIT = 16
JOINT_FEATURES = {"observation.state": "/observation/state", "action": "/action"}
BOOKKEEPING = {"timestamp", "frame_index", "episode_index", "index", "task_index"}
NUMERIC = {"float16", "float32", "float64", "int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "bool"}


def _need(module: str):
    try:
        return importlib.import_module(module)
    except ImportError as e:
        raise SystemExit(f"opal: this needs {module}: pip install \"opal-telemetry[lerobot] @ git+https://github.com/Brewric/opal\"") from e


def slug(s: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "-", s).strip("-.") or "robot"


@dataclass
class Episode:
    index: int
    length: int
    tasks: list[str]
    data_file: str
    row_from: int | None = None  # v3: the episode's rows by absolute `index`, [from, to)
    row_to: int | None = None
    videos: dict[str, tuple[str, float]] = field(default_factory=dict)  # key → (file, offset s)


class Dataset:
    """A LeRobot dataset on disk."""

    def __init__(self, root: str, name: str | None = None):
        self.root = os.path.abspath(os.path.expanduser(root))
        info_path = os.path.join(self.root, "meta", "info.json")
        if not os.path.exists(info_path):
            raise SystemExit(f"opal: {root} is not a LeRobot dataset (no meta/info.json)")
        with open(info_path) as f:
            self.info: dict[str, Any] = json.load(f)
        self.version = str(self.info.get("codebase_version", "v2.1"))
        self.v3 = self.version.startswith("v3")
        self.fps = float(self.info.get("fps") or 30)
        self.features: dict[str, dict] = self.info.get("features", {})
        self.robot_type = str(self.info.get("robot_type") or "robot")
        self.chunks_size = int(self.info.get("chunks_size") or 1000)
        self.data_path = self.info.get("data_path") or (
            "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet" if self.v3 else "data/chunk-{episode_chunk:03d}/episode_{episode_index:06d}.parquet")
        self.video_path = self.info.get("video_path") or (
            "videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4" if self.v3 else "videos/chunk-{episode_chunk:03d}/{video_key}/episode_{episode_index:06d}.mp4")
        self.name = name or os.path.basename(self.root.rstrip("/"))
        self.video_keys = [k for k, f in self.features.items() if f.get("dtype") == "video" and not is_depth(f)]
        self.image_keys = [k for k, f in self.features.items() if f.get("dtype") == "image" and not is_depth(f)]
        self.depth_video_keys = [k for k, f in self.features.items() if f.get("dtype") == "video" and is_depth(f)]
        self.depth_image_keys = [k for k, f in self.features.items() if f.get("dtype") == "image" and is_depth(f)]
        self._pq = _need("pyarrow.parquet")
        self._cache: tuple[str, Any] | None = None

    # -- metadata -----------------------------------------------------------------------
    def _path(self, template: str, **kw: Any) -> str:
        return os.path.join(self.root, template.format(**kw))

    def tasks(self) -> dict[int, str]:
        out: dict[int, str] = {}
        if self.v3:
            p = os.path.join(self.root, "meta", "tasks.parquet")
            if os.path.exists(p):
                d = self._pq.read_table(p).to_pydict()
                text = d.get("task") or d.get("__index_level_0__") or []
                for i, t in zip(d.get("task_index", []), text):
                    out[int(i)] = str(t)
        else:
            for row in _jsonl(os.path.join(self.root, "meta", "tasks.jsonl")):
                out[int(row["task_index"])] = str(row["task"])
        return out

    def episodes(self) -> list[Episode]:
        eps: list[Episode] = []
        if self.v3:
            for f in sorted(glob.glob(os.path.join(self.root, "meta", "episodes", "*", "*.parquet"))):
                for row in self._pq.read_table(f).to_pylist():
                    data = self._path(self.data_path, chunk_index=row.get("data/chunk_index", 0), file_index=row.get("data/file_index", 0))
                    videos = {}
                    for k in self.video_keys + self.depth_video_keys:
                        ci, fi = row.get(f"videos/{k}/chunk_index"), row.get(f"videos/{k}/file_index")
                        if ci is not None and fi is not None:
                            videos[k] = (self._path(self.video_path, video_key=k, chunk_index=ci, file_index=fi), float(row.get(f"videos/{k}/from_timestamp") or 0.0))
                    eps.append(Episode(int(row["episode_index"]), int(row.get("length") or 0), list(row.get("tasks") or []), data,
                                       row.get("dataset_from_index"), row.get("dataset_to_index"), videos))
        else:
            rows = _jsonl(os.path.join(self.root, "meta", "episodes.jsonl"))
            if not rows:  # older or hand-made datasets: the data files are the list
                for p in sorted(glob.glob(os.path.join(self.root, "data", "*", "episode_*.parquet"))):
                    rows.append({"episode_index": int(re.findall(r"\d+", os.path.basename(p))[-1]), "tasks": [], "length": 0})
            for row in rows:
                i = int(row["episode_index"])
                chunk = i // self.chunks_size
                data = self._path(self.data_path, episode_chunk=chunk, episode_index=i, chunk_index=chunk, file_index=i)
                videos = {k: (self._path(self.video_path, episode_chunk=chunk, episode_index=i, video_key=k, chunk_index=chunk, file_index=i), 0.0) for k in self.video_keys + self.depth_video_keys}
                eps.append(Episode(i, int(row.get("length") or 0), list(row.get("tasks") or []), data, None, None, videos))
        eps.sort(key=lambda e: e.index)
        return eps

    def frames(self, ep: Episode) -> dict[str, list]:
        """The episode's rows, column by column."""
        if self._cache and self._cache[0] == ep.data_file:
            table = self._cache[1]
        else:
            table = self._pq.read_table(ep.data_file)
            self._cache = (ep.data_file, table)
        pc = _need("pyarrow.compute")
        if ep.row_from is not None and ep.row_to is not None and "index" in table.column_names:
            table = table.filter(pc.and_(pc.greater_equal(table["index"], ep.row_from), pc.less(table["index"], ep.row_to)))
        elif "episode_index" in table.column_names:
            table = table.filter(pc.equal(table["episode_index"], ep.index))
        return table.to_pydict()


def is_depth(feature: dict) -> bool:
    info = feature.get("info") or {}
    return bool(info.get("video.is_depth_map") or info.get("is_depth_map"))


def _jsonl(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def feature_names(feature: dict, n: int) -> list[str]:
    names = feature.get("names")
    if isinstance(names, dict):
        names = [x for v in names.values() for x in (v if isinstance(v, list) else [v])]
    flat: list[str] = []
    for x in names or []:
        flat.extend(str(y) for y in x) if isinstance(x, list) else flat.append(str(x))
    if len(flat) != n:
        flat = [f"{i}" for i in range(n)]
    return flat


def joint_groups(names: list[str]) -> list[tuple[str, list[int]]]:
    """At most 16 joints per message: one arm per topic when the names say left and right."""
    if len(names) <= JOINT_LIMIT:
        return [("", list(range(len(names))))]
    groups: dict[str, list[int]] = {}
    for i, n in enumerate(names):
        m = re.match(r"(left|right)", n.lower())
        groups.setdefault(m.group(1) if m else "body", []).append(i)
    if len(groups) > 1 and all(len(v) <= JOINT_LIMIT for v in groups.values()):
        return list(groups.items())
    return [(str(k), list(range(k * JOINT_LIMIT, min(len(names), (k + 1) * JOINT_LIMIT)))) for k in range(math.ceil(len(names) / JOINT_LIMIT))]


def _vec(v: Any) -> list[float]:
    if isinstance(v, (list, tuple)):
        out: list[float] = []
        for x in v:
            out.extend(_vec(x)) if isinstance(x, (list, tuple)) else out.append(float(x))
        return out
    return [float(v)]


def camera_name(key: str) -> str:
    return slug(key.removeprefix("observation.images.").removeprefix("observation.image").strip(".") or "camera").replace(".", "_")


def depth_camera(key: str) -> str:
    """``observation.images.head_depth`` → ``head``."""
    return re.sub(r"(^|_)depth(_map)?$", "", camera_name(key)) or "camera"


def video_frames(path: str, offset: float, duration: float, fps: float, max_width: int | None, quality: int) -> Iterator[tuple[float, bytes]]:
    """(seconds into the episode, JPEG) at about ``fps``, from a (possibly multi-episode) mp4."""
    for t, frame in _decoded(path, offset, duration, fps):
        yield t, encode_jpeg(frame.to_image(), quality, max_width)


def depth_frames(path: str, offset: float, duration: float, fps: float, max_width: int | None, quality: int) -> Iterator[tuple[float, str, bytes]]:
    """(seconds into the episode, format, image) from a depth video: 16-bit frames as a 16-bit
    PNG in millimetres, 8-bit ones (already a picture) as JPEG."""
    for t, frame in _decoded(path, offset, duration, fps):
        name = frame.format.name
        if name.startswith("gray") and name != "gray":
            yield t, "16UC1; png compressed", encode_png16(depth_mm(frame.to_ndarray(), None, max_width))
        else:
            yield t, "jpeg", encode_jpeg(frame.to_image(), quality, max_width)


def _decoded(path: str, offset: float, duration: float, fps: float) -> Iterator[tuple[float, Any]]:
    """(seconds into the episode, frame) at about ``fps``, from a (possibly multi-episode) mp4."""
    av = _need("av")
    with av.open(path) as c:
        s = c.streams.video[0]
        s.thread_type = "AUTO"
        if offset > 0 and s.time_base:
            c.seek(int(offset / s.time_base), stream=s, backward=True, any_frame=False)
        step = 1.0 / fps
        due = 0.0
        for frame in c.decode(s):
            if frame.time is None:
                continue
            t = frame.time - offset
            if t < -1e-3:
                continue
            if t > duration + 1e-3:
                break
            if t + 1e-6 >= due:
                yield max(t, 0.0), frame
                while due <= t + 1e-6:
                    due += step


@dataclass
class Options:
    robot: str | None = None
    robot_type: str | None = None
    site: str = "lab"
    fleet: str | None = None
    model_version: str | None = None
    span_name: str = "episode"
    camera_fps: float = 10.0
    max_width: int | None = 640
    jpeg_quality: int = 80
    video: bool = True
    outcomes: dict[int, dict[str, str]] = field(default_factory=dict)


def load_outcomes(path: str | None, failed: str | None, failure_class: str) -> dict[int, dict[str, str]]:
    out: dict[int, dict[str, str]] = {}
    if path:
        with open(path, newline="") as f:
            for row in csv.DictReader(f):
                row = {k.strip(): (v or "").strip() for k, v in row.items() if k}
                i = int(row.pop("episode_index", row.pop("episode", "")))
                out[i] = row
    for i in parse_episodes(failed) if failed else []:
        out.setdefault(i, {}).update({"status": "failed", "failure_class": out.get(i, {}).get("failure_class") or failure_class})
    return out


def parse_episodes(spec: str | None) -> list[int]:
    out: list[int] = []
    for part in (spec or "").split(","):
        part = part.strip()
        if "-" in part:
            a, b = part.split("-", 1)
            out.extend(range(int(a), int(b) + 1))
        elif part:
            out.append(int(part))
    return out


def episode_mcap(ds: Dataset, ep: Episode, tasks: dict[int, str], start_ns: int, o: Options, rid: str) -> tuple[bytes, dict[str, Any]]:
    cols = ds.frames(ep)
    n = len(next(iter(cols.values()), []))
    ts = [float(t) for t in cols["timestamp"]] if "timestamp" in cols else [i / ds.fps for i in range(n)]
    duration = (ts[-1] - ts[0] + 1.0 / ds.fps) if ts else 0.0
    t0 = ts[0] if ts else 0.0
    at = lambda t: start_ns + int((t - t0) * 1e9)  # noqa: E731
    robot = o.robot or slug(ds.robot_type)
    task_text = ep.tasks[0] if ep.tasks else (tasks.get(int(cols["task_index"][0])) if cols.get("task_index") else None)

    buf = io.BytesIO()
    w = Writer(buf, compression=CompressionType.ZSTD)
    w.start(profile="ros2", library="opal-python lerobot")
    res = {"robot.id": robot, "robot.type": o.robot_type or ds.robot_type, "site.id": o.site, "opal.version": "0.1",
           "recording.uri": rid, "dataset.name": ds.name, "dataset.episode": str(ep.index), "dataset.format": f"lerobot {ds.version}"}
    if o.fleet:
        res["robot.fleet"] = o.fleet
    if o.model_version:
        res["model.version"] = o.model_version
    w.add_metadata("opal.resource", res)
    ch = Channels(w)
    stats = {"frames": n, "messages": 0, "images": 0, "seconds": round(duration, 2)}

    def put(cid: int, t_ns: int, data: bytes) -> None:
        w.add_message(cid, log_time=t_ns, publish_time=t_ns, data=data)
        stats["messages"] += 1

    # joints and other numbers
    for key, feat in ds.features.items():
        if key in BOOKKEEPING or key not in cols or feat.get("dtype") not in NUMERIC:
            continue
        rows = [_vec(v) for v in cols[key]]
        width = len(rows[0]) if rows else 0
        names = feature_names(feat, width)
        if key in JOINT_FEATURES:
            groups = joint_groups(names)
            topics = [(JOINT_FEATURES[key] + (f"/{g}" if g else ""), idx) for g, idx in groups]
            for t, v in zip(ts, rows):
                for topic, idx in topics:
                    put(ch.ros(topic, "sensor_msgs/msg/JointState"), at(t), cdr.joint_state(at(t), [names[i] for i in idx], [v[i] for i in idx]))
        else:
            topic = "/" + key.replace(".", "/")
            for t, v in zip(ts, rows):
                put(ch.json(topic), at(t), dumps(dict(zip(names, v))))

    # cameras
    if o.video:
        step = 1.0 / o.camera_fps
        for key in ds.image_keys + ds.depth_image_keys:
            if key not in cols:
                continue
            depth = key in ds.depth_image_keys
            cam = depth_camera(key) if depth else camera_name(key)
            cid, due = ch.ros(f"/{cam}/{'depth' if depth else 'image'}/compressed", "sensor_msgs/msg/CompressedImage"), 0.0
            for t, img in zip(ts, cols[key]):
                if t - t0 + 1e-6 < due:
                    continue
                due += step
                raw = img.get("bytes") if isinstance(img, dict) else img
                if raw:
                    fmt = "png" if raw[:4] == b"\x89PNG" else "jpeg"
                    if depth and fmt == "png" and raw[24:26] == b"\x10\x00":  # 16-bit grayscale
                        fmt = "16UC1; png compressed"
                    put(cid, at(t), cdr.compressed_image(at(t), fmt, raw, cam))
                    stats["images"] += 1
        for key, (path, offset) in ep.videos.items():
            if not os.path.exists(path):
                continue
            if key in ds.depth_video_keys:
                cam = depth_camera(key)
                cid = ch.ros(f"/{cam}/depth/compressed", "sensor_msgs/msg/CompressedImage")
                for t, fmt, img in depth_frames(path, offset + t0, duration, o.camera_fps, o.max_width, o.jpeg_quality):
                    put(cid, at(t0 + t), cdr.compressed_image(at(t0 + t), fmt, img, cam))
                    stats["images"] += 1
                continue
            cid = ch.ros(f"/{camera_name(key)}/image/compressed", "sensor_msgs/msg/CompressedImage")
            for t, jpeg in video_frames(path, offset + t0, duration, o.camera_fps, o.max_width, o.jpeg_quality):
                put(cid, at(t0 + t), cdr.compressed_image(at(t0 + t), "jpeg", jpeg, camera_name(key)))
                stats["images"] += 1

    # the episode as a span, with its outcome
    outcome = dict(o.outcomes.get(ep.index, {}))
    status = (outcome.pop("status", "") or "").lower()
    if not status and "next.success" in cols:
        status = "ok" if any(bool(_vec(v)[0]) for v in cols["next.success"]) else "failed"
        outcome.setdefault("failure_class", "task.unsuccessful")
    status = "failed" if status in ("failed", "fail", "failure", "false", "0") else "ok"
    attrs: dict[str, Any] = {"dataset.name": ds.name, "dataset.episode": ep.index, "episode.frames": n}
    if task_text:
        attrs["task"] = task_text
    if o.model_version:
        attrs["model.version"] = o.model_version
    fc = outcome.pop("failure_class", "") or outcome.pop("failure.class", "")
    if status == "failed":
        attrs["failure.class"] = fc or "task.failed"
    for k, v in outcome.items():
        if v:
            attrs[k.replace("_", ".") if k == "failure_detail" else k] = v
    end = at(t0 + duration)
    span = {"trace_id": hashlib.sha256(rid.encode()).hexdigest()[:32], "span_id": hashlib.sha256((rid + "/span").encode()).hexdigest()[:16],
            "parent_span_id": None, "name": o.span_name, "start_ns": start_ns, "end_ns": end, "status": status, "attributes": attrs,
            "recording": {"uri": rid, "t": round(duration, 3)}}
    put(ch.json("/opal/spans", "opal.Span"), end, dumps(span))
    w.finish()
    stats["status"] = status
    return buf.getvalue(), stats


def resolve(source: str, revision: str | None = None, video: bool = True) -> tuple[str, str]:
    """A local folder, or a Hugging Face dataset repo id downloaded to the local cache."""
    path = os.path.expanduser(source)
    if os.path.isdir(path):
        return path, os.path.basename(os.path.abspath(path).rstrip("/"))
    if re.fullmatch(r"[\w.-]+/[\w.-]+", source):
        hub = _need("huggingface_hub")
        patterns = ["meta/**", "data/**"] + (["videos/**"] if video else [])
        print(f"opal: downloading {source} from Hugging Face", file=sys.stderr)
        return hub.snapshot_download(repo_id=source, repo_type="dataset", revision=revision, allow_patterns=patterns), source
    raise SystemExit(f"opal: {source}: no such folder, and not a Hugging Face dataset id (owner/name)")


def import_dataset(ds: Dataset, client: Client | None, o: Options, episodes: list[int] | None = None, start_ns: int | None = None,
                   out_dir: str | None = None, skip: Callable[[Episode], bool] | None = None, gap_s: float = 2.0,
                   end_at_now: bool = False) -> list[dict[str, Any]]:
    tasks = ds.tasks()
    eps = [e for e in ds.episodes() if (not episodes or e.index in episodes) and not (skip and skip(e))]
    if not eps:
        return []
    durations = [(e.length or 0) / ds.fps for e in eps]
    if start_ns is None:
        start_ns = time.time_ns() - int((sum(durations) + gap_s * len(eps)) * 1e9)
    robot = o.robot or slug(ds.robot_type)
    done = []
    t = start_ns
    for e, d in zip(eps, durations):
        rid = f"{slug(o.site)}/{slug(robot)}/{slug(ds.name)}-ep{e.index:06d}"
        if end_at_now:
            t = time.time_ns() - int(d * 1e9)
        try:
            data, stats = episode_mcap(ds, e, tasks, t, o, rid)
        except Exception as err:  # a half-written episode (still recording) or a broken file
            print(f"opal: episode {e.index}: skipped ({err})", file=sys.stderr)
            continue
        if out_dir:
            p = os.path.join(out_dir, rid.replace("/", "__") + ".mcap")
            os.makedirs(out_dir, exist_ok=True)
            with open(p, "wb") as f:
                f.write(data)
            where = p
        else:
            assert client is not None
            r = client.upload_bytes(data, rid)
            where = f"{rid} ({r.get('messages', 0):,} messages indexed)"
        print(f"episode {e.index}: {stats['frames']} frames, {stats['seconds']} s, {stats['images']} images, {stats['status']}, "
              f"{len(data) / 1e6:.1f} MB -> {where}")
        done.append({"episode": e.index, "id": rid, **stats})
        t += int((stats["seconds"] + gap_s) * 1e9)
    return done


def watch(source: str, client: Client, o: Options, every: float = 5.0, once: bool = False) -> None:
    """Upload each new episode of a dataset folder as it is saved. What was sent is remembered in
    ~/.cache/opal, so a restart doesn't send it again."""
    root = os.path.abspath(os.path.expanduser(source))
    state_dir = os.path.join(os.path.expanduser("~"), ".cache", "opal")
    os.makedirs(state_dir, exist_ok=True)
    state = os.path.join(state_dir, "watch-" + hashlib.sha256(f"{root}|{client.url}".encode()).hexdigest()[:16] + ".json")
    sent: set[int] = set(json.load(open(state))) if os.path.exists(state) else set()
    print(f"opal: watching {root} ({len(sent)} episodes sent before); Ctrl-C stops", file=sys.stderr)
    while True:
        if os.path.exists(os.path.join(root, "meta", "info.json")):
            try:
                ds = Dataset(root)
                for r in import_dataset(ds, client, o, skip=lambda e: e.index in sent, end_at_now=True):
                    sent.add(r["episode"])
                    with open(state, "w") as f:
                        json.dump(sorted(sent), f)
            except SystemExit:
                raise
            except Exception as err:
                print(f"opal: {err}", file=sys.stderr)
        if once:
            return
        time.sleep(every)


def parse_start(s: str | None) -> int | None:
    if not s:
        return None
    d = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1e9)
