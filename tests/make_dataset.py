"""Small LeRobot datasets for the tests, written the way LeRobot lays them out on disk.

v3.0: every episode in one data file and one mp4 per camera, located by the episodes table
(`dataset_from_index`, `videos/<key>/from_timestamp`). v2.1: a parquet and an mp4 per episode,
`meta/episodes.jsonl` and `meta/tasks.jsonl`. The robot is two 7-joint arms with grippers and a
lift (17 values), so the importer has to split it by arm. v3.0 also has a 16-bit depth camera
(millimetres, ffv1), like an RGB-D head.
"""

from __future__ import annotations

import json
import os

import av
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

NAMES = [f"left_joint_{i}" for i in range(1, 8)] + [f"right_joint_{i}" for i in range(1, 8)] + ["left_gripper", "right_gripper", "lift"]
TASKS = ["Put the cup on the shelf", "Hand the box over"]


def _features(cameras: list[str], h: int, w: int) -> dict:
    f = {
        "observation.state": {"dtype": "float32", "shape": [len(NAMES)], "names": NAMES},
        "action": {"dtype": "float32", "shape": [len(NAMES)], "names": NAMES},
        "observation.effort": {"dtype": "float32", "shape": [2], "names": {"motors": ["left_gripper", "right_gripper"]}},
        "next.success": {"dtype": "bool", "shape": [1], "names": None},
        "timestamp": {"dtype": "float32", "shape": [1], "names": None},
        "frame_index": {"dtype": "int64", "shape": [1], "names": None},
        "episode_index": {"dtype": "int64", "shape": [1], "names": None},
        "index": {"dtype": "int64", "shape": [1], "names": None},
        "task_index": {"dtype": "int64", "shape": [1], "names": None},
    }
    for c in cameras:
        f[f"observation.images.{c}"] = {"dtype": "video", "shape": [h, w, 3], "names": ["height", "width", "channels"],
                                        "info": {"video.fps": 30, "video.codec": "av1", "video.is_depth_map": False}}
    f["observation.images.head_depth"] = {"dtype": "video", "shape": [h, w, 1], "names": ["height", "width", "channels"],
                                          "info": {"video.is_depth_map": True}}
    return f


def _rows(ep: int, first_index: int, n: int, fps: int, success: bool) -> dict:
    t = np.arange(n) / fps
    state = np.stack([np.sin(t + j) for j in range(len(NAMES))], axis=1).astype(np.float32)
    return {
        "observation.state": [list(map(float, r)) for r in state],
        "action": [list(map(float, r + 0.01)) for r in state],
        "observation.effort": [[1.0, 2.0] for _ in range(n)],
        "next.success": [bool(success and i == n - 1) for i in range(n)],
        "timestamp": [float(x) for x in t],
        "frame_index": list(range(n)),
        "episode_index": [ep] * n,
        "index": list(range(first_index, first_index + n)),
        "task_index": [ep % len(TASKS)] * n,
    }


def _video(path: str, frames: int, fps: int, h: int, w: int, codec: str, seed: int) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with av.open(path, "w") as c:
        s = c.add_stream(codec, rate=fps)
        s.width, s.height, s.pix_fmt = w, h, "yuv420p"
        rng = np.random.default_rng(seed)
        for i in range(frames):
            img = np.full((h, w, 3), (i * 3) % 255, dtype=np.uint8)
            img[: h // 2] = rng.integers(0, 255, (h // 2, w, 3), dtype=np.uint8)
            for p in s.encode(av.VideoFrame.from_ndarray(img, format="rgb24")):
                c.mux(p)
        for p in s.encode():
            c.mux(p)


def _depth_video(path: str, frames: int, fps: int, h: int, w: int) -> None:
    """Millimetres in a 16-bit grayscale video: a ramp from 0.4 m to 2 m, a hole of no reading."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with av.open(path, "w") as c:
        s = c.add_stream("ffv1", rate=fps)
        s.width, s.height, s.pix_fmt = w, h, "gray16le"
        ramp = np.linspace(400, 2000, w, dtype=np.uint16)[None, :].repeat(h, axis=0)
        for i in range(frames):
            d = ramp.copy()
            d[: h // 4, : w // 4] = 0
            for p in s.encode(av.VideoFrame.from_ndarray(d, format="gray16le")):
                c.mux(p)
        for p in s.encode():
            c.mux(p)


def make_v3(root: str, lengths=(40, 25, 30), fps: int = 30, cameras=("head", "wrist_left"), h: int = 96, w: int = 128, codec: str = "libsvtav1") -> str:
    os.makedirs(os.path.join(root, "meta", "episodes", "chunk-000"), exist_ok=True)
    os.makedirs(os.path.join(root, "data", "chunk-000"), exist_ok=True)
    info = {"codebase_version": "v3.0", "robot_type": "dual_arm", "fps": fps, "total_episodes": len(lengths), "total_frames": sum(lengths),
            "total_tasks": len(TASKS), "chunks_size": 1000, "data_files_size_in_mb": 100, "video_files_size_in_mb": 200,
            "data_path": "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet",
            "video_path": "videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4",
            "features": _features(list(cameras), h, w)}
    with open(os.path.join(root, "meta", "info.json"), "w") as f:
        json.dump(info, f)
    # tasks.parquet as pandas writes it: the task string is the (named) index
    pq.write_table(pa.table({"task_index": list(range(len(TASKS))), "task": TASKS}), os.path.join(root, "meta", "tasks.parquet"))
    cols: dict[str, list] = {}
    eps = []
    first, t_video = 0, 0.0
    for e, n in enumerate(lengths):
        for k, v in _rows(e, first, n, fps, success=e != 1).items():
            cols.setdefault(k, []).extend(v)
        row = {"episode_index": e, "tasks": [TASKS[e % len(TASKS)]], "length": n, "data/chunk_index": 0, "data/file_index": 0,
               "dataset_from_index": first, "dataset_to_index": first + n, "meta/episodes/chunk_index": 0, "meta/episodes/file_index": 0}
        for c in (*cameras, "head_depth"):
            row.update({f"videos/observation.images.{c}/chunk_index": 0, f"videos/observation.images.{c}/file_index": 0,
                        f"videos/observation.images.{c}/from_timestamp": t_video, f"videos/observation.images.{c}/to_timestamp": t_video + n / fps})
        eps.append(row)
        first += n
        t_video += n / fps
    pq.write_table(pa.table(cols), os.path.join(root, "data", "chunk-000", "file-000.parquet"))
    pq.write_table(pa.Table.from_pylist(eps), os.path.join(root, "meta", "episodes", "chunk-000", "file-000.parquet"))
    for i, c in enumerate(cameras):
        _video(os.path.join(root, "videos", f"observation.images.{c}", "chunk-000", "file-000.mp4"), sum(lengths), fps, h, w, codec, i)
    _depth_video(os.path.join(root, "videos", "observation.images.head_depth", "chunk-000", "file-000.mp4"), sum(lengths), fps, h, w)
    return root


def make_v21(root: str, lengths=(20, 15), fps: int = 15, cameras=("wrist",), h: int = 64, w: int = 96, codec: str = "mpeg4") -> str:
    os.makedirs(os.path.join(root, "meta"), exist_ok=True)
    info = {"codebase_version": "v2.1", "robot_type": "so101_follower", "fps": fps, "total_episodes": len(lengths), "chunks_size": 1000,
            "data_path": "data/chunk-{episode_chunk:03d}/episode_{episode_index:06d}.parquet",
            "video_path": "videos/chunk-{episode_chunk:03d}/{video_key}/episode_{episode_index:06d}.mp4",
            "features": _features(list(cameras), h, w)}
    with open(os.path.join(root, "meta", "info.json"), "w") as f:
        json.dump(info, f)
    with open(os.path.join(root, "meta", "tasks.jsonl"), "w") as f:
        for i, t in enumerate(TASKS):
            f.write(json.dumps({"task_index": i, "task": t}) + "\n")
    first = 0
    with open(os.path.join(root, "meta", "episodes.jsonl"), "w") as f:
        for e, n in enumerate(lengths):
            f.write(json.dumps({"episode_index": e, "tasks": [TASKS[e % len(TASKS)]], "length": n}) + "\n")
            p = os.path.join(root, "data", "chunk-000", f"episode_{e:06d}.parquet")
            os.makedirs(os.path.dirname(p), exist_ok=True)
            pq.write_table(pa.table(_rows(e, first, n, fps, success=True)), p)
            for c in cameras:
                _video(os.path.join(root, "videos", "chunk-000", f"observation.images.{c}", f"episode_{e:06d}.mp4"), n, fps, h, w, codec, e)
            first += n
    return root
