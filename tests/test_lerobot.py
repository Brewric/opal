"""The LeRobot importer, offline: datasets in both layouts become the expected MCAP recordings."""

from __future__ import annotations

import io
import json
import os
import struct
import sys
from collections import Counter

import numpy as np
import pytest
from PIL import Image

sys.path.insert(0, os.path.dirname(__file__))
from make_dataset import NAMES, make_v3, make_v21  # noqa: E402

from mcap.reader import make_reader  # noqa: E402

from opal.cli import main  # noqa: E402


def read(path: str):
    with open(path, "rb") as f:
        r = make_reader(f)
        meta = {m.name: m.metadata for m in r.iter_metadata()}
        msgs = [(c.topic, s.name if s else None, m.log_time, m.data) for s, c, m in r.iter_messages()]
    return meta, msgs


def joint_state(data: bytes):
    """Decode sensor_msgs/JointState CDR (Fast-CDR alignment) to (names, position)."""
    b, p = data[4:], 0

    def align(n):
        nonlocal p
        p += (-p) % n

    def u32():
        nonlocal p
        align(4)
        v = struct.unpack_from("<I", b, p)[0]
        p += 4
        return v

    def string():
        nonlocal p
        n = u32()
        s = b[p:p + n - 1].decode()
        p += n
        return s

    u32(), u32(), string()  # stamp, frame_id
    names = [string() for _ in range(u32())]
    n = u32()
    if n:
        align(8)
    pos = list(struct.unpack_from(f"<{n}d", b, p))
    return names, pos


@pytest.fixture(scope="module")
def v3(tmp_path_factory):
    return make_v3(str(tmp_path_factory.mktemp("v3") / "pick_cup"))


@pytest.fixture(scope="module")
def v21(tmp_path_factory):
    return make_v21(str(tmp_path_factory.mktemp("v21") / "so101_cups"))


def test_v3_episodes_become_recordings(v3, tmp_path):
    out = str(tmp_path / "out")
    assert main(["import-lerobot", v3, "--robot", "arm-01", "--out", out, "--model-version", "act@3"]) == 0
    files = sorted(os.listdir(out))
    assert files == [f"lab__arm-01__pick_cup-ep00000{i}.mcap" for i in range(3)]

    meta, msgs = read(os.path.join(out, files[0]))
    res = meta["opal.resource"]
    assert (res["robot.id"], res["robot.type"], res["site.id"], res["model.version"]) == ("arm-01", "dual_arm", "lab", "act@3")
    topics = Counter(t for t, *_ in msgs)
    # 17 joints: an arm per topic (the grippers go with their arm), the lift on its own
    assert topics["/observation/state/left"] == topics["/observation/state/right"] == topics["/observation/state/body"] == 40
    assert topics["/action/left"] == 40
    assert topics["/observation/effort"] == 40
    # the depth camera: millimetres as a 16-bit PNG, at the colour cameras' rate
    assert "/head_depth/image/compressed" not in topics
    assert topics["/head/depth/compressed"] == topics["/head/image/compressed"]
    depth = next(d for t, _, _, d in msgs if t == "/head/depth/compressed")
    assert b"16UC1; png" in depth[:100]
    mm = np.array(Image.open(io.BytesIO(depth[depth.index(b"\x89PNG"):])))
    assert mm.dtype == np.uint16 and mm[0, 0] == 0 and abs(int(mm[-1, -1]) - 2000) <= 2 and abs(int(mm[-1, 0]) - 400) <= 2
    # 40 frames at 30 fps, kept at 10 fps
    assert 13 <= topics["/head/image/compressed"] <= 15 and topics["/wrist_left/image/compressed"] == topics["/head/image/compressed"]

    names, pos = joint_state(next(d for t, _, _, d in msgs if t == "/observation/state/left"))
    assert names == [n for n in NAMES if n.startswith("left")]
    assert pos[0] == pytest.approx(0.0, abs=1e-6) and pos[1] == pytest.approx(0.841, abs=1e-3)
    img = next(d for t, _, _, d in msgs if t == "/head/image/compressed")
    assert b"\xff\xd8" in img[:200], "a JPEG"

    span = json.loads(next(d for t, _, _, d in msgs if t == "/opal/spans"))
    assert (span["name"], span["status"], span["attributes"]["task"]) == ("episode", "ok", "Put the cup on the shelf")
    assert span["recording"]["uri"] == "lab/arm-01/pick_cup-ep000000"
    times = [t for _, _, t, _ in msgs]
    assert span["start_ns"] <= min(times) and max(times) <= span["end_ns"]

    # episode 1 never reports next.success
    _, msgs = read(os.path.join(out, files[1]))
    span = json.loads(next(d for t, _, _, d in msgs if t == "/opal/spans"))
    assert (span["status"], span["attributes"]["failure.class"]) == ("failed", "task.unsuccessful")
    assert sum(1 for t, *_ in msgs if t == "/observation/state/left") == 25


def test_v3_frames_come_from_each_episodes_part_of_the_video(v3, tmp_path):
    from opal.lerobot import Dataset, video_frames

    ds = Dataset(v3)
    ep = ds.episodes()[2]
    path, offset = ep.videos["observation.images.head"]
    assert offset == pytest.approx(65 / 30)
    got = list(video_frames(path, offset, 30 / 30, 10, None, 90))
    assert len(got) == 10 and got[0][0] == pytest.approx(0, abs=0.04)


def test_v21_and_outcomes(v21, tmp_path):
    out = str(tmp_path / "out")
    outcomes = tmp_path / "outcomes.csv"
    outcomes.write_text("episode_index,status,failure_class,intervention\n0,failed,grasp.slip,teleop\n")
    assert main(["import-lerobot", v21, "--out", out, "--outcomes", str(outcomes), "--episodes", "0-1"]) == 0
    files = sorted(os.listdir(out))
    assert files == ["lab__so101_follower__so101_cups-ep000000.mcap", "lab__so101_follower__so101_cups-ep000001.mcap"]
    _, msgs = read(os.path.join(out, files[0]))
    topics = Counter(t for t, *_ in msgs)
    assert topics["/observation/state/left"] == 20 and topics["/wrist/image/compressed"] >= 13
    span = json.loads(next(d for t, _, _, d in msgs if t == "/opal/spans"))
    assert (span["status"], span["attributes"]["failure.class"], span["attributes"]["intervention"]) == ("failed", "grasp.slip", "teleop")
    _, msgs = read(os.path.join(out, files[1]))
    span = json.loads(next(d for t, _, _, d in msgs if t == "/opal/spans"))
    assert span["status"] == "ok"


def test_episodes_are_laid_out_back_to_back_ending_now(v21, tmp_path):
    import time

    out = str(tmp_path / "out")
    before = time.time_ns()
    main(["import-lerobot", v21, "--out", out, "--no-video"])
    ends = []
    for f in sorted(os.listdir(out)):
        _, msgs = read(os.path.join(out, f))
        assert not any(t.endswith("/image/compressed") for t, *_ in msgs)
        span = json.loads(next(d for t, _, _, d in msgs if t == "/opal/spans"))
        ends.append((span["start_ns"], span["end_ns"]))
    assert ends[0][1] < ends[1][0] and ends[1][1] <= time.time_ns() and ends[0][0] > before - 10 * 10**9
