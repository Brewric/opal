"""Live, offline: what it streams for cameras and depth, read back from its MCAP fragments."""

from __future__ import annotations

import io
import json

import numpy as np
from mcap.exceptions import EndOfFile
from mcap.reader import NonSeekingReader
from PIL import Image

from opal import Live


class FakeClient:
    """Takes the fragments Live sends to /v1/mcap/stream."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes]] = []

    def stream(self, session: str, data: bytes) -> None:
        self.sent.append((session, bytes(data)))


def messages(client: FakeClient) -> list[tuple[str, int, bytes]]:
    """(topic, log time, data) of everything sent: the fragments are one stream, still open."""
    out = []
    try:
        for _, ch, m in NonSeekingReader(io.BytesIO(b"".join(d for _, d in client.sent))).iter_messages(log_time_order=False):
            out.append((ch.topic, m.log_time, m.data))
    except EndOfFile:
        pass
    return out


def png_of(msg: bytes) -> np.ndarray:
    return np.array(Image.open(io.BytesIO(msg[msg.index(b"\x89PNG"):])))


def test_depth_frames_are_16_bit_millimetres_with_stats():
    c = FakeClient()
    live = Live("hand-01", client=c, interval=3600, quiet=True)
    metres = np.full((480, 1280), 1.25, np.float32)
    metres[:100, :100] = np.nan  # no reading
    live.depth("left_hand", metres, t_ns=1_000_000_000)
    live.depth("head", np.full((10, 20), 800, np.uint16), t_ns=1_000_000_000)
    live.close()
    msgs = {t: d for t, _, d in messages(c)}
    mm = png_of(msgs["/left_hand/depth/compressed"])
    assert mm.shape == (240, 640), "cut to 640 wide without blending"
    assert mm[0, 0] == 0 and mm[-1, -1] == 1250
    assert b"16UC1; png" in msgs["/left_hand/depth/compressed"][:100]
    stats = json.loads(msgs["/left_hand/depth/stats"])
    assert stats["near_m"] == stats["median_m"] == 1.25 and 0.97 < stats["valid_frac"] < 1
    assert png_of(msgs["/head/depth/compressed"]).max() == 800


def test_cameras_keep_10_frames_a_second_and_their_own_copy():
    c = FakeClient()
    live = Live("hand-01", client=c, interval=3600, quiet=True)
    frame = np.zeros((48, 64, 3), np.uint8)
    for i in range(100):  # 100 ticks of 10 ms: one second
        live.image("head", frame, t_ns=1_000_000_000 + i * 10_000_000)
        live.depth("head", np.full((48, 64), 500, np.uint16), t_ns=1_000_000_000 + i * 10_000_000)
        frame[:] = 255  # the caller reuses its buffer before the frame is encoded
    live.close()
    msgs = messages(c)
    images = [d for t, _, d in msgs if t == "/head/image/compressed"]
    assert len(images) == 10
    assert sum(1 for t, _, _ in msgs if t == "/head/depth/compressed") == 10
    first = np.array(Image.open(io.BytesIO(images[0][images[0].index(b"\xff\xd8"):])))
    assert first.mean() < 10, "the frame as it was when image() was called"
