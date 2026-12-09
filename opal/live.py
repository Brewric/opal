"""Stream a robot's telemetry to Brewric while it runs.

    from opal import Live

    live = Live("arm-01", robot_type="dual_arm", fleet="lab")            # $BREWRIC_URL, $BREWRIC_TOKEN
    while running:
        s = robot.get_state()
        live.joints("left_arm", LEFT_NAMES, s.left.q, s.left.dq, s.left.tau)
        live.joints("right_arm", RIGHT_NAMES, s.right.q, s.right.dq, s.right.tau)
        live.values("motors", {"j1_temp_c": 41.2, "j1_current_a": 1.3})
        live.image("head", rgb)                                          # HxWx3 uint8 array or JPEG bytes
        live.depth("head", depth)                                        # HxW uint16 mm or float metres
        live.battery(voltage=48.1, percentage=0.82)
    with live.span("task.pick", **{"policy.version": "act-v3", "object": "cup"}) as pick:
        ...
        pick.fail("grasp.slip", intervention="teleop")
    live.close()

Call ``image`` and ``depth`` every control tick if that's simplest: each camera keeps at most
``camera_fps`` frames a second (10), and frames are encoded on the sending thread, not yours.

A background thread sends what was recorded every ``interval`` seconds as one MCAP fragment to
``/v1/mcap/stream``. Every call returns at once and never raises because of the network: while
the server is unreachable, fragments wait (up to ``max_buffer_mb``) and go when it is back. If
the server restarted, the stream carries on in a new session (``<site>/<robot>/<run>-<n>``).
"""

from __future__ import annotations

import io
import secrets
import socket
import struct
import sys
import threading
import time
import zlib
from contextlib import contextmanager
from typing import Any, Iterator, Sequence

from mcap.writer import CompressionType, Writer

from . import cdr
from .channels import Channels, dumps
from .client import BrewricError, Client, RestartSession

_JOINT_LIMIT = 16  # Brewric makes one column per joint for up to 16 joints in one message


class _Sink(io.RawIOBase):
    def __init__(self) -> None:
        self.buf = bytearray()
        self.written = 0

    def writable(self) -> bool:
        return True

    def write(self, data) -> int:  # type: ignore[override]
        self.buf += data
        self.written += len(data)
        return len(data)

    def tell(self) -> int:
        return self.written

    def take(self) -> bytes:
        out = bytes(self.buf)
        self.buf.clear()
        return out


def _now_ns() -> int:
    return time.time_ns()


class LiveSpan:
    """A task or step in a live stream. Use via ``Live.span(...)``."""

    def __init__(self, live: "Live", name: str, trace_id: str, parent: str | None, attrs: dict[str, Any]):
        self.live = live
        self.name = name
        self.trace_id = trace_id
        self.span_id = secrets.token_hex(8)
        self.parent_span_id = parent
        self.attributes = dict(attrs)
        self.start_ns = _now_ns()
        self.status = "ok"

    def set(self, **attrs: Any) -> "LiveSpan":
        self.attributes.update({k.replace("__", "."): v for k, v in attrs.items()})
        return self

    def fail(self, failure_class: str, intervention: str | None = None, detail: str | None = None) -> "LiveSpan":
        self.status = "failed"
        self.attributes["failure.class"] = failure_class
        if intervention:
            self.attributes["intervention"] = intervention
        if detail:
            self.attributes["failure.detail"] = detail
        return self

    @contextmanager
    def child(self, name: str, **attrs: Any) -> Iterator["LiveSpan"]:
        with self.live.span(name, _trace=self.trace_id, _parent=self.span_id, **attrs) as s:
            yield s


class Live:
    """Stream one robot's telemetry to Brewric. ``url`` and ``token`` default to
    ``$BREWRIC_URL`` and ``$BREWRIC_TOKEN`` (a pipeline's ingest token)."""

    def __init__(
        self,
        robot_id: str,
        robot_type: str = "robot",
        *,
        site: str = "lab",
        fleet: str | None = None,
        model_version: str | None = None,
        resource: dict[str, str] | None = None,
        url: str | None = None,
        token: str | None = None,
        interval: float = 0.25,
        run: str | None = None,
        max_buffer_mb: float = 64.0,
        jpeg_quality: int = 80,
        max_image_width: int | None = 640,
        camera_fps: float | None = 10.0,
        client: Client | None = None,
        quiet: bool = False,
    ):
        self.client = client or Client(url, token=token)
        self.robot_id = robot_id
        self.site = site
        res = {"robot.id": robot_id, "robot.type": robot_type, "site.id": site, "opal.version": "0.1", "host.name": socket.gethostname()}
        if fleet:
            res["robot.fleet"] = fleet
        if model_version:
            res["model.version"] = model_version
        res.update(resource or {})
        self.resource = res
        self.interval = interval
        self.jpeg_quality = jpeg_quality
        self.max_image_width = max_image_width
        self.camera_fps = camera_fps
        self._last_frame: dict[str, int] = {}
        self.quiet = quiet
        self._max_bytes = int(max_buffer_mb * 1e6)
        self._run = run or time.strftime("run-%Y%m%d-%H%M%S", time.gmtime())
        self._part = 0
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._queue: list[tuple[str, str, str, bytes, int]] = []  # (topic, kind, type, data, t_ns)
        self._unsent = bytearray()
        self._unsent_msgs: list[tuple[str, str, str, bytes, int]] = []
        self._closed = threading.Event()
        self._warned = 0.0
        self.sent_bytes = 0
        self.sent_messages = 0
        self.last_error: str | None = None
        self._new_session()
        self._thread = threading.Thread(target=self._loop, name="opal-live", daemon=True)
        self._thread.start()

    # -- session ----------------------------------------------------------------------
    @property
    def session(self) -> str:
        return f"{self.site}/{self.robot_id}/{self._run}" + (f"-{self._part}" if self._part else "")

    def _new_session(self) -> None:
        self._sink = _Sink()
        # a chunk per fragment (``flush``): compressed, and Brewric finds each camera frame by its chunk
        self._writer = Writer(self._sink, chunk_size=1 << 30, compression=CompressionType.ZSTD, use_statistics=False, use_summary_offsets=False)
        self._writer.start(profile="ros2", library="opal-python")
        self._writer.add_metadata("opal.resource", {**self.resource, "recording.uri": self.session})
        self._ch = Channels(self._writer)
        self._start_ns = _now_ns()

    def _restart(self) -> None:
        self._part += 1
        self._new_session()

    # -- recording --------------------------------------------------------------------
    def _put(self, topic: str, kind: str, typ: str, data: Any, t_ns: int | None) -> None:
        """Queue a message; ``data`` is its bytes, or a function that encodes them when sent."""
        with self._lock:
            self._queue.append((topic, kind, typ, data, t_ns or _now_ns()))

    def _due(self, topic: str, t: int) -> bool:
        """Whether a camera frame at ``t`` is wanted: at most ``camera_fps`` per topic."""
        if not self.camera_fps:
            return True
        with self._lock:
            last = self._last_frame.get(topic)
            if last is not None and 0 <= t - last < 0.98e9 / self.camera_fps:
                return False
            self._last_frame[topic] = t
        return True

    @staticmethod
    def _topic(name: str, suffix: str) -> str:
        return name if name.startswith("/") else f"/{name}/{suffix}"

    def joints(self, group: str, names: Sequence[str], position: Sequence[float] | None = None,
               velocity: Sequence[float] | None = None, effort: Sequence[float] | None = None, t_ns: int | None = None) -> None:
        """One arm's (or group's) joints as sensor_msgs/JointState on ``/<group>/joint_states``.
        Keep a message to 16 joints: send each arm as its own group."""
        if len(names) > _JOINT_LIMIT:
            self._warn(f"{group}: {len(names)} joints in one message; Brewric makes columns for the first {_JOINT_LIMIT}. Send each arm as its own group.")
        t = t_ns or _now_ns()
        self._put(self._topic(group, "joint_states"), "cdr", "sensor_msgs/msg/JointState", cdr.joint_state(t, names, position, velocity, effort), t)

    def image(self, camera: str, image: Any, fmt: str | None = None, t_ns: int | None = None) -> None:
        """A camera frame on ``/<camera>/image/compressed``: JPEG or PNG bytes, or an HxWx3 uint8
        RGB array (needs Pillow; it is scaled to ``max_image_width`` and JPEG-encoded)."""
        t = t_ns or _now_ns()
        topic = self._topic(camera, "image/compressed")
        if not self._due(topic, t):
            return
        typ = "sensor_msgs/msg/CompressedImage"
        if isinstance(image, (bytes, bytearray, memoryview)):
            data = bytes(image)
            fmt = fmt or ("png" if data[:4] == b"\x89PNG" else "jpeg")
            self._put(topic, "cdr", typ, cdr.compressed_image(t, fmt, data, camera), t)
            return
        img, q, w = _snapshot(image), self.jpeg_quality, self.max_image_width
        self._put(topic, "cdr", typ, lambda: cdr.compressed_image(t, "jpeg", encode_jpeg(img, q, w), camera), t)

    def depth(self, camera: str, depth: Any, t_ns: int | None = None, scale: float | None = None) -> None:
        """A depth frame on ``/<camera>/depth/compressed`` (a 16-bit PNG, drawn in colour in
        Brewric): an HxW array in millimetres (integers, the ROS ``16UC1`` convention) or metres
        (floats), or 16-bit PNG bytes. ``scale`` is metres per unit for other sensors (a
        RealSense's ``depth_scale``). Needs numpy. Arrays also send ``/<camera>/depth/stats``:
        ``valid_frac`` (pixels with a reading), ``near_m`` and ``median_m``."""
        t = t_ns or _now_ns()
        topic = self._topic(camera, "depth/compressed")
        if not self._due(topic, t):
            return
        typ, fmt, frame = "sensor_msgs/msg/CompressedImage", "16UC1; png compressed", camera.strip("/")
        if isinstance(depth, (bytes, bytearray, memoryview)):
            self._put(topic, "cdr", typ, cdr.compressed_image(t, fmt, bytes(depth), frame), t)
            return
        mm = depth_mm(depth, scale, self.max_image_width)
        stats = topic[: -len("/compressed")] + "/stats" if topic.endswith("/compressed") else topic + "/stats"
        self.values(stats, depth_stats(mm), t)
        self._put(topic, "cdr", typ, lambda: cdr.compressed_image(t, fmt, encode_png16(mm), frame), t)

    def battery(self, t_ns: int | None = None, topic: str = "/battery_state", **fields: Any) -> None:
        """sensor_msgs/BatteryState: voltage, current, percentage (0..1), temperature, charge,
        capacity, ... (see ``opal.cdr.battery_state``)."""
        t = t_ns or _now_ns()
        self._put(topic, "cdr", "sensor_msgs/msg/BatteryState", cdr.battery_state(t, **fields), t)

    def values(self, name: str, values: dict[str, Any], t_ns: int | None = None) -> None:
        """Any named numbers (motor temperatures, currents, error codes, latencies) on ``/<name>``:
        each key becomes a column of that topic's table."""
        self._put(name if name.startswith("/") else f"/{name}", "json", "opal.Values", dumps(values), t_ns)

    def event(self, name: str, message: str = "", severity: str = "info", t_ns: int | None = None, **attrs: Any) -> None:
        """Something that happened: ``deploy.rollout``, ``safety.estop``, ``operator.takeover``..."""
        t = t_ns or _now_ns()
        doc = {"name": name, "t_ns": t, "severity": severity, "message": message, "attributes": {k.replace("__", "."): v for k, v in attrs.items()}}
        self._put("/opal/events", "json", "opal.Event", dumps(doc), t)

    @contextmanager
    def span(self, name: str, _trace: str | None = None, _parent: str | None = None, **attrs: Any) -> Iterator[LiveSpan]:
        """A task (a root span) or a step in one (``span.child``). An exception fails it."""
        s = LiveSpan(self, name, _trace or secrets.token_hex(16), _parent, {k.replace("__", "."): v for k, v in attrs.items()})
        try:
            yield s
        except Exception as e:
            if s.status != "failed":
                s.fail("software.exception", detail=repr(e))
            raise
        finally:
            self.end_span(s)

    def start_span(self, name: str, **attrs: Any) -> LiveSpan:
        """A span to end later with ``end_span`` (for callbacks that can't use ``with``)."""
        return LiveSpan(self, name, secrets.token_hex(16), None, {k.replace("__", "."): v for k, v in attrs.items()})

    def end_span(self, s: LiveSpan, end_ns: int | None = None) -> None:
        end = end_ns or _now_ns()
        doc = {"trace_id": s.trace_id, "span_id": s.span_id, "parent_span_id": s.parent_span_id, "name": s.name,
               "start_ns": s.start_ns, "end_ns": end, "status": s.status, "attributes": s.attributes,
               # rewritten when the message is encoded, so it names the session it lands in
               "recording": {"uri": None, "t": None}}
        self._put("/opal/spans", "json", "opal.Span", dumps(doc), end)

    # -- sending ----------------------------------------------------------------------
    def _encode(self, msgs: list[tuple[str, str, str, bytes, int]]) -> None:
        for topic, kind, typ, data, t in msgs:
            if kind == "cdr":
                cid = self._ch.ros(topic, typ)
            else:
                cid = self._ch.json(topic, typ)
                if typ == "opal.Span":
                    data = data.replace(b'"recording":{"uri":null,"t":null}',
                                        dumps({"recording": {"uri": self.session, "t": round(max(0, t - self._start_ns) / 1e9, 3)}})[1:-1])
            self._writer.add_message(cid, log_time=t, publish_time=t, data=data)
        self._writer.flush()
        self._unsent += self._sink.take()
        self._unsent_msgs.extend(msgs)

    def flush(self) -> bool:
        """Send what is waiting now. True when the server has everything recorded so far."""
        with self._send_lock:
            return self._flush()

    def _flush(self) -> bool:
        with self._lock:
            batch, self._queue = self._queue, []
        batch = [m for m in map(self._ready, batch) if m]
        if batch:
            self._encode(batch)
        if not self._unsent:
            return True
        for _ in range(2):
            try:
                self.client.stream(self.session, bytes(self._unsent))
            except RestartSession:
                # the server restarted: carry on in a new session, from its header
                msgs = self._unsent_msgs
                self._unsent, self._unsent_msgs = bytearray(), []
                self._restart()
                self._encode(msgs)
                continue
            except BrewricError as e:
                self.last_error = str(e)
                if e.status >= 500:
                    return self._keep()
                self._warn(f"Brewric refused the stream ({e}); dropping {len(self._unsent_msgs)} messages")
                self._unsent, self._unsent_msgs = bytearray(), []
                return False
            except OSError as e:  # unreachable, timed out, connection reset
                self.last_error = str(e)
                return self._keep()
            self.sent_bytes += len(self._unsent)
            self.sent_messages += len(self._unsent_msgs)
            self._unsent, self._unsent_msgs = bytearray(), []
            self.last_error = None
            return True
        return self._keep()

    def _ready(self, m: tuple) -> tuple | None:
        """The message with its bytes: frames are encoded here, on the sending thread."""
        if not callable(m[3]):
            return m
        try:
            return (*m[:3], m[3](), m[4])
        except Exception as e:  # a bad frame is dropped, not the stream
            self._warn(f"{m[0]}: couldn't encode a frame ({e!r}); dropped it")
            return None

    def _keep(self) -> bool:
        if len(self._unsent) > self._max_bytes:
            self._warn(f"Brewric unreachable ({self.last_error}); dropped {len(self._unsent) / 1e6:.0f} MB, carrying on in a new session")
            self._unsent, self._unsent_msgs = bytearray(), []
            self._restart()
        else:
            self._warn(f"Brewric unreachable ({self.last_error}); keeping {len(self._unsent) / 1e6:.1f} MB to send later")
        return False

    def _warn(self, msg: str) -> None:
        if self.quiet or time.monotonic() - self._warned < 10:
            return
        self._warned = time.monotonic()
        print(f"opal: {msg}", file=sys.stderr)

    def _loop(self) -> None:
        while not self._closed.wait(self.interval):
            try:
                self.flush()
            except Exception as e:  # never take the robot's process down
                self.last_error = repr(e)
                self._warn(f"stream error: {e!r}")

    def close(self, timeout: float = 10.0) -> None:
        """Send what is left and stop."""
        self._closed.set()
        self._thread.join(timeout=2)
        deadline = time.monotonic() + timeout
        while not self.flush() and time.monotonic() < deadline:
            time.sleep(0.5)

    def __enter__(self) -> "Live":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


def _snapshot(image: Any) -> Any:
    """A copy of a frame the caller may overwrite before it is encoded (numpy and PIL alike)."""
    copy = getattr(image, "copy", None)
    return copy() if callable(copy) else image


def _numpy() -> Any:
    try:
        import numpy
    except ImportError as e:  # pragma: no cover
        raise ImportError("depth arrays need numpy: pip install numpy (or send 16-bit PNG bytes)") from e
    return numpy


def depth_mm(depth: Any, scale: float | None = None, max_width: int | None = None) -> Any:
    """An HxW uint16 array in millimetres (0 = no reading) from millimetres, metres (floats) or
    ``scale`` metres per unit, cut to ``max_width`` by taking every n-th pixel (never blending)."""
    np = _numpy()
    a = np.asarray(depth)
    if a.ndim == 3 and a.shape[2] == 1:
        a = a[:, :, 0]
    if a.ndim != 2:
        raise ValueError(f"depth must be an HxW array, not {a.shape}")
    if max_width and a.shape[1] > max_width:
        step = -(-a.shape[1] // max_width)
        a = a[::step, ::step]
    if scale is not None or a.dtype.kind == "f":
        a = a.astype(np.float64) * (1000.0 * (scale if scale is not None else 1.0))
        a = np.nan_to_num(a, nan=0.0, posinf=0.0, neginf=0.0)
        a = np.rint(a)
    return np.ascontiguousarray(np.clip(a, 0, 65535).astype(np.uint16))


def depth_stats(mm: Any) -> dict[str, float]:
    """The share of pixels with a reading, and the nearest and median one in metres."""
    np = _numpy()
    s = mm[::4, ::4]
    valid = s[s > 0]
    out = {"valid_frac": round(valid.size / max(s.size, 1), 4)}
    if valid.size:
        out["near_m"] = round(float(valid.min()) / 1000, 3)
        out["median_m"] = round(float(np.median(valid)) / 1000, 3)
    return out


def encode_png16(mm: Any) -> bytes:
    """A 16-bit grayscale PNG of an HxW uint16 array (the Sub filter, zlib), with numpy only."""
    np = _numpy()
    h, w = mm.shape
    raw = np.ascontiguousarray(mm, dtype=">u2").view(np.uint8).reshape(h, w * 2)
    rows = np.empty((h, w * 2 + 1), np.uint8)
    rows[:, 0] = 1  # Sub: each byte minus the one a pixel (2 bytes) before it
    rows[:, 1:] = raw
    rows[:, 3:] -= raw[:, :-2]

    def chunk(kind: bytes, body: bytes) -> bytes:
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body) & 0xFFFFFFFF)

    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 16, 0, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(rows.tobytes(), 6)) + chunk(b"IEND", b""))


def encode_jpeg(image: Any, quality: int = 80, max_width: int | None = None) -> bytes:
    try:
        from PIL import Image
    except ImportError as e:  # pragma: no cover
        raise ImportError("encoding image arrays needs Pillow: pip install pillow (or send JPEG bytes)") from e
    img = image if isinstance(image, Image.Image) else Image.fromarray(image)
    if img.mode not in ("RGB", "L"):
        img = img.convert("RGB")
    if max_width and img.width > max_width:
        img = img.resize((max_width, max(1, round(img.height * max_width / img.width))))
    out = io.BytesIO()
    img.save(out, format="JPEG", quality=quality)
    return out.getvalue()
