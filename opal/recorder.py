"""OPAL MCAP recorder: writes the `opal.resource` metadata record and the `/opal/spans`
and `/opal/events` JSON channels into an MCAP file (optionally next to ROS 2 data)."""

from __future__ import annotations

import json
import os
import secrets
import time
from contextlib import contextmanager
from typing import Any, BinaryIO, Iterator

from mcap.writer import CompressionType, Writer

SPAN_SCHEMA = os.path.join(os.path.dirname(__file__), "..", "..", "..", "spec", "schemas", "opal.span.schema.json")


def _now_ns() -> int:
    return time.time_ns()


class Span:
    """A task or step. Use via ``Recorder.span(...)``."""

    def __init__(self, rec: "Recorder", name: str, trace_id: str, parent: str | None, attrs: dict[str, Any]):
        self.rec = rec
        self.name = name
        self.trace_id = trace_id
        self.span_id = secrets.token_hex(8)
        self.parent_span_id = parent
        self.attributes = dict(attrs)
        self.start_ns = _now_ns()
        self.status = "ok"

    def set(self, **attrs: Any) -> "Span":
        self.attributes.update({k.replace("__", "."): v for k, v in attrs.items()})
        return self

    def fail(self, failure_class: str, intervention: str | None = None, detail: str | None = None) -> "Span":
        self.status = "failed"
        self.attributes["failure.class"] = failure_class
        if intervention:
            self.attributes["intervention"] = intervention
        if detail:
            self.attributes["failure.detail"] = detail
        return self

    @contextmanager
    def child(self, name: str, **attrs: Any) -> Iterator["Span"]:
        with self.rec.span(name, _trace=self.trace_id, _parent=self.span_id, **attrs) as s:
            yield s

    def to_json(self, end_ns: int) -> dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "name": self.name,
            "start_ns": self.start_ns,
            "end_ns": end_ns,
            "status": self.status,
            "attributes": self.attributes,
            "recording": {"uri": self.rec.uri, "t": round((end_ns - self.rec.start_ns) / 1e9, 3)},
        }


class Recorder:
    """Write an OPAL-conformant MCAP recording.

    ``robot_id`` and ``robot_type`` are required (OPAL resource attributes); everything else
    is optional. Extra resource attributes can be passed in ``resource``.
    """

    def __init__(
        self,
        path_or_stream: str | BinaryIO,
        robot_id: str,
        robot_type: str,
        fleet: str | None = None,
        model_version: str | None = None,
        uri: str | None = None,
        resource: dict[str, str] | None = None,
        compression: CompressionType = CompressionType.ZSTD,
    ):
        self._own = isinstance(path_or_stream, str)
        self._f = open(path_or_stream, "wb") if self._own else path_or_stream
        self.uri = uri or (f"file://{os.path.abspath(path_or_stream)}" if self._own else "stream://")
        self.start_ns = _now_ns()
        self.writer = Writer(self._f, compression=compression)
        self.writer.start(profile="ros2", library="opal-python/0.1")
        res = {"robot.id": robot_id, "robot.type": robot_type, "opal.version": "0.1", "recording.uri": self.uri}
        if fleet:
            res["robot.fleet"] = fleet
            res["site.id"] = fleet
        if model_version:
            res["model.version"] = model_version
        res.update(resource or {})
        self.resource = res
        self.writer.add_metadata("opal.resource", res)
        span_schema = self.writer.register_schema("opal.Span", "jsonschema", _schema_bytes("opal.span.schema.json"))
        event_schema = self.writer.register_schema("opal.Event", "jsonschema", _schema_bytes("opal.event.schema.json"))
        self._spans = self.writer.register_channel("/opal/spans", "json", span_schema)
        self._events = self.writer.register_channel("/opal/events", "json", event_schema)
        self._seq = 0

    # -- spans -------------------------------------------------------------------------
    @contextmanager
    def span(self, name: str, _trace: str | None = None, _parent: str | None = None, **attrs: Any) -> Iterator[Span]:
        s = Span(self, name, _trace or secrets.token_hex(16), _parent, {k.replace("__", "."): v for k, v in attrs.items()})
        try:
            yield s
        except Exception as e:  # an exception marks the span failed
            if s.status != "failed":
                s.fail("software.exception", detail=repr(e))
            raise
        finally:
            self._write(self._spans, s.to_json(_now_ns()))

    # -- events ------------------------------------------------------------------------
    def event(self, name: str, message: str = "", severity: str = "info", **attrs: Any) -> None:
        self._write(self._events, {"name": name, "t_ns": _now_ns(), "severity": severity, "message": message,
                                   "attributes": {k.replace("__", "."): v for k, v in attrs.items()}})

    def _write(self, channel: int, doc: dict[str, Any]) -> None:
        self._seq += 1
        t = _now_ns()
        self.writer.add_message(channel, log_time=t, publish_time=t, data=json.dumps(doc).encode(), sequence=self._seq)

    def close(self) -> None:
        self.writer.finish()
        if self._own:
            self._f.close()

    def __enter__(self) -> "Recorder":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


def _schema_bytes(name: str) -> bytes:
    p = os.path.join(os.path.dirname(__file__), "schemas", name)
    if not os.path.exists(p):
        p = os.path.join(os.path.dirname(__file__), "..", "..", "..", "spec", "schemas", name)
    try:
        with open(p, "rb") as f:
            return f.read()
    except OSError:
        return b'{"type":"object"}'
