"""Registering MCAP schemas and channels once per writer, for ROS 2 (CDR) and JSON topics."""

from __future__ import annotations

import json
import os
from typing import Any

from mcap.writer import Writer

from .cdr import SCHEMAS

_GENERIC = b'{"type":"object"}'


def opal_schema(name: str) -> bytes:
    p = os.path.join(os.path.dirname(__file__), "schemas", name)
    try:
        with open(p, "rb") as f:
            return f.read()
    except OSError:
        return _GENERIC


class Channels:
    """Topic name → channel id on one ``mcap.writer.Writer``, registered on first use."""

    def __init__(self, writer: Writer):
        self.w = writer
        self._schemas: dict[str, int] = {}
        self._channels: dict[str, int] = {}

    def _schema(self, name: str, encoding: str, data: bytes) -> int:
        sid = self._schemas.get(name)
        if sid is None:
            sid = self._schemas[name] = self.w.register_schema(name, encoding, data)
        return sid

    def ros(self, topic: str, msg_type: str) -> int:
        """A ROS 2 topic in CDR. ``msg_type`` is one of ``opal.cdr.SCHEMAS``."""
        cid = self._channels.get(topic)
        if cid is None:
            sid = self._schema(msg_type, "ros2msg", SCHEMAS[msg_type].encode())
            cid = self._channels[topic] = self.w.register_channel(topic, "cdr", sid)
        return cid

    def json(self, topic: str, schema_name: str = "opal.Values") -> int:
        """A JSON topic. ``opal.Span`` and ``opal.Event`` are OPAL's own; any other name is a
        plain JSON object whose fields become columns."""
        cid = self._channels.get(topic)
        if cid is None:
            data = {"opal.Span": "opal.span.schema.json", "opal.Event": "opal.event.schema.json"}.get(schema_name)
            sid = self._schema(schema_name, "jsonschema", opal_schema(data) if data else _GENERIC)
            cid = self._channels[topic] = self.w.register_channel(topic, "json", sid)
        return cid


def dumps(doc: Any) -> bytes:
    return json.dumps(doc, separators=(",", ":"), default=float).encode()
