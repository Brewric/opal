"""Minimal Brewric client (stdlib only)."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

DEFAULT_URL = "http://localhost:7070"


class BrewricError(RuntimeError):
    """The server answered with an error status."""

    def __init__(self, status: int, message: str):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message


class RestartSession(BrewricError):
    """A live session the server can't continue (it restarted, or the id is a finished
    recording): start a new session id from the MCAP header. ``opal.Live`` does this itself."""


class Client:
    """``url`` defaults to ``$BREWRIC_URL``, ``token`` to ``$BREWRIC_TOKEN`` (a pipeline's ingest token)."""

    def __init__(self, url: str | None = None, timeout: float = 60.0, token: str | None = None):
        self.url = (url or os.environ.get("BREWRIC_URL") or DEFAULT_URL).rstrip("/")
        self.timeout = timeout
        self.token = token or os.environ.get("BREWRIC_TOKEN")

    def _req(self, method: str, path: str, body: bytes | None = None, ctype: str = "application/json") -> bytes:
        headers = {"content-type": ctype, "user-agent": "opal-python"}
        if self.token:
            headers["authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(self.url + path, data=body, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                msg = json.loads(raw).get("error") or raw.decode(errors="replace")
            except ValueError:
                msg = raw.decode(errors="replace") or e.reason
            raise (RestartSession if e.code == 409 else BrewricError)(e.code, str(msg)) from None

    # ingest ---------------------------------------------------------------------------
    def upload(self, path: str, recording_id: str) -> dict[str, Any]:
        """Upload a finished MCAP recording (indexed on arrival)."""
        with open(path, "rb") as f:
            data = f.read()
        return self.upload_bytes(data, recording_id)

    def upload_bytes(self, data: bytes, recording_id: str) -> dict[str, Any]:
        rid = urllib.parse.quote(recording_id[:-5] if recording_id.endswith(".mcap") else recording_id, safe="/")
        return json.loads(self._req("PUT", f"/v1/recordings/{rid}", data, "application/octet-stream"))

    def stream(self, session: str, fragment: bytes) -> dict[str, Any]:
        """Send one live MCAP fragment (fragments concatenate into a valid file)."""
        q = urllib.parse.quote(session, safe="/")
        return json.loads(self._req("POST", f"/v1/mcap/stream?session={q}", fragment, "application/octet-stream"))

    def send_spans(self, spans: list[dict[str, Any]]) -> dict[str, Any]:
        return json.loads(self._req("POST", "/v1/opal/spans", json.dumps(spans).encode()) or b"{}")

    def send_events(self, events: list[dict[str, Any]]) -> dict[str, Any]:
        return json.loads(self._req("POST", "/v1/opal/events", json.dumps(events).encode()) or b"{}")

    # query (a read token) ----------------------------------------------------------------
    def sql(self, sql: str, limit: int = 10_000) -> dict[str, Any]:
        return json.loads(self._req("POST", "/api/sql", json.dumps({"sql": sql, "limit": limit}).encode()))

    def incidents(self) -> list[dict[str, Any]]:
        return json.loads(self._req("GET", "/api/incidents"))
