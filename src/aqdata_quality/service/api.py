"""Dependency-free local HTTP JSON API for the job service."""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

from .. import __version__
from .jobs import JobService


class _ApiHandler(BaseHTTPRequestHandler):
    server_version = "aqdata-quality-api"

    def log_message(self, fmt, *args):  # keep test output clean
        return

    @property
    def service(self) -> JobService:
        return self.server.service  # type: ignore[attr-defined]

    @property
    def api_token(self) -> Optional[str]:
        return getattr(self.server, "api_token", None)

    def _send(self, code: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self) -> bool:
        token = self.api_token
        if not token:
            return True
        return self.headers.get("X-API-Key") == token

    def _require_auth(self) -> bool:
        if self._authorized():
            return True
        self._send(401, {"error": "unauthorized"})
        return False

    def do_GET(self):  # noqa: N802
        if not self._require_auth():
            return
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        if path == "/health":
            self._send(200, {
                "status": "ok",
                "service": "aqdata-quality",
                "version": __version__,
                "jobs": self.service.stats(),
            })
            return
        if path == "/jobs":
            qs = parse_qs(parsed.query)
            status = qs.get("status", [None])[0]
            limit = int(qs.get("limit", ["0"])[0] or 0)
            self._send(200, {
                "jobs": [j.to_dict() for j in self.service.list(status=status, limit=limit)],
            })
            return
        if path.startswith("/jobs/"):
            job_id = path.split("/", 2)[2]
            job = self.service.get(job_id)
            if job is None:
                self._send(404, {"error": "job not found", "id": job_id})
            else:
                self._send(200, job.to_dict())
            return
        self._send(404, {"error": "not found", "path": path})

    def do_POST(self):  # noqa: N802
        if not self._require_auth():
            return
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length > 1_048_576:
            self._send(413, {"error": "request body too large"})
            return
        raw = self.rfile.read(length) if length else b"{}"
        try:
            payload = json.loads(raw.decode("utf-8") or "{}")
            if not isinstance(payload, dict):
                raise ValueError("JSON body must be an object")
        except Exception as exc:
            self._send(400, {"error": f"invalid JSON: {exc}"})
            return
        if path == "/jobs/run-pending":
            jobs = self.service.run_pending(limit=int(payload.get("limit", 0)))
            self._send(200, {"jobs": [j.to_dict() for j in jobs]})
            return
        if path == "/jobs":
            kind = payload.get("kind")
            if not kind:
                self._send(400, {"error": "field 'kind' is required"})
                return
            try:
                job = self.service.submit(
                    str(kind),
                    payload.get("params") or {},
                    priority=int(payload.get("priority", 0)),
                )
            except Exception as exc:
                self._send(400, {"error": f"{type(exc).__name__}: {exc}"})
                return
            if payload.get("run", True):
                job = self.service.run_job(job.id)
            self._send(200, job.to_dict())
            return
        self._send(404, {"error": "not found", "path": path})


def make_api_server(
    service: JobService,
    *,
    host: str = "127.0.0.1",
    port: int = 0,
    api_token: Optional[str] = None,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to a JobService."""
    server = ThreadingHTTPServer((host, int(port)), _ApiHandler)
    server.service = service  # type: ignore[attr-defined]
    server.api_token = api_token  # type: ignore[attr-defined]
    return server
