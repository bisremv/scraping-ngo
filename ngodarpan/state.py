"""Structured JSON read/write for scraper checkpoints and failure logs."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_checkpoint(path: Path, *, kind: str) -> dict[str, Any]:
    if not path.exists():
        return {}
    data = json.loads(path.read_text())
    if not isinstance(data, dict):
        return {}
    return data


def save_checkpoint(
    path: Path,
    *,
    job: str,
    kind: str,
    progress: dict[str, Any],
    meta: dict[str, Any] | None = None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "job": job,
        "kind": kind,
        "updated_at": _utc_now(),
        **progress,
        **(meta or {}),
    }
    path.write_text(json.dumps(payload, indent=2))


def load_failures(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    raw = json.loads(path.read_text())
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict):
        failures = raw.get("failures")
        if isinstance(failures, list):
            return failures
    return []


def save_failures(
    path: Path,
    *,
    job: str,
    kind: str,
    failures: list[dict[str, Any]],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "job": job,
        "kind": kind,
        "updated_at": _utc_now(),
        "count": len(failures),
        "failures": failures,
    }
    path.write_text(json.dumps(payload, indent=2))
