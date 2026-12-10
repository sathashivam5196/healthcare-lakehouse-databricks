"""Watermark state for daily incremental syncs.

One JSON file, one entry per source: the latest source-event date accepted
(``YYYY-MM-DD``). Advances are monotonic (never move backwards) and writes
are atomic (tmp file + replace) so a killed run cannot corrupt state.
``batch_id``/``updated_at`` are recorded for auditability in the exec brief.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path


@dataclass
class WatermarkStore:
    path: Path

    def load(self) -> dict[str, dict]:
        if not self.path.exists():
            return {}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except (json.JSONDecodeError, OSError):
            return {}

    def get(self, source: str) -> date | None:
        entry = self.load().get(source, {})
        raw = entry.get("last_event_date") if isinstance(entry, dict) else None
        if not raw:
            return None
        try:
            return date.fromisoformat(str(raw))
        except ValueError:
            return None

    def advance(self, source: str, event_date: date, batch_id: str) -> bool:
        """Advance watermark if ``event_date`` is newer. Returns True if advanced."""
        state = self.load()
        current = self.get(source)
        if current is not None and event_date <= current:
            return False
        state[source] = {
            "last_event_date": event_date.isoformat(),
            "batch_id": batch_id,
            "updated_at": datetime.now(UTC).isoformat(),
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.path)
        return True
