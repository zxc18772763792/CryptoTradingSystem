"""Optional, read-only paper tracker providers. No automatic discovery."""
from datetime import datetime, timezone

from core.research.xs_reversal_tracker import summary

_providers = {"xs_reversal": summary}

def register(name, provider):
    if not name or name in _providers or not callable(provider):
        raise ValueError("Invalid or duplicate tracker")
    _providers[name] = provider

def snapshot():
    rows = [dict(provider(), id=name) for name, provider in _providers.items()]
    return {"trackers": rows, "rows": rows, "generated_at": datetime.now(timezone.utc).isoformat(), "diagnostics": {}}
