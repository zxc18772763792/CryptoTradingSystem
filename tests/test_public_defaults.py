import pytest
from core.research import tracker_registry
from core.live_mirror import adapters, control

def test_example_registry_and_local_provider(monkeypatch):
    assert [row["id"] for row in tracker_registry.snapshot()["trackers"]] == ["xs_reversal"]
    monkeypatch.setattr(tracker_registry, "_providers", {})
    tracker_registry.register("demo", lambda: {"status": "idle"})
    assert tracker_registry.snapshot()["trackers"] == [{"id": "demo", "status": "idle"}]
    with pytest.raises(ValueError):
        tracker_registry.register("demo", lambda: {})

def test_no_mirror():
    assert not adapters.ADAPTERS
    with pytest.raises(control.ControlError):
        control.request("demo", "start")
