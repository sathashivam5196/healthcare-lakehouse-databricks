from datetime import date

from src.ingestion.watermark import WatermarkStore


def test_watermark_roundtrip_and_monotonic(tmp_path):
    store = WatermarkStore(tmp_path / "wm.json")
    assert store.get("adverse_events") is None
    assert store.advance("adverse_events", date(2026, 12, 1), "b1") is True
    assert store.get("adverse_events") == date(2026, 12, 1)
    assert store.advance("adverse_events", date(2026, 11, 1), "b0") is False
    assert store.get("adverse_events") == date(2026, 12, 1)
    assert store.advance("adverse_events", date(2026, 12, 5), "b2") is True
    assert store.load()["adverse_events"]["batch_id"] == "b2"
