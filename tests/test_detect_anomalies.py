"""Run the detector on the fixture and on small hand-made inputs.

Run with:  python -m pytest -q
"""
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "detect_anomalies.py"
FIXTURE = ROOT / "data" / "event_sample.jsonl"


def run(path):
    result = subprocess.run([sys.executable, str(SCRIPT), str(path)],
                            capture_output=True, text=True, check=True)
    return result.stdout


def write(tmp_path, lines):
    p = tmp_path / "events.jsonl"
    p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return p


def event(**overrides):
    base = {"event_id": "e1", "tenant_id": "t-1", "anonymous_id": "a1",
            "user_id": None, "type": "page_view",
            "ts": "2026-06-15T14:00:00.000Z",
            "received_at": "2026-06-15T14:00:00.200Z",
            "properties": {"path": "/"}}
    base.update(overrides)
    return json.dumps(base)


def test_fixture_finds_every_planted_problem():
    out = run(FIXTURE)
    expected = [
        ("malformed_json", "line 21"),
        ("duplicate_event", "evt-0002"),
        ("clock_skew", "evt-0005"),
        ("clock_skew", "evt-0006"),
        ("pii_in_properties", "evt-0007"),
        ("schema_drift", "evt-0009"),
        ("unknown_type", "evt-0009"),
        ("missing_tenant", "evt-0011"),
        ("future_timestamp", "evt-0016"),
        ("privacy_request_in_stream", "evt-0017"),
        ("bot_burst", "anon-8fc"),
        ("client_count_mismatch", "evt-0019"),
    ]
    for kind, where in expected:
        assert any(kind in line and where in line for line in out.splitlines()), (kind, where)
    assert "24 events parsed, 12 problems found" in out


def test_clean_event_has_no_problems(tmp_path):
    out = run(write(tmp_path, [event()]))
    assert "1 events parsed, 0 problems found" in out


def test_broken_line_does_not_crash(tmp_path):
    out = run(write(tmp_path, [event(), '{"event_id": "e2"']))
    assert "malformed_json" in out
    assert "1 events parsed" in out


def test_duplicate_detected(tmp_path):
    out = run(write(tmp_path, [event(), event()]))
    assert "duplicate_event" in out


def test_email_is_flagged(tmp_path):
    out = run(write(tmp_path, [event(properties={"contact": "someone@example.com"})]))
    assert "pii_in_properties" in out
