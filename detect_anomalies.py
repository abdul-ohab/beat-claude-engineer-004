import json
import re
import sys
from datetime import datetime, timedelta

path = sys.argv[1] if len(sys.argv) > 1 else "data/event_sample.jsonl"
events = []
problems = []

EXPECTED_FIELDS = {"event_id", "tenant_id", "anonymous_id", "user_id",
                   "type", "ts", "received_at", "properties"}
KNOWN_TYPES = {"page_view", "click", "form_submit", "identify", "custom"}
EMAIL = re.compile(r"[^@\s]+@[^@\s]+\.[a-z]{2,}", re.I)
PHONE = re.compile(r"\+?\d[\d\-\s().]{7,}\d")


def parse_time(value):
    """Turn '2026-06-15T14:02:11.104Z' into a datetime, or None."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


# Check 1: lines that are not valid JSON
with open(path, encoding="utf-8") as f:
    for line_no, line in enumerate(f, start=1):
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError as e:
            problems.append(("malformed_json", f"line {line_no}", str(e)))

# Check 2: the same event_id arriving more than once
seen = {}
for ev in events:
    eid = ev.get("event_id")
    if eid in seen:
        problems.append(("duplicate_event", eid,
            f"first received {seen[eid]}, again at {ev.get('received_at')}"))
    else:
        seen[eid] = ev.get("received_at")

for ev in events:
    eid = ev.get("event_id")

    # Check 3: events with no customer (tenant)
    if not ev.get("tenant_id"):
        problems.append(("missing_tenant", eid, "tenant_id is missing or null"))

    # Check 4: old or unknown field names / event types
    extra = set(ev) - EXPECTED_FIELDS
    missing = EXPECTED_FIELDS - set(ev)
    if extra or missing:
        problems.append(("schema_drift", eid,
            f"unexpected fields {sorted(extra)}, missing {sorted(missing)}"))
    if ev.get("type") not in KNOWN_TYPES and ev.get("type") != "privacy_request":
        problems.append(("unknown_type", eid, f"type '{ev.get('type')}'"))

    # Check 5: timestamps that can't be right
    ts, received = parse_time(ev.get("ts")), parse_time(ev.get("received_at"))
    if ts and received:
        gap = ts - received
        if gap > timedelta(days=1):
            problems.append(("future_timestamp", eid,
                f"event time is {gap.days} days after the server received it"))
        elif gap > timedelta(0):
            problems.append(("clock_skew", eid,
                f"event time is {gap.total_seconds():.0f}s after the server received it"))

    # Check 6: personal data inside properties
    props = json.dumps(ev.get("properties", {}))
    if EMAIL.search(props) or PHONE.search(props):
        problems.append(("pii_in_properties", eid,
            "email or phone number found in properties"))

    # Check 7: privacy / deletion requests mixed into the analytics stream
    if ev.get("type") == "privacy_request":
        problems.append(("privacy_request_in_stream", eid,
            f"{ev['properties'].get('request')} ({ev['properties'].get('regulation')})"
            " for user " + str(ev.get("user_id"))))

# Check 8: bot-like bursts (same visitor, 3+ page views within 1 second)
by_visitor = {}
for ev in events:
    if ev.get("type") == "page_view" and parse_time(ev.get("ts")):
        by_visitor.setdefault(ev.get("anonymous_id"), []).append(ev)
for visitor, evs in by_visitor.items():
    evs.sort(key=lambda e: e["ts"])
    for i in range(len(evs) - 2):
        span = parse_time(evs[i + 2]["ts"]) - parse_time(evs[i]["ts"])
        if span < timedelta(seconds=1):
            ids = [e["event_id"] for e in evs]
            problems.append(("bot_burst", visitor,
                f"{len(evs)} page views in "
                f"{(parse_time(evs[-1]['ts']) - parse_time(evs[0]['ts'])).total_seconds():.3f}s: {ids}"))
            break

# Check 9: counts sent by the browser that the raw events don't support
for ev in events:
    claimed = (ev.get("properties") or {}).get("count_today")
    if claimed is None:
        continue
    user, anon = ev.get("user_id"), ev.get("anonymous_id")
    actual = sum(1 for e in events
                 if e.get("type") == "page_view"
                 and (e.get("properties") or {}).get("path") == "/pricing"
                 and (e.get("anonymous_id") == anon or (user and e.get("user_id") == user)))
    if actual != claimed:
        problems.append(("client_count_mismatch", ev.get("event_id"),
            f"browser says count_today={claimed}, raw events show {actual} pricing view(s)"))

# Report
for kind, where, detail in problems:
    print(f"{kind:26} {str(where):10} {detail}")
print(f"\n{len(events)} events parsed, {len(problems)} problems found")