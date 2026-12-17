"""Prototype of the riskiest pipeline component: the ingest gate.

Every raw line from the SDK goes through process_line() and ends up in
exactly ONE bucket, so nothing is lost silently:

  accepted     clean, normalized event, ready for the real-time stream
  duplicate    same (tenant_id, event_id) already accepted (client retry)
  quarantined  cannot be trusted (broken JSON, no tenant, unknown type)
  privacy      deletion / privacy request, routed to the compliance queue

Accepted events may also carry flags (bot, clock_skew, pii_redacted,
client_count_untrusted) that downstream dashboards and segments use.

Run on the fixture:  python ingest.py data/event_sample.jsonl
"""
import json
import re
import sys
from collections import Counter
from datetime import datetime, timedelta

KNOWN_TYPES = {"page_view", "click", "form_submit", "identify", "custom"}
LEGACY_TYPES = {"pageview": "page_view"}
LEGACY_PROPS = {"page_path": "path", "ref": "referrer"}
PII_KEYS = re.compile(r"email|phone|contact|address", re.I)
EMAIL = re.compile(r"[^@\s]+@[^@\s]+\.[a-z]{2,}", re.I)
MAX_CLOCK_SKEW = timedelta(minutes=5)
BOT_WINDOW = timedelta(seconds=1)
BOT_MIN_HITS = 3


def parse_time(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


class IngestGate:
    def __init__(self):
        self.seen = set()            # (tenant_id, event_id) already accepted
        self.recent_views = {}       # (tenant, anonymous_id) -> list of times
        self.buckets = Counter()
        self.flags = Counter()
        self.output = []             # (bucket, event_id_or_line, detail)

    def _put(self, bucket, ref, detail=""):
        self.buckets[bucket] += 1
        self.output.append((bucket, ref, detail))

    def process_line(self, line, line_no=0):
        # 1. Parse. A bad line is quarantined, never crashes the run.
        try:
            ev = json.loads(line)
        except json.JSONDecodeError as e:
            return self._put("quarantined", f"line {line_no}", f"malformed_json: {e.msg}")

        eid, tenant = ev.get("event_id"), ev.get("tenant_id")

        # 2. Tenant is required: we cannot store data without knowing whose it is.
        if not tenant:
            return self._put("quarantined", eid, "missing_tenant")

        # 3. Normalize the legacy SDK format instead of rejecting it.
        flags = []
        if ev.get("type") in LEGACY_TYPES:
            ev["type"] = LEGACY_TYPES[ev["type"]]
            flags.append("legacy_schema")
        if "timestamp" in ev and "ts" not in ev:
            ev["ts"] = ev.pop("timestamp")
        props = ev.get("properties") or {}
        for old, new in LEGACY_PROPS.items():
            if old in props:
                props[new] = props.pop(old)
        ev["properties"] = props

        # 4. Privacy requests never enter analytics storage.
        if ev.get("type") == "privacy_request":
            return self._put("privacy", eid,
                             f"{props.get('request')} for {tenant}/{ev.get('user_id')}")

        if ev.get("type") not in KNOWN_TYPES:
            return self._put("quarantined", eid, f"unknown_type: {ev.get('type')}")

        # 5. Idempotency: dedupe on (tenant, event_id).
        key = (tenant, eid)
        if key in self.seen:
            return self._put("duplicate", eid, "client retry")
        self.seen.add(key)

        # 6. Time: server time is the source of truth for ordering.
        ts, received = parse_time(ev.get("ts")), parse_time(ev.get("received_at"))
        if received is None:
            flags.append("no_server_time")      # legacy SDK path: stamp at the edge
        elif ts is None or abs(ts - received) > MAX_CLOCK_SKEW:
            flags.append("clock_skew")
        elif ts > received:
            flags.append("small_clock_skew")
        ev["event_time"] = ev.get("received_at") or ev.get("ts")

        # 7. Redact PII before storage.
        for k in list(props):
            if PII_KEYS.search(k) or (isinstance(props[k], str) and EMAIL.search(props[k])):
                props[k] = "[REDACTED]"
                if "pii_redacted" not in flags:
                    flags.append("pii_redacted")

        # 8. Browser-sent aggregates are not trusted.
        if "count_today" in props:
            flags.append("client_count_untrusted")

        # 9. Bot heuristic: many page views from one visitor within 1 second.
        if ev["type"] == "page_view" and ts:
            times = self.recent_views.setdefault((tenant, ev.get("anonymous_id")), [])
            times.append(ts)
            if len([t for t in times if ts - t <= BOT_WINDOW]) >= BOT_MIN_HITS:
                flags.append("bot_suspected")

        ev["flags"] = flags
        self.flags.update(flags)
        self._put("accepted", eid, ",".join(flags))
        return ev


def main(path):
    gate = IngestGate()
    with open(path, encoding="utf-8") as f:
        lines = f.readlines()
    for n, line in enumerate(lines, start=1):
        gate.process_line(line, n)
    for bucket, ref, detail in gate.output:
        print(f"{bucket:12} {str(ref):10} {detail}")
    total = sum(gate.buckets.values())
    print(f"\nlines in: {len(lines)}  accounted for: {total}  buckets: {dict(gate.buckets)}")
    print(f"flags: {dict(gate.flags)}")
    assert total == len(lines), "an event was lost"


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "data/event_sample.jsonl")
