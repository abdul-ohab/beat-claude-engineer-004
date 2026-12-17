"""Local load test for the ingest gate.

Generates N synthetic events with the same kinds of problems as the
fixture (duplicates, broken lines, missing tenant, legacy format), runs
them through IngestGate, and reports throughput and the accounting check.

Run:  python load_test.py 200000
Results depend on your machine. Report them as [Observed] with the
machine described, and never as a production number.
"""
import json
import platform
import random
import sys
import time

from ingest import IngestGate


def make_events(n, seed=42):
    rnd = random.Random(seed)
    lines = []
    for i in range(n):
        ev = {"event_id": f"evt-{i}", "tenant_id": f"t-{rnd.randint(1, 500):03d}",
              "anonymous_id": f"anon-{rnd.randint(1, 20000)}", "user_id": None,
              "type": rnd.choice(["page_view", "click", "form_submit", "custom"]),
              "ts": "2026-06-15T14:00:00.000Z", "received_at": "2026-06-15T14:00:00.150Z",
              "properties": {"path": rnd.choice(["/", "/pricing", "/features"])}}
        r = rnd.random()
        if r < 0.03:                       # 3% client retries -> duplicates
            lines.append(json.dumps(ev))
        elif r < 0.035:
            ev["tenant_id"] = None
        elif r < 0.04:
            ev["type"] = "pageview"; ev["timestamp"] = ev.pop("ts"); ev.pop("received_at")
        line = json.dumps(ev)
        if rnd.random() < 0.002:
            line = line[:-1]               # broken JSON
        lines.append(line)
    return lines


def main(n):
    lines = make_events(n)
    gate = IngestGate()
    start = time.perf_counter()
    for i, line in enumerate(lines, 1):
        gate.process_line(line, i)
    secs = time.perf_counter() - start
    total = sum(gate.buckets.values())
    print(f"machine: {platform.processor() or platform.machine()} | Python {platform.python_version()}")
    print(f"lines: {len(lines)}  time: {secs:.2f}s  throughput: {len(lines)/secs:,.0f} events/s (1 process)")
    print(f"buckets: {dict(gate.buckets)}")
    print(f"accounting: {total} of {len(lines)} lines accounted for -> {'OK' if total == len(lines) else 'LOSS'}")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 200_000)
