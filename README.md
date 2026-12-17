# beat-claude-engineer-004

Submission work for Single Grain's Beat Claude challenge **Engineer 004: real-time analytics pipeline** (brief version 2026-07).

## What is here

| Path | What it is |
|---|---|
| `data/event_sample.jsonl` | The challenge fixture, unchanged (25 lines) |
| `CHECKSUM.txt` | SHA-256 of the fixture: `1aeb24b415009e89fcf8acb5a178410faf216dc17b16920d9849ecc8bbb24235` |
| `detect_anomalies.py` | Detector that reads the fixture and reports every data problem by `event_id` |
| `tests/` | Tests that pin the detector's findings |

## Run it

Needs Python 3.10 or newer. No extra packages for the detector.

```
python detect_anomalies.py                 # uses data/event_sample.jsonl
python detect_anomalies.py other_file.jsonl
```

Expected result on the fixture: `24 events parsed, 12 problems found`.

## Run the tests

```
python -m pip install pytest
python -m pytest -q
```

## Verify the fixture

```
sha256sum data/event_sample.jsonl     # Linux / Git Bash / MSYS2
shasum -a 256 data/event_sample.jsonl # macOS
```

Note for Windows: `.gitattributes` keeps the `.jsonl` file byte-identical. Without it, Git can convert line endings to CRLF and the checksum changes.

## Checks

1. Malformed JSON lines (quarantined, never crash the run)
2. Duplicate `event_id` (client retries)
3. Missing `tenant_id`
4. Schema drift / unknown event types (old SDK format)
5. Clock skew and future timestamps
6. Personal data (email, phone) in `properties`
7. Privacy / deletion requests mixed into the analytics stream
8. Bot-like bursts (3+ page views from one visitor within 1 second)
9. Browser-sent counts that the raw events do not support
