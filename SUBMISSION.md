# Engineer 004: Real-Time Analytics Pipeline

**Brief version: 2026-07** · Fixture `data/event_sample.jsonl`, SHA-256 [Observed] `1aeb24b415009e89fcf8acb5a178410faf216dc17b16920d9849ecc8bbb24235` · Repo: https://github.com/abdul-ohab/beat-claude-engineer-004

## 1. Written answer

### The decision in one paragraph
The real constraint is not money, it is people. My cost model puts the full system at about $4,600/month [Estimated] (cost_model.py), 9% [Estimated] of the $50K ceiling [Assumed] (from brief), and still only $13,700 [Estimated] if I am wrong by 3x. Two dedicated engineers [Assumed] (from brief) for 6 months [Assumed] (from brief) is the scarce budget. So I choose managed services over cheaper self-run ones, keep one processing component we own (the ingest gate), and spend the saved effort on the migration, which is where the real risk is.

### Architecture (diagram: DESIGN.md)
SDK (unchanged) → load balancer → **collector** on ECS Fargate → **Kinesis Data Streams** (7-day replay) → **ingest gate** (ingest.py) → three sinks: **ClickHouse Cloud on AWS** for dashboards, **Valkey** for per-visitor personalization counters, **S3 Parquet** as source of truth and warehouse export. Side outputs: S3 quarantine and an SQS privacy queue.

| Part | Choice | Rejected, and why |
|---|---|---|
| Collector | Fargate containers on the existing hostname | API Gateway + Lambda: cold starts and concurrency limits during spikes, less control over buffering |
| Stream | Kinesis, provisioned, 7-day retention | MSK/Kafka: more to operate for a 2-person team. SQS: no ordered replay for several consumers |
| Processing | Ingest gate as a Kinesis consumer | Managed Flink: better windowing, but a new skill; revisit after the MVP |
| Dashboards | ClickHouse Cloud, AWS region | Redshift: not built for second-level ingest with many concurrent dashboard queries. Pinot/Druid: more to run |
| Personalization | Valkey counters with TTL | Querying the analytics DB on every page view: too slow and too costly |
| Export | S3 Parquet by tenant/date → Snowflake / BigQuery | Exporting from ClickHouse: couples customer exports to dashboard load |

### Event structure and identity
Each accepted event: `tenant_id, event_id, anonymous_id, user_id, type, client_ts, event_time, properties, flags[]`. `event_time` is the server's `received_at`, because client clocks in the fixture are off by 47 s, 65 min and a year (evt-0005, evt-0006, evt-0016) [Observed] (results/detect_output.txt).
An `identify` event writes `(tenant, anonymous_id → user_id)` to an identity table. In the fixture anon-9f2 becomes u-5511 at evt-0003, so evt-0001 and evt-0002 belong to that user [Observed] (data/event_sample.jsonl). Stitching happens at query time, not by rewriting history, which also makes deletion simpler.

### Scale and zero loss
50M events/day is 579/s on average [Estimated] (from brief). I assume the busiest hour is 3x average [Assumed], apply the 10x spike [Assumed] (from brief) on top and add 50% headroom [Assumed]: a design target of 26,042 events/s [Estimated], or 27 Kinesis shards [Estimated] at 1,000 records/s per shard [Benchmarked] (AWS Kinesis pricing page). One ingest process handled 153,765 events/s on my laptop with no network [Observed] (results/load_test_output.txt); I assume real-world overhead costs 10x [Assumed], which still means 4 vCPUs [Estimated] cover the spike.

How "zero loss" is made true, not assumed (ingest.py):
* The collector answers the SDK only after Kinesis confirms the write; if Kinesis throttles, it buffers to local disk and retries.
* Every event lands in exactly one bucket: accepted, duplicate, quarantined or privacy. `received = sum of buckets` is checked per tenant per minute and alarmed. On the fixture: 25 in, 25 accounted for; on the load test: 206,005 in, 206,005 accounted for [Observed] (results/ingest_output.txt and results/load_test_output.txt).
* Under overload, dashboard freshness degrades first; ingestion never does. Kinesis keeps 7 days [Benchmarked] (AWS), so a consumer bug is fixed by replay, not by data loss.

### Migration and rollback
1. **Shadow, weeks 1-6** [Assumed]: the new collector takes the existing hostname and copies every event to the old pipeline. Customers see nothing change.
2. **Compare, weeks 6-10** [Assumed]: per tenant per hour, compare old and new counts. "Accuracy verified" means: difference under 0.5% for 7 days in a row [Assumed], and every difference explained by a known cause (duplicates, bots, quarantined lines).
3. **Cut over, weeks 10-12** [Assumed]: a per-tenant flag moves dashboards for 5 internal tenants, then 10%, 50%, 100% [Assumed].
4. **Rollback**: flip the flag. The old pipeline keeps receiving copies for 30 days after 100% [Assumed]. Automatic trigger: count difference over 1% for an hour, or p95 event-to-dashboard over 5 s for 15 minutes [Assumed].

### How the pipeline handles what is actually in the sample
Reproduce with `python detect_anomalies.py` and `python ingest.py` on data/event_sample.jsonl.

| Anomaly class | Events | Handling |
|---|---|---|
| Malformed JSON | line 21 (evt-0020) | Quarantine and count; never crash, never drop silently |
| Duplicate (client retry) | evt-0002, second copy 7.4 s later [Observed] | Dedupe on (tenant_id, event_id), 24 h window [Assumed] |
| Clock skew | evt-0005 (47 s), evt-0006 (65 min) [Observed] | Order by server time; flag skew over 5 min [Assumed] |
| Future timestamp | evt-0016 (2027) | Server time wins; flagged |
| Legacy SDK format | evt-0009 (`pageview`, `timestamp`, `page_path`) | Translate, do not reject: the SDK cannot change |
| Missing tenant | evt-0011 | Quarantine: data with no owner cannot be stored |
| PII in properties | evt-0007 (email, phone) | Redact before storage |
| Privacy request in stream | evt-0017 (GDPR delete, u-1077) | Leave analytics; go to the verified deletion queue |
| Bot burst | evt-0012 to evt-0015, 4 views in 0.05 s [Observed] | Flag; exclude from dashboards and segments |
| Client-computed count | evt-0019 claims count_today=3 | Ignore; compute on the server |

**Three things I would not act on at face value:**
1. **evt-0019 "viewed pricing 3 times".** The raw events show 1 pricing view for that visitor [Observed]. Trusting browser counts would trigger personalization on false data. Segments like "viewed pricing 3x" are computed server-side only.
2. **evt-0012 to evt-0015.** Four pricing/docs page views look like strong buying interest, but they arrive 17 ms apart from a scanner referrer [Observed]. Counting them would inflate t-042's pricing interest.
3. **Timestamps of evt-0006 and evt-0016.** Taken at face value, one event lands in the wrong hour and one a year in the future, breaking "last 5 minutes" dashboards.

What I refuse to conclude: 25 lines [Observed] cannot tell me real rates (for example, that 4% of traffic is bots). Thresholds above are starting points to tune on real traffic.

### Trade-offs and risks
* **Optimizing for**: no lost events, a safe migration, and a system 2 people [Assumed] (from brief) can run. **Sacrificing**: lowest possible cost, exactly-once end to end (I use at-least-once plus dedupe), and real-time bot detection on the first hits (my gate flags evt-0014 and evt-0015 but not evt-0012 and evt-0013, because a stream cannot know until more hits arrive [Observed] (results/ingest_output.txt, reproduce with ingest.py)).
* **What could go wrong**: ClickHouse Cloud is a third party running on AWS; if "must run on AWS" means AWS-native only, the fallback is self-hosted ClickHouse on EC2 (more ops). A hot tenant can overload one shard; mitigation is to partition by tenant plus visitor. The dedupe window misses retries older than 24 h.
* **With more time or money**: Managed Flink for richer real-time segments, a tested disaster-recovery region, and per-tenant cost dashboards.

## 2. Operating artifact
GitHub repo https://github.com/abdul-ohab/beat-claude-engineer-004:
* `detect_anomalies.py`: finds all 12 anomalies in the fixture by event id; `tests/` has 5 tests.
* `ingest.py`: prototype of the riskiest component (the ingest gate) with the zero-loss accounting check.
* `load_test.py`: 206,005 synthetic events with seeded problems [Observed].
* `cost_model.py`: sizing and cost, every input labeled, price sources listed.
* `DESIGN.md`: diagram and design detail. `results/`: saved output of every run.

## 3. Evidence log
| Claim | Evidence | Tier |
|---|---|---|
| All 12 [Observed] fixture anomalies found by id | detect_anomalies.py, results/detect_output.txt, tests/ | Tier 3 |
| Ingest gate loses nothing on fixture and 206,005 [Observed] events | ingest.py, load_test.py, results/ | Tier 3 |
| One process handles 153,765 [Observed] events/s locally | results/load_test_output.txt | Tier 3 |
| System costs about $4,600/month [Estimated] | cost_model.py, public price pages | Tier 2 |
| Architecture meets the 5 s [Assumed] target in production | Design reasoning only, not built | Tier 0 |
| Migration plan works | Plan only | Tier 0 |
I have not run this in production, so I claim no Tier 4 or Tier 5 evidence.

## 4. Number source labels
Every number above is labeled. [Observed] = measured by me from the fixture or my own runs (files in results/). [Estimated] = my calculation, shown in cost_model.py. [Benchmarked] = public AWS and ClickHouse price pages, checked 2026-12-17, URLs in cost_model.py. [Assumed] = my placeholder, or a figure given in the brief.

## 5. AI usage disclosure
* **Tool**: Claude (Anthropic), used as a coding and design assistant throughout.
* **What it did**: drafted detect_anomalies.py, ingest.py, load_test.py, cost_model.py, the tests, DESIGN.md and a first draft of this document; looked up current AWS and ClickHouse prices.
* **What I did**: set up the repo, ran every script on my own machine (all [Observed] numbers are from my runs), reviewed the outputs, and made the final call on what to submit. I caught the checksum mismatch on Windows and the broken diagram on GitHub myself, and checked that every number in the outputs matched this document.
* **What failed or changed**: (1) my first checksum did not match because Git on Windows converted the fixture to CRLF line endings; fixed with `.gitattributes`. (2) The first ingest draft treated any field called `name` as personal data and erased event names like `viewed_pricing`; caught in testing and narrowed to email, phone, contact and address. (3) The first diagram did not render on GitHub; simplified.
* **Known weak spots**: the 10x real-world slowdown and the ClickHouse size are assumptions, not measurements.

## 6. What breaks it (failure handling)
| Failure | How I detect it | Response |
|---|---|---|
| Kinesis throttling during a spike | Collector write errors, disk buffer size | Add shards; buffer drains automatically |
| Events lost between stages | `received ≠ sum of buckets` alarm per tenant/minute | Page on-call; replay from Kinesis |
| Quarantine suddenly grows | Quarantine rate alarm | Usually a new SDK format; add a translation rule |
| New bot pattern | Spike in one visitor's rate; dashboard anomalies | Tune thresholds; backfill flags from S3 |
| Old/new counts diverge in migration | Hourly comparison job | Automatic rollback trigger |
| Bad deletion | Audit log check | Deletions run only after human approval |

## 7. What stays human
* **Approving deletion requests** (evt-0017): verifying identity and deleting data cannot be undone, and a forged request could erase a customer's data.
* **Cut-over and rollback decisions** for each migration stage: they affect 500+ [Assumed] (from brief) customers' dashboards.
* **Releasing quarantined data** and adding new schema rules: a wrong rule silently corrupts analytics.
* **Changing bot and PII rules**: false positives hide real customers or leak personal data.

## Artifact access
Public repo, no login: https://github.com/abdul-ohab/beat-claude-engineer-004. Tested on Python 3.14 [Observed]; no extra packages except pytest for tests.
```
$ python detect_anomalies.py
$ python ingest.py
$ python load_test.py 200000
$ python cost_model.py
$ python -m pip install pytest && python -m pytest -q
```
