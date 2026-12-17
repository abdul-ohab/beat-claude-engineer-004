# Pipeline design (engineer-004, Brief version: 2026-07)

## Diagram

```mermaid
flowchart LR
    SDK["JavaScript SDK<br/>(unchanged)"] -->|same hostname| ALB["ALB"]
    ALB --> COL["Collector<br/>ECS Fargate<br/>stamps received_at"]
    COL -->|"phase 0-2: copy"| OLD["Old pipeline<br/>(kept running)"]
    COL -->|"ack only after write"| KDS[("Kinesis Data Streams<br/>key: tenant + visitor<br/>7-day replay")]
    KDS --> GATE["Ingest gate<br/>ECS Fargate (ingest.py)<br/>validate, dedupe, redact, flag"]
    GATE -->|accepted| CH[("ClickHouse Cloud on AWS<br/>real-time dashboards")]
    GATE -->|accepted| VK[("Valkey<br/>per-visitor counters<br/>for personalization")]
    GATE -->|all raw + accepted| S3[("S3 Parquet<br/>tenant/date<br/>source of truth")]
    GATE -->|quarantined| Q[("S3 quarantine<br/>+ alarm")]
    GATE -->|privacy requests| PQ["SQS privacy queue<br/>-> verified deletion job"]
    S3 --> WH["Customer warehouses<br/>Snowflake / BigQuery"]
    CH --> DASH["Dashboards"]
    VK --> PERS["Personalization API"]
```

## Component choices (and what I rejected)

| Part | Choice | Rejected and why |
|---|---|---|
| Collector | Stateless containers on Fargate behind the existing hostname | API Gateway + Lambda: works, but cold starts and concurrency limits during spikes; less control over buffering |
| Stream | Kinesis Data Streams, provisioned, 7-day retention | MSK/Kafka: more to operate for 2 engineers. SQS: no ordered replay for several consumers |
| Processing | Ingest gate as a Kinesis consumer on Fargate | Managed Flink: stronger windowing, but a new skill for the team; revisit after MVP |
| Dashboards | ClickHouse Cloud (AWS region) | Redshift: not built for second-level ingest with many concurrent dashboard queries. Pinot/Druid: more to operate |
| Personalization state | Valkey counters with TTL | Querying ClickHouse per page view: too slow and costly for real-time decisions |
| Archive / export | S3 Parquet, partitioned by tenant and date | Exporting from ClickHouse directly: couples customer exports to dashboard load |

## Event structure

Every accepted event: `tenant_id, event_id, anonymous_id, user_id, type, client_ts, event_time (= received_at), properties, flags[]`.
Ordering uses server time, because the fixture shows client clocks off by 47 s (evt-0005), 65 min (evt-0006) and a year (evt-0016) [Observed].

## Identity stitching

An `identify` event links `anonymous_id` to `user_id` in an identity table (`tenant, anonymous_id, user_id, linked_at`).
Example from the fixture: anon-9f2 -> u-5511 at evt-0003, so evt-0001 and evt-0002 belong to u-5511.
Stitching happens at query time, not by rewriting old events. That keeps history unchanged and makes deletion simpler: delete one user's rows plus their identity links.

## Zero loss and 10x spikes

* Collector returns success to the SDK only after Kinesis confirms the write. If Kinesis throttles, the collector buffers to local disk and retries.
* Every event lands in exactly one bucket (accepted, duplicate, quarantined, privacy). Per tenant per minute, `received = sum of buckets` is checked and alarmed. Proven on the fixture and on 206,005 synthetic events [Observed, results/].
* Duplicates (evt-0002) are removed by `(tenant_id, event_id)` with a 24-hour window [Assumed].
* Sized for ~26,000 events/s, 27 shards [Estimated, cost_model.py]. Kinesis keeps 7 days, so any consumer bug can be replayed.
* Under overload, what degrades first: dashboard freshness (it can lag), never ingestion.

## Migration without breaking anything

1. **Shadow (weeks 1-6):** the new collector takes the existing hostname and copies every event to the old pipeline. Customers see no change.
2. **Compare (weeks 6-10):** per tenant per hour, compare old and new counts. Pass = difference under 0.5% for 7 days [Assumed], with every difference explained by known causes (duplicates, bots).
3. **Cut over per tenant (weeks 10-12):** a feature flag moves dashboards for 5 internal tenants, then 10%, 50%, 100%.
4. **Rollback:** flip the flag back. The old pipeline keeps receiving copies for 30 days after 100% [Assumed].
   Rollback trigger: count difference over 1% for an hour, or p95 event-to-dashboard over 5 s for 15 minutes [Assumed].

## Compliance

* Every table and S3 path starts with `tenant_id`. ClickHouse row policies enforce tenant separation.
* PII is redacted before storage (evt-0007).
* Deletion requests (evt-0017) leave the analytics stream and go to a separate queue. A person verifies identity and approves. The job deletes from ClickHouse, Valkey, S3 and the identity table, and writes an audit record.
