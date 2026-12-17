"""Sizing and monthly cost model for the engineer-004 pipeline.

Every input carries a source label, as SCORING.md requires:
  [Brief]       stated in the challenge brief (treated as given)
  [Observed]    measured by me from the fixture or my own load test
  [Benchmarked] public price page, URL in SOURCES, checked 2026-12-17
  [Assumed]     my placeholder; change it and re-run

Run:  python cost_model.py
"""
import math
import os

HOURS = 730                                  # [Assumed] hours per month

# ---------------- Volume ----------------
EVENTS_PER_DAY = 50_000_000                  # [Brief]
SPIKE_MULTIPLIER = 10                        # [Brief] "10x traffic spikes"
PEAK_HOUR_FACTOR = 3                         # [Assumed] busiest hour vs daily average
FIXTURE = "data/event_sample.jsonl"
AVG_EVENT_BYTES = (os.path.getsize(FIXTURE) / 25) if os.path.exists(FIXTURE) else 230  # [Observed] 5,749 B / 25 lines
COMPRESSION = 8                              # [Assumed] columnar compression ratio for event data
RETENTION_MONTHS = 13                        # [Assumed] hot analytics retention

# ---------------- Prices (us-east-1) ----------------
KDS_SHARD_HOUR = 0.015                       # [Benchmarked] Kinesis provisioned shard-hour
KDS_RETENTION_SHARD_HOUR = 0.020             # [Benchmarked] extended retention to 7 days
KDS_PUT_UNIT_PER_M = 0.014                   # [Benchmarked] per million PUT payload units
KDS_RECORDS_PER_SHARD = 1000                 # [Benchmarked] write limit per shard per second
FARGATE_VCPU_HOUR = 0.0404784                # [Benchmarked] Fargate Linux/x86
FARGATE_GB_HOUR = 0.004446                   # [Benchmarked]
CH_UNIT_HOUR = 0.29846                       # [Benchmarked] ClickHouse Cloud Scale, 2 vCPU / 8 GiB
CH_STORAGE_TB_MONTH = 25.30                  # [Benchmarked]
VALKEY_R7G_LARGE_HOUR = 0.1402               # [Benchmarked] ElastiCache Valkey cache.r7g.large
S3_GB_MONTH = 0.023                          # [Benchmarked] S3 Standard
ALB_MONTH = 100                              # [Assumed] ALB hours + LCUs at this traffic
OBSERVABILITY_MONTH = 1000                   # [Assumed] CloudWatch metrics, logs, alarms
NETWORK_MONTH = 500                          # [Assumed] NAT, cross-AZ transfer
BUDGET = 50_000                              # [Brief]

# ---------------- Capacity ----------------
LOCAL_EVENTS_PER_SEC = 153_765               # [Observed] my load_test.py run, 1 process, no network
REAL_WORLD_SLOWDOWN = 10                     # [Assumed] network, serialization, writes to 3 sinks
HEADROOM = 1.5                               # [Assumed] safety margin over the spike

avg_eps = EVENTS_PER_DAY / 86_400
peak_eps = avg_eps * PEAK_HOUR_FACTOR
design_eps = peak_eps * SPIKE_MULTIPLIER * HEADROOM
raw_gb_day = EVENTS_PER_DAY * AVG_EVENT_BYTES / 1e9

shards = math.ceil(design_eps / KDS_RECORDS_PER_SHARD)
per_vcpu_eps = LOCAL_EVENTS_PER_SEC / REAL_WORLD_SLOWDOWN
consumer_vcpus = max(2, math.ceil(design_eps / per_vcpu_eps)) * 2     # x2 for multi-AZ redundancy
collector_vcpus = max(2, math.ceil(design_eps / per_vcpu_eps)) * 2
ch_units = 8                                 # [Assumed] 2 replicas x 4 units; validate with a load test
ch_tb = raw_gb_day * 30 * RETENTION_MONTHS / COMPRESSION / 1000
s3_gb = raw_gb_day * 30 * 12 / COMPRESSION   # one year of compressed raw archive

def fargate(vcpus, gb_per_vcpu=2):
    return vcpus * (FARGATE_VCPU_HOUR + gb_per_vcpu * FARGATE_GB_HOUR) * HOURS

costs = {
    "Collector (Fargate) + ALB": fargate(collector_vcpus) + ALB_MONTH,
    "Kinesis Data Streams": shards * (KDS_SHARD_HOUR + KDS_RETENTION_SHARD_HOUR) * HOURS
                            + EVENTS_PER_DAY * 30 / 1e6 * KDS_PUT_UNIT_PER_M,
    "Stream processors (Fargate)": fargate(consumer_vcpus),
    "ClickHouse Cloud (dashboards)": ch_units * CH_UNIT_HOUR * HOURS + ch_tb * CH_STORAGE_TB_MONTH,
    "Valkey (personalization state)": 2 * VALKEY_R7G_LARGE_HOUR * HOURS,
    "S3 raw archive (1 yr)": s3_gb * S3_GB_MONTH,
    "Observability": OBSERVABILITY_MONTH,
    "Network": NETWORK_MONTH,
}
total = sum(costs.values())

print("SIZING")
print(f"  average load        {avg_eps:>10,.0f} events/s   [Estimated from Brief]")
print(f"  busiest hour        {peak_eps:>10,.0f} events/s   [Estimated, x{PEAK_HOUR_FACTOR} Assumed]")
print(f"  design target       {design_eps:>10,.0f} events/s   [Estimated: peak x{SPIKE_MULTIPLIER} spike x{HEADROOM} headroom]")
print(f"  avg event size      {AVG_EVENT_BYTES:>10,.0f} bytes      [Observed, fixture]")
print(f"  raw data per day    {raw_gb_day:>10,.1f} GB         [Estimated]")
print(f"  Kinesis shards      {shards:>10}            [Estimated]")
print(f"  consumer vCPUs      {consumer_vcpus:>10}            [Estimated from Observed load test]")
print()
print("MONTHLY COST (us-east-1)")
for name, usd in costs.items():
    print(f"  {name:34} ${usd:>9,.0f}")
print(f"  {'TOTAL':34} ${total:>9,.0f}   [Estimated]")
print(f"  {'Budget ceiling':34} ${BUDGET:>9,.0f}   [Brief]")
print(f"  {'Share of budget used':34} {total / BUDGET:>9.0%}")
print(f"  {'Even at 3x my estimate':34} ${3 * total:>9,.0f}")
print()
print("SOURCES (checked 2026-12-17)")
for s in ["https://aws.amazon.com/kinesis/data-streams/pricing/",
          "https://aws.amazon.com/fargate/pricing/",
          "https://clickhouse.com/pricing",
          "https://aws.amazon.com/elasticache/pricing/",
          "https://aws.amazon.com/s3/pricing/"]:
    print("  " + s)
