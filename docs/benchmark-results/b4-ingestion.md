# B4 production ingestion comparison

Baseline: the original writer at 6b606c5, exported with git archive, loaded
from the exported src directory via PYTHONPATH. The new code uses the B4
production writer. SQLite 3.54.1, temporary file databases, one benchmark at a
time. These measurements are local and include all series and catalog writes.

## Processor through commit

400 messages per build. The wide case logs 32 layers × six metrics each, or
76,800 points. Six fresh builds per schema in two groups of three, old/new
then new/old. The small case logs one loss per message with three builds per
schema. The timer excludes request preparation and includes receipt checks
and commit. The runner verifies persisted counts and transaction counts.
Throughput uses observation count divided by median elapsed time.

| Points/message | Messages per batch | Commits | Old ms | B4 ms | Old points/s | B4 points/s | Throughput change |
|---:|---:|---:|---:|---:|---:|---:|
|192|1|400|2214.8|4727.6|34,675|16,245|-53.2%|
|192|51|8|1287.5|1213.9|59,652|63,267|+6.1%|
|1|1|400|754.7|1400.9|530|286|-46.1%|
|1|51|8|37.2|43.8|10,749|9,138|-15.0%|

The 51-message wide batches contain up to 9,792 observations. Each series
contributes just one summary upsert per transaction. Single-message flushes
pay for resolving series and updating summaries every step. The wide batched
time ranges overlap, so the median gain is uncertain.

Individual build times in milliseconds: (commit 6b606c5)

```text
192 points, batch 1,  before: 2589.8, 2123.2, 2161.0, 2268.7, 2140.4, 2276.3
192 points, batch 1,  after:  4679.2, 4319.8, 5127.4, 5285.0, 4776.1, 4186.4
192 points, batch 51, before: 1366.1, 1298.6, 1276.3, 1374.3, 1270.9, 1249.8
192 points, batch 51, after:  1522.0, 1300.4, 1217.4, 1195.7, 1210.4, 1143.6
1 points,   batch 1,  before: 1105.8, 754.7,  745.0
1 points,   batch 1,  after:  1452.0, 1400.9, 1267.8
1 points,   batch 51, before: 37.2,   39.8,   33.8
1 points,   batch 51, after:  49.4,   43.8,   39.1
```

## HTTP through commit

One five-second loopback trial per case, 192 metrics per request, 10 ms
collection window. All requests succeeded. Stored metric and receipt totals
matched acknowledgments. These are short trials, sensitive to scheduling.

| Route | Clients | Old points/s | B4 points/s | Change | Old p95 ms | B4 p95 ms |
|---|---:|---:|---:|---:|---:|---:|
|telemetry|1|7,735|6,747|-12.8%|29.4|37.2|
|metrics|1|7,574|6,940|-8.4%|28.8|35.7|
|telemetry|20|37,123|35,597|-4.1%|142.2|152.5|
|metrics|20|39,094|36,630|-6.3%|134.9|143.6|

## Writes and reads

Three builds per layout, two interleaved runs, 1,000 steps per run, 192
names per run, mixed sampling with late steps, duplicates and nonfinite
values.

**WRITE**:
A0 preserves the original table and insertion callback. Both layouts
use the same current receipt processor (`processor.py`). B4 uses the
production metadata and writer. Median write throughput fell from
67,165 to 59,400 points/s (−11.6%). The transaction counts and
generated input match across layouts.

**READ**:
Median of five-read medians: a 32-layer history fell from 52.43 to 18.17 ms,
one series from 15.62 to 0.81 ms. Near-head recovery went from 0.67 to 1.08 ms.
B4 read its maintained catalog in 0.42 ms. Its independent history-derived
summaries agreed. Database files after checkpoint measured 37.22 and 35.60 MiB.
The reconnect query used metric_cursor with a temporary ordering step.

## Reproduce

Run processor and HTTP commands on each revision with separate output paths.
Omit --attention-layers to reproduce the single-point case. Run the last two
commands on B4. The application runner also exercises full and paged legacy
history, concurrent readers and a writer tail.

```sh
uv run python scripts/benchmark_ingestion.py --messages 400 --attention-layers 32 --batch-sizes 1 51 --repeat 3
uv run python scripts/benchmark_http_ingestion.py --attention-layers 32 --concurrency 1 20 --window-ms 10 --seconds 5
uv run python scripts/benchmark_metric_storage.py --candidates A0 B4 --steps 1000 --runs 2 --layers 32 --metrics-per-layer 6 --mixed --read-repeat 5 --repeat 3
uv run python scripts/benchmark_application_metrics.py --candidates B4 --steps 500 --runs 2 --mixed --legacy-api --tail-steps 500
```
