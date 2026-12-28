# Dashboard measurements

See the [B1 catalog ordering comparison](catalog-order.md) for updated write costs. Earlier reports used highest ID for summaries.
The [production B4 comparison](b4-ingestion.md) measures the schema switch against the original writer over SQLite and HTTP.

B4 is the production layout for multi-run recovery. Keep global observation IDs for
recovery. Use the catalog for tile discovery and raw columns for short ranges.
For long ranges, request first, minimum, maximum and last per bucket (M4)
with separate nonfinite annotations. Requery the visible range on zoom.

## What each database creates

All layouts include experiment, run, ingestion_receipt and metric.
metric_series maps a run and name to an integer. metric_catalog caches summaries
updated with writes. metric_id_allocator reserves global IDs inside the transaction.
“Clustered” means D0, D1 and D2 store the points themselves in series, step, ID
order using WITHOUT ROWID. They also need a unique ID index for recovery.
A covering index carries the values needed to answer history from the index alone.

| ID | Identity on metric | Primary key | Extra history index | Extra cursor index | Series table | ID allocator | Catalog |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A0 | run_id, name | id | — | — | no | no | no |
| A1 | run_id, name | id | run_id, name, step, id | run_id, id | no | no | no |
| A2 | run_id, name | id | run_id, name, step, id, value, nonfinite | run_id, id | no | no | no |
| B0 | series_id | id | — | — | yes | no | no |
| B1 | series_id | id | series_id, step | series_id, id | yes | no | no |
| B2 | series_id | id | series_id, step, id | series_id, id | yes | no | no |
| B3 | series_id | id | series_id, step, id, value, nonfinite | series_id, id | yes | no | no |
| B4 | series_id | id | series_id, step, id, value, nonfinite | series_id, id | yes | no | yes |
| C1 | series_id, run_id | id | series_id, step, id, value, nonfinite | run_id, id | yes | no | no |
| D0 | series_id | series_id, step, id | — | — | yes | yes | no |
| D1 | series_id | series_id, step, id | — | series_id, id | yes | yes | no |
| D2 | series_id | series_id, step, id | — | — | yes | yes | yes |

## Reconnect under concurrent writes

[Raw results](reconnect.json). One temporary SQLite WAL database per case.
Each run has 32 layers × six metrics, 64 initial steps and 64 additional steps
written round-robin through one board writer with 16 requests per transaction.
One reader alternates the first 500 observations and a moving 500-row page
starting three complete steps behind the latest complete round. Every ID is
checked against the expected sequence. Each read releases its transaction.
Times cover SQLAlchemy query creation through fetching, excluding cursor setup,
validation, HTTP and encoding. Values are median / p95 in milliseconds.

| Runs | B4 near head | D2 near head | B4 first page | D2 first page |
|---:|---:|---:|---:|---:|
|1|4.86 / 28.46|4.73 / 18.65|4.65 / 34.21|3.87 / 25.95|
|4|3.11 / 20.20|5.40 / 20.12|3.25 / 17.85|6.07 / 21.09|
|16|3.56 / 19.09|11.01 / 41.30|5.61 / 24.77|6.10 / 26.46|
|64|3.59 / 20.69|36.46 / 67.09|6.10 / 24.97|18.87 / 27.69|

Prefer B4 when many runs share a database. Its per-series cursor index can
skip unrelated runs. D2's global ID path encounters 63 unrelated blocks of 192
points between consecutive blocks at 64 runs. D2 retains its storage advantage
and delivered 19,224 versus 11,990 points/s including generation at 64 runs.
The reader loops continuously, so faster reads increase the load on the writer.
One build per case, only 10–11 samples per query at one run, growing total
database size and short histories limit extrapolation. The first page is a
repeated hot read. Full multi-page recovery requires a separate measurement.

```sh
uv run python scripts/benchmark_reconnect.py --steps 64 --tail 64 --output docs/benchmark-results/reconnect.json
```

## B4 versus D2 with identical catalogs

[Raw measurements, schemas and query plans](catalog-10k.json). One dense run per
database, seed 42, 10,000 steps × 32 layers × six metrics, 1,920,000 observations
in 197 transactions. Each maintained catalog matched the summaries derived
from all observations. Read times are medians of five warm queries.

| Measurement | B4 | D2 (D0 with catalog) |
|---|---:|---:|
| Database MiB |181.88|133.57|
| Writer points/s |67,953|70,043|
| Transaction p95 ms |179.10|174.43|
| Single series, 10,000 points ms |7.551|6.894|
| Single series, 100 points ms |0.186|0.203|
| Family, 320,000 points ms |225.21|226.47|
| 32 separate queries combined ms |230.62|176.70|
| Maintained catalog, 192 series ms |0.320|0.331|
| Recompute catalog ms |1,201.35|204.55|
| First 500 recovery rows ms |0.701|0.854|
| Near-head 500 recovery rows ms |1.336|0.967|

D2 wins on single-run storage. It saves 26.6% of database space with similar
family latency. Its unique ID index serves the recovery query directly. B4's
plan merges per-series results with a temporary sort. D2 needs transactional
ID allocation, so test rollback and retries before migration. One build each
cannot establish a repeatable throughput advantage. See the concurrent sweep above for interleaved runs.
The separate-query result excludes HTTP and JSON overhead.

```sh
uv run python scripts/benchmark_metric_storage.py --steps 10000 --runs 1 --layers 32 --metrics-per-layer 6 --candidates B4 D2 --read-repeat 5 --fresh-read --output docs/benchmark-results/catalog-10k.json
```

## Original 11-layout comparison

Two independent builds per layout, each with two runs of 1,000 steps × 32 layers
× six metrics (384,000 observations). Median of build results, five timed warm
reads per query. Writer throughput excludes request preparation. Family means
32 layers of one metric. [Storage data and actual SQL](storage.json)

| Layout | Points/s | MiB | One series ms | Family ms | Near-head cursor ms | Derived catalog ms |
|---|---:|---:|---:|---:|---:|---:|
| A0 |71984|38.89|15.52|53.19|0.65|70.64|
| A1 |55284|86.55|1.11|35.78|0.65|63.33|
| A2 |57385|90.74|0.89|21.19|0.64|19.49|
| B0 |95645|19.43|10.18|38.67|0.64|62.03|
| B1 |73702|31.54|0.90|31.25|0.96|76.00|
| B2 |69442|33.16|0.97|36.61|1.15|90.47|
| B3 |65088|37.27|0.73|22.74|1.35|40.01|
| B4 |65549|37.29|0.77|20.38|1.11|41.37|
| C1 |66353|62.44|0.70|22.25|0.65|118.11|
| D0 |65211|27.62|0.74|20.79|1.12|39.66|
| D1 |53403|33.55|1.00|22.99|1.11|43.56|

B4 read its maintained catalog in **0.48 ms**. B3 isolates the cost of
maintaining it. Two builds cannot resolve small write differences. B1 is
the simpler fallback if write speed dominates. D0 saves 9.67 MiB over B4
and the larger comparison below includes the catalog on both sides. D1’s extra
index gave little cursor benefit. C1 buys 0.46 ms at the head for 25.15 MiB.
B4 took 22.65 ms for 32 separate queries versus 20.38 ms together. Measure
HTTP overhead once a family endpoint exists.

## Large histories

B4, one mixed run of 10,000 steps, 32 series, full range, target 500 per
series. Median query plus transform over three reads. JSON encoding is timed
separately. [History measurements](history.json)

| Method | ms | Uncompressed bytes |
|---|---:|---:|
| Raw rows |234|24,099,804|
| Raw columns |237|10,004,836|
| Python M4 |348|448,270|
| SQLite grouped M4 |416|448,270|
| SQLite window M4 |851|448,270|

Python M4 trades 111 ms of extra processing against raw columns for a 95.5%
smaller payload. Use a point budget per visible series and measure browser
latency before picking the cutoff. The [application run](application.json)
exercises A0, B4 and D1 with 500 mixed steps and concurrent ingestion.
Only A0 supports the existing ORM route directly.

## Current ingestion

Median throughput for 100 requests of 192 points across three trials was
35,620 points/s for individual commits, 63,823 at batch size 51 and 59,252
at 200. Keep batching and the current transaction cap. [Processor](processor.json)

At 20 concurrent clients the 10 ms window delivered 186 telemetry and 212
compact metric requests/s with zero errors on loopback. Three seconds per
case measures short bursts. Only the existing production schema was served.
[HTTP measurements](http.json)

## Reproduce from the repository root

See the [strategy and function guide](../PERFORMANCE_BENCHMARK_PLAN.md)
for fixture generation, timing boundaries and correctness checks.

```sh
uv run python scripts/benchmark_metric_storage.py --steps 1000 --runs 2 --repeat 2 --read-repeat 5 --fresh-read --candidates A0 A1 A2 B0 B1 B2 B3 B4 C1 D0 D1 --output docs/benchmark-results/storage.json
uv run python scripts/benchmark_history_reads.py --candidate B4 --steps 10000 --mixed --targets 500 2000 --series-counts 1 32 --repeat 3 --zoom --sqlite-grouped --output docs/benchmark-results/history.json
uv run python scripts/benchmark_application_metrics.py --steps 500 --mixed --legacy-api --reduction --target 100 --tail-steps 1000 --read-repeat 3 --candidates A0 B4 D1 --output docs/benchmark-results/application.json
uv run python scripts/benchmark_ingestion.py --messages 100 --attention-layers 32 --batch-sizes 1 51 200 --repeat 3 --output docs/benchmark-results/processor.json
uv run python scripts/benchmark_http_ingestion.py --attention-layers 32 --seconds 3 --concurrency 1 20 --window-ms 10 --output docs/benchmark-results/http.json
```
