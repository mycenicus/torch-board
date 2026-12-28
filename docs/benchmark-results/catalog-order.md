# B1 · Catalog ordering and write throughput

The original storage reports used highest ID. B1 selects the largest (step, ID)
per series while counting every observation. The recovery cursor remains ID-based.

| Workload | Order | Points/s in execution order |
|---|---|---|
| dense | id | 57212, 63055, 64962, 63903 |
| dense | step_id | 59235, 64751, 61150, 58264 |
| mixed | id | 56750, 57576, 57112, 60499 |
| mixed | step_id | 48996, 53406, 57508, 53823 |

| Workload | Points per build | Old points/s | New points/s | Change | Median writer seconds before → after |
|---|---:|---:|---:|---:|---:|
| Dense |384,000|63,479|60,192|−5.2%|6.050 → 6.381|
| Mixed |364,682|57,344|53,614|−6.5%|6.360 → 6.802|

Four fresh file-backed SQLite builds per cell, separate processes, sequential
execution with alternating versions. The baseline scripts were copied before
editing from 6b606c5. Exploratory builds using an intermediate comparison were
excluded. Throughput is the median of per-build observations divided by time
inside persist_metrics including commit. Request generation and subsequent
verification queries are outside that timer. Dense uses 40 transactions and
mixed uses 57, including late steps, gaps, duplicate steps and nonfinite values.
Compare within each row. The ranges overlap and four builds give a rough estimate.

Maintained catalog reads for 192 series took 0.578 ms dense and 0.585 ms mixed
after B1 (median of three-read medians). Rebuilding from history with the
independent window query took 500 and 465 ms respectively. This query checks
the writer after population. It does not run per flush.

Run the following four times per revision, adding --mixed for the second workload
and choosing a distinct output file each time. Use the same environment and
seed 42 for both revisions.

```sh
uv run python scripts/benchmark_metric_storage.py --candidates B4 --steps 1000 --runs 2 --layers 32 --metrics-per-layer 6 --read-repeat 3 --output /tmp/b4-build.json
```
