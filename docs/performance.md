# Sentinel performance and acceptance

The earlier S3 bursts offered up to 1,000 submissions/s, but they were short and the API and analytical pipeline drained after the submission window. To check whether the roughly 100/s result behaved like a sustained ceiling, the hosted optimization workflow offers 120/s for 180 seconds with 32 concurrent requests on an isolated S3 stack. Each trial verifies all payment UUIDs and exact amounts in ClickHouse.

## What is timed

- PostgreSQL phases come from the API's Server-Timing header. The timings split connection acquisition, SQL work, and transaction commit. Client HTTP latency includes application dispatch and other time outside these phases.
- Spark profiles the Bronze and Silver merges, Gold recomputation, and ClickHouse delivery. The ClickHouse phase includes fetching rows from Spark, encoding and submitting them through HTTP. It is not a server-only insert timer.
- Visibility is assessed by polling ClickHouse at 250 ms intervals in bounded batches of pending UUIDs. Per-payment visibility starts at actual HTTP submission, after a concurrency slot is available. Separate elapsed-rate metrics include time to submit or drain the entire test.
- Docker CPU and memory are sampled roughly every 10–13 seconds during warm-up, load and drain. They cover containers. The host Spark driver is outside these resource samples. Kafka lag is the latest available offset sample at a completed Spark trigger boundary, not a continuous maximum.
- The jobs used separate hosted runners and independent synthetic streams with matched workload shape. A single trial per version cannot isolate runner variability or establish maximum capacity.

## Code changes

The PostgreSQL path returns the inserted payment without a second read, checks existing data only on conflict, and inserts related dimensions in one SQL statement inside the same transaction. Application retries still return the stored response or reject mismatched data.

The driver reuses decoded batches without changing replay keys. The tuned Gold phase resolves touched rows from durable Silver, limits Gold source reads to the affected event time range, and reuses canonical rows for ClickHouse. This preserves snapshot and retry behavior and keeps the 10-second default trigger. Legacy serving rows derive customer from account. Optional merchant and device enrichment is available for newly canonicalized CDC rows.

The first candidate included a three-second trigger and regressed the measured run despite fewer database requests. Its results are retained as evidence. The runtime samples ranked Gold recomputation ahead of the other timed Spark commit phases. The measurements do not prove that PostgreSQL was saturated or that trigger frequency alone caused the regression.

## Verified results

| Hosted S3 version | Achieved HTTP payments/s | Visible payments/s | HTTP p95 | Visibility p95 | Sampled Spark trigger median |
|---|---:|---:|---:|---:|---:|
| Baseline | 120.00 | 112.70 | 215.62 ms | 19.91 s | 10.03 s |
| First candidate, rejected | 83.88 | 80.34 | 1,038.32 ms | 23.35 s | 10.56 s |
| Tuned candidate | 119.93 | 114.87 | 322.66 ms | 17.72 s | 5.97 s |

All three trials reconciled 21,600/21,600 payment IDs with exact amounts. The tuned run reconciled 6,985,958,745 paise. The observed visibility p95 decreased by 11.0% from baseline while HTTP p95 increased by 49.6%. The tuned API p50 remained 8.76 ms versus 8.90 ms. Both baseline and tuned API throughput were close to the offered rate, so the test does not identify a capacity ceiling.

Tuned PostgreSQL p95 was 1.93 ms acquisition, 3.74 ms SQL and 2.16 ms commit. These are independent percentiles, so they cannot be subtracted from the HTTP p95 as if they represented the same request. Tuned batch phase medians outside the first batch were 1.56 s Bronze, 1.02 s Silver, 2.75 s Gold and 0.31 s ClickHouse delivery including Spark row fetch. Gold remained the largest timed stage. The first candidate had 4.01 s median Gold and 1.33 s median delivery. Baseline per-phase timings were unavailable.

Sampled Kafka lag was zero at the captured batch boundaries in the baseline and tuned runs. Median sampled API container CPU was 22.70% versus 22.78%, and database CPU was 7.68% versus 8.55%. Maximum sampled API memory was 57.39 MiB versus 57.70 MiB and PostgreSQL memory was 59.95 MiB versus 62.80 MiB. These are sample maxima, not instantaneous peaks. The full report includes the other containers and latency quantiles.

See [the machine-readable comparison](../reports/optimization-ci.json), the [baseline and first candidate run](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47259328636), and the [tuned run](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47260519173). To summarize downloaded workflow ZIPs, run `python scripts/summarize_profiles.py path/to/profile-baseline.zip path/to/profile-candidate.zip`.

## Owner-executed Windows acceptance

| Environment and workload | HTTP payments/s | Visible payments/s | HTTP p95 | Visibility p95 | Exact reconciliation |
|---|---:|---:|---:|---:|---:|
| Windows/WSL2 filesystem Iceberg, 20/s for 30 s | 20.03 | 15.97 | 15.07 ms | 14.42 s | 600 IDs, 145,340,627 paise |
| Windows/WSL2 filesystem Iceberg, 100/s for 180 s | 99.93 | 96.04 | 271.16 ms | 14.86 s | 18,000 IDs, 5,718,021,949 paise |
| Hosted Linux and S3-compatible Iceberg, tuned, 120/s for 180 s | 119.93 | 114.87 | 322.66 ms | 17.72 s | 21,600 IDs, 6,985,958,745 paise |

Use these as separate operating points. Hardware, storage, load rate, and workloads differ. The Windows samples do not establish a local-vs-hosted speedup or a maximum sustainable rate. Windows PostgreSQL p95 timings were 26.179 ms acquiring a connection, 24.727 ms for SQL and 9.912 ms for commit. These are independent quantiles.

After the Windows run, the owner reported 3.6 GiB WSL memory used out of the reported 4.0 GiB and 7.5 MiB of 2 GiB swap used. Container figures were captured after the load drained. They describe the snapshot rather than peak demand. The local evidence covers the filesystem deployment. S3 replay and the monitoring profile have hosted evidence.

[Hardware and resource snapshot](../reports/windows-environment.json) · [Exact smoke results](../reports/windows-smoke.json) · [Exact sustained results](../reports/windows-profile.json)
