# Task 5 — Automation: results

The bundle in this folder (`databricks.yml` + `resources/sarathi_pipeline.job.yml` + `src/`) defines the job
**sarathi_pipeline** (deployed as `[dev sakshijain_gdscpoornima] sarathi_pipeline`, job id 1122874247794629).

## Job structure

```
ingest_events  ->  trusted_layer  ->  quality_check  ->  driver_history  ->  business_model
(01 stage +         (02_silver)      (2% gate: stops      (03_driver_         (04_gold_business_model,
 Auto Loader into                     the run when          history)             catalog + reference_date
 bronze.events)                       unreadable+rejected                         widgets)
                                      > 2% of delivery)
                                                                                      |
audit_run (run_if ALL_DONE: appends the run to <catalog>.operation.delivery_audit) <-----+
```

* **Job parameters** (flow into every task notebook's widgets by name):
  * `catalog` (default `sarathi`)
  * `reference_date` (default `2026-11-30`) — as-at date for the business model
  * `delivery_number` (default `1`) — the event delivery to process (1, 2, 3, …)
* **Quality check**: `quality_check` raises when unreadable + rejected events together exceed 2% of the events in
  the delivery (bronze rows of `shipment_events_batch_NN.json`), which stops the run before driver history and
  the business model. `audit_run` still executes (`run_if: ALL_DONE`) so the stopped run is audited with
  `quality_check = FAIL`.
* **Retries and time limits** on every task (e.g. 30–60 min timeouts, `max_retries` 1–2 with retry intervals,
  `retry_on_timeout: true`), `max_concurrent_runs: 1`, serverless job compute.
* **Audit**: each run appends delivery number, row counts and check result to `sarathi.operation.delivery_audit`.

## Runs performed (2026-12-17, in order)

| # | delivery_number | reference_date | run id | result |
|---|-----------------|----------------|--------|--------|
| 1 | 1 | 2026-11-10 | 857226891056251 | SUCCESS |
| 2 | 2 | 2026-11-20 | 1019453066684744 | SUCCESS |
| 3 | 3 | 2026-11-30 | 991147195400072 | SUCCESS |
| 4 | 3 (again) | 2026-11-30 | 65533028292281 | SUCCESS — idempotent re-run |

## `sarathi.operation.delivery_audit` after the four runs

| audit_ts | delivery | reference_date | events in delivery | unreadable | rejected | reject rate | check | rows ingested (run) | bronze total | silver tracking events | silver quarantine | gold driver versions | gold fact shipments | gold fact events | delivered |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-17 11:06:25 | 1 | 2026-11-10 | 1102 | 1 | 3 | 0.36% | PASS | 1102 | 1102 | 1094 | 4 | 52 | 497 | 1094 | 134 |
| 2026-12-17 11:11:14 | 2 | 2026-11-20 | 1212 | 1 | 4 | 0.41% | PASS | 1212 | 2314 | 2298 | 9 | 52 | 497 | 2298 | 313 |
| 2026-12-17 11:17:37 | 3 | 2026-11-30 | 1157 | 1 | 16 | 1.47% | PASS | 1157 | 3471 | 3430 | 26 | 52 | 497 | 3430 | 483 |
| 2026-12-17 11:23:06 | 3 again | 2026-11-30 | 1157 | 1 | 16 | 1.47% | PASS | 0 | 3471 | 3430 | 26 | 52 | 497 | 3430 | 483 |

All deliveries pass the 2% gate. The delivery-3 re-run ingested **0 rows** (Auto Loader checkpoint skips the
already-committed file) and every table stayed identical — the pipeline is idempotent per delivery.

`operation.ingestion_log` rows for the four runs (`pipeline_name = 'delivery_ingest'`):
1102 rows / 1 file, 1212 rows / 1 file, 1157 rows / 1 file, 0 rows / 0 files — all `SUCCESS`.

## History of the trusted table `silver.tracking_events` across those runs

`DESCRIBE HISTORY sarathi.silver.tracking_events` (the task rebuilds the table per run):

| version | operation | timestamp | rows after (audit) |
|---|---|---|---|
| 0 | CREATE OR REPLACE TABLE AS SELECT | 2026-12-17 09:05:13 | (Task 2 original build, 3430 rows over all 3 deliveries) |
| 1 | CREATE OR REPLACE TABLE AS SELECT | 2026-12-17 11:04:09 | 1094 (delivery 1) |
| 2 | CREATE OR REPLACE TABLE AS SELECT | 2026-12-17 11:09:15 | 2298 (deliveries 1+2) |
| 3 | CREATE OR REPLACE TABLE AS SELECT | 2026-12-17 11:15:42 | 3430 (deliveries 1+2+3) |
| 4 | CREATE OR REPLACE TABLE AS SELECT | 2026-12-17 11:21:13 | 3430 (delivery 3 again — unchanged) |

The trusted table grows with each delivery (1094 → 2298 → 3430) and is unchanged by the repeat run, matching the
audit table's `silver_tracking_events` column row by row.

## Final state equals the pre-automation state

bronze.events 3471 · silver.tracking_events 3430 · quarantine 26 · silver.shipments 497 · gold.drivers 52 versions ·
fact_tracking_events 3430 · delivered 483 (on-time rate 0.6211, first-attempt 0.7971, expected freight INR 382,707 —
identical to the Task 4 values). `operation.driver_change_runs` still has 3 rows: the driver-history task
re-detected the already-applied change files and changed nothing.
