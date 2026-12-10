# What was fixed

## Critical
1. **Airflow DAGs had no task dependencies.** `transitiq_streaming_microbatch` now chains
   producer → consumer → dbt run → dbt test → `trigger_dashboard_refresh`; the dashboard DAG chains
   guard → agg → marts → Parquet and is `schedule=None` (triggered). The manual DAG also triggers it.
2. **Committed secrets.** `airflow/docker-compose.yml` reads everything from `airflow/.env`
   (`.env.example` provided; compose fails fast if a value is missing). `.user.yml` removed, `.gitignore` fixed.
   ➜ YOU MUST: rotate the old SQL password / Airflow admin login, and purge them from git history
   (`git filter-repo` or BFG), because old commits still contain them.

## Bugs
3. producer: handles `SIGINT` (flushes on Linux stop); stray `multiprocessing` import removed; creates topics on start.
4. consumer: `--drain` waits for partition assignment (no more premature exit); all-rejected batches are committed;
   malformed messages go to `transit.trip_updates.dlq` (dead-letter topic); SQL rollback on failure.
5. loader: DELETE + inserts in ONE transaction per file (rollback on failure); `FEED_VERSION` env var;
   paths resolved from the project root; duplicate header names rejected; Arabic comments translated.
6. Compose volume `../transitiq_dbt` → `../TransitIQ_dbt` (Linux/macOS).
7. Kafka: `KAFKA_NUM_PARTITIONS=3`, persistent volume, `GROUP_INITIAL_REBALANCE_DELAY_MS=0`,
   `streaming/create_topic.py` (idempotent, warns if an existing topic has the wrong partition count).
8. DQ DAG: fails only on data loss (`dwh < ods`); duplicates warn; connection always closed.
9. `requirements.txt` (root + airflow) completed.

## Spec/code alignment
- Dashboard now truly auto-refreshes (`st.fragment(run_every=5)`); duplicate app code embedded in the DAG removed
  (`dashboard/streamlit_plotly_app.py` is the single source of truth).
- `pct_late_over_5min` marts store 0–100 so the “%” labels are correct.
- API validates that the stop belongs to the trip (and sequence) before publishing.
- dbt: optional ODS tables declared in `source.yml`; warn-level singular test for the `fact_stop_times` grain.
- README added.

## Not changed (design backlog)
`-1` unknown dimension members, incremental `fact_stop_times`, API authentication, real GTFS-RT source, CI.
