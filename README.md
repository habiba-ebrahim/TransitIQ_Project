# TransitIQ — Multi-City Public Transport Data Engineering Platform

Batch GTFS ingestion, Kafka streaming of (simulated) GTFS-Realtime delay events, dbt dimensional
modeling on SQL Server, a FastAPI control plane, Airflow orchestration and a live Streamlit + Plotly dashboard.
Cities: 1 Dubai · 2 Cairo · 3 France · 4 Hong Kong · 5 Brazil.

```
GTFS .txt ─► ingestion/loader.py ─► ods.* ─► dbt staging ─► dwh (7 dims incl. dim_date + facts)
producer.py / FastAPI ─► Kafka (transit.trip_updates, 3 partitions) ─► consumer.py ─► stream.trip_updates_raw
                                   └─ malformed ─► transit.trip_updates.dlq
stream.trip_updates_raw ─► stg_trip_updates ─► dwh.fact_trip_updates ─► semantic.agg_trip_delay_hourly ─► semantic.mart_* ─► Parquet ─► Streamlit
```

## Quick start

1. **SQL Server**: run `sql/setup.sql` (database, schemas, `ods.city`, `stream.trip_updates_raw`, `airflow_user` login).
   Full walk-through: `RUNBOOK.md`.
2. **Secrets**: `cp .env.example .env` and `cp airflow/.env.example airflow/.env`; fill in real values.
3. **Python env**: `python -m venv .venv && pip install -r requirements.txt`
4. **Kafka**: `docker compose -f streaming/docker-compose.yml up -d`
   (topics are created automatically; or run `python -m streaming.create_topic`).
5. **GTFS data**: put extracted feeds in `data/raw/<dubai|cairo|france|hong_kong|brazil>/*.txt`.
6. **Airflow**: `cd airflow && docker compose up -d --build` → http://localhost:8080
7. Trigger `transitiq_batch_pipeline` once (truncate → load → dbt staging → dims → facts → tests).
8. `transitiq_streaming_microbatch` runs every 2 min and triggers `transitiq_streamlit_plotly_dashboard`.
9. Dashboard: `streamlit run dashboard/streamlit_plotly_app.py` (re-renders every 5 s).
10. Optional API: `uvicorn api.main:app --port 8000` → Swagger at http://localhost:8000/docs

## Layers

| Schema | Contents | Rule |
|---|---|---|
| `ods`, `stream` | raw GTFS + raw Kafka events | untyped, no business logic |
| `staging` | typed dbt views | cleaning only |
| `dwh` | 7 conformed dims (incl. `dim_date`) + 3 facts | atomic grain, no aggregates |
| `semantic` | `agg_trip_delay_hourly` + 4 `mart_*` | built only from `dwh`; the only layer BI reads |

## DAGs

| DAG | Schedule | Flow |
|---|---|---|
| `transitiq_batch_pipeline` | manual | truncate → loader → dbt staging+tests → dims → batch facts → tests |
| `transitiq_streaming_microbatch` | every 2 min | producer → consumer `--drain` → dbt run → dbt test → trigger dashboard DAG |
| `transitiq_manual_stream_batch` | manual (params) | same as above with custom event/dup/late rates |
| `transitiq_streamlit_plotly_dashboard` | triggered | guard schema → hourly agg → refresh marts → export Parquet |
| `transitiq_dq_monitoring` | hourly | row-count reconciliation + streaming lag |

## Design notes

- Global IDs (`Egypt_123`) prevent cross-city key collisions; surrogate keys are 64-bit SHA2-256 prefixes.
- Delivery is at-least-once; the consumer commits SQL first, then Kafka offsets. `IGNORE_DUP_KEY` on `event_id`
  plus `delete+insert` incrementals make the result idempotent.
- Incremental `fact_trip_updates` filters on `received_at` (10-min overlap) so late events are not lost;
  the hourly aggregate recomputes the last 2 hours only.
- Dashboard freshness = Airflow micro-batch cadence (2 min) + 5 s UI refresh.

## Known limitations

- Telemetry is simulated (`streaming/producer.py`), not a live GTFS-RT feed.
- Missing dimension keys stay `NULL` (no `-1` unknown member yet).
- `fact_stop_times` is a full rebuild (~13 min on all five cities).
- FastAPI has no authentication; keep it bound to localhost.
- Single Kafka broker (replication factor 1).
