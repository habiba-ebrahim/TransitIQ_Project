# Semantic layer + dim_date: explanation and corrected specification

## 1. Did you misunderstand? No: the spec and code put them in `dwh`

In the original project, `agg_trip_delay_hourly` sat in `models/marts/` (schema `dwh`) and the three `mart_*` tables were
created by an Airflow Python task as `dwh.mart_*`. So the aggregate and the marts were **not** in a semantic layer.
They were mixed with the dimensions and facts. You were right to question it.

| | Where it was | Where it is now |
|---|---|---|
| `agg_trip_delay_hourly` | `dwh` | `semantic` |
| `mart_city_transit_overview`, `mart_route_performance`, `mart_hourly_delay_trends` | `dwh` (Airflow SQL `SELECT INTO`) | `semantic` (dbt models) |
| `mart_daily_delay_trends` | did not exist | `semantic` (new, uses `dim_date`) |

## 2. The layers (what belongs where)

```
ods / stream   raw, untyped            (loader, consumer)
   ▼
staging        typed + cleaned views   (dbt)
   ▼
dwh            ATOMIC + CONFORMED: 7 dimensions + 3 fact tables   (no aggregates, no KPIs)
   ▼
semantic       BUSINESS-READY: aggregates + marts, KPI definitions (dbt, built only from dwh)
   ▼
Parquet cache ─► Streamlit / Power BI
```

Why a separate semantic layer:
- **Different grain and purpose.** `dwh` keeps the lowest grain (one stop visit, one event) and is reusable for any question.
  `semantic` holds pre-aggregated, consumption-shaped tables that answer specific business questions quickly.
- **Safe to rebuild or drop.** Semantic tables can be deleted and recreated from `dwh` at any time. A fact table cannot.
- **One definition of each KPI.** `pct_late_over_5min`, "weighted average delay" and similar are defined once, in dbt, not in
  dashboard code or Airflow Python.
- **Clear access rule.** BI tools read only `semantic`. dbt enforces the direction: `semantic` models may `ref()` dwh,
  never the reverse.
- **Fixes the old Airflow hack.** The marts used to be built by a Python function that guessed column names. Now they are
  dbt models: versioned, tested, documented, and in the lineage graph.

Note: this is a *physical* semantic layer (a schema of business-ready tables). A *metrics* layer (dbt MetricFlow, a Power BI
semantic model) can be added on top later.

## 3. Corrected specification

### 6.1 Schema table: replace the `dwh` row and add `semantic`

| Schema | Architectural Role | Tables / Views Contained | Data Movement & Materialization |
|---|---|---|---|
| `dwh` | Conformed Galaxy Data Warehouse (atomic grain only) | **7 Conformed Dimensions:** `dim_city`, `dim_date`, `dim_agency`, `dim_route`, `dim_trip`, `dim_service`, `dim_stop`. **3 Fact Tables:** `fact_stop_times`, `fact_trips`, `fact_trip_updates` | Physical tables built by dbt Core using 64-bit SHA2_256 surrogate keys (`dim_date` uses a `yyyymmdd` smart key); static facts rebuild in full, the streaming fact runs incrementally. |
| `semantic` | Semantic layer: aggregates and BI marts | 1 Aggregate: `agg_trip_delay_hourly`. 4 BI Marts: `mart_city_transit_overview`, `mart_route_performance`, `mart_hourly_delay_trends`, `mart_daily_delay_trends` | Built by dbt Core **only from `dwh`**. The aggregate is incremental (last 2 hours rebuilt); marts are rebuilt as tables on every dashboard DAG run and exported to Parquet. |

### 6.4 C. Corrected "Semantic Layer: Aggregates & BI Marts" table

| Table | Column | Data Type | Key | Nullable | Description |
|---|---|---|---|---|---|
| `semantic.agg_trip_delay_hourly` | `agg_key` | BIGINT | PK | NOT NULL | 64-bit hash of `city_key\|route_key\|event_hour`. |
| `semantic.agg_trip_delay_hourly` | `city_key`, `route_key`, `event_hour` | INT, BIGINT, DATETIME | FK / Grain | NN / NULL | Hourly route-level grain (last 2 hours rebuilt on each run). |
| `semantic.agg_trip_delay_hourly` | `event_date_key` | INT | FK → `dwh.dim_date` | NOT NULL | Calendar day of `event_hour` (`yyyymmdd`; `-1` = unknown). |
| `semantic.agg_trip_delay_hourly` | `events`, `skipped_stops`, `avg_delay_seconds`, `max_delay_seconds`, `pct_late_over_5min` | INT, FLOAT | Measure | NN / NULL | Event volume, skipped stops, mean/max delay, and the **ratio** (0–1) of delays > 300 s. |
| `semantic.mart_city_transit_overview` | `city_key`, `city_name` | INT, NVARCHAR | Grain | NOT NULL | One row per city: routes, stops, trips, stream events, delay KPIs (event-weighted), `avg_pct_late_over_5min` as **0–100**. |
| `semantic.mart_route_performance` | `route_key`, `city_name`, route attributes | BIGINT, NVARCHAR | Grain | NOT NULL | One row per route: scheduled trips, avg stops/trip, avg duration (min), stream events, delay KPIs, `pct_late_over_5min` as 0–100. |
| `semantic.mart_hourly_delay_trends` | `event_hour`, `event_date`, `day_name`, `is_weekend_fri_sat` + measures | DATETIME, DATE, … | Grain | NOT NULL | Hourly trend per city/route, enriched from `dim_date`. |
| `semantic.mart_daily_delay_trends` | `event_date`, `city_name`, `day_name`, weekend flags, `year_month` + measures | DATE, … | Grain | NOT NULL | Daily trend per city, computed from `fact_trip_updates` (exact, not re-aggregated). |

Also fix the sentence in 6.3: *"Three BI marts… refreshed by Airflow"* → *"Four BI marts in the `semantic` schema, built by dbt (`tag:bi_mart`)
and exported to Parquet by Airflow."* And in 3.2: `dwh` = *"7 conformed dimensions and 3 fact tables"*; add *"`semantic` (1 hourly aggregate and 4 BI marts)"*.

### New data-dictionary rows for `dim_date` (add to 6.4 A)

| Table | Column | Data Type | Key | Nullable | Description |
|---|---|---|---|---|---|
| `dim_date` | `date_key` | INT | PK | NOT NULL | Smart key `yyyymmdd` (e.g. 20261202). `-1` = Unknown member. |
| `dim_date` | `full_date` | DATE | BK | NULL (only the -1 row) | Calendar date. Range set by dbt vars `date_start`/`date_end` (2020-01-01 to 2035-12-31). |
| `dim_date` | `day_of_month`, `day_of_year`, `iso_day_of_week` | INT | Attr | NULL | `iso_day_of_week`: 1 = Monday … 7 = Sunday. |
| `dim_date` | `day_name`, `day_name_short` | VARCHAR | Attr | NOT NULL | Language-independent names (computed, not `DATENAME`). |
| `dim_date` | `is_weekend_fri_sat`, `is_weekend_sat_sun` | INT (0/1) | Attr | NULL | Two weekend conventions, because the five cities differ (see limitation below). |
| `dim_date` | `iso_week`, `week_start_date` | INT, DATE | Attr | NULL | ISO week number; the Monday of that week. |
| `dim_date` | `month_number`, `month_name`, `month_name_short`, `month_start_date`, `month_end_date` | INT, VARCHAR, DATE | Attr | NULL | Month attributes. |
| `dim_date` | `quarter_number`, `quarter_name`, `year_number`, `year_month`, `year_month_key` | INT, VARCHAR | Attr | NULL | `year_month` = `2026-12`, `year_month_key` = `202612` (for sorting). |
| `dim_date` | `is_month_start`, `is_month_end` | INT (0/1) | Attr | NULL | Period-boundary flags. |

### Changes to existing tables

| Table | New column | Meaning |
|---|---|---|
| `dwh.fact_trip_updates` | `service_date_key` (FK → `dim_date`) | Operating day of the trip. |
| `dwh.fact_trip_updates` | `event_date_key` (FK → `dim_date`) | UTC day of the event. |
| `dwh.dim_service` | `start_date_key`, `end_date_key` (FK → `dim_date`) | Role-playing date: service validity window. |

`fact_stop_times` and `fact_trips` get no date key: a GTFS schedule is a *pattern* (via `dim_service`), not a dated event.
Use `dim_service` start/end dates to relate schedules to calendar days.

### Galaxy schema figure (4A/4B/4C)

- Add a **7th conformed dimension, `dim_date`**, in the centre.
- Draw N:1 lines from `fact_trip_updates` (two: `service_date_key`, `event_date_key`) and from `dim_service` (two: `start_date_key`, `end_date_key`) to `dim_date`.
- Remove `agg_trip_delay_hourly` and `mart_*` from the `dwh` figure; show them in a new **Semantic layer** box (purple) below, fed by `dwh`.
- Lineage figure 5: insert a column **"3b. SEMANTIC LAYER"** between "Galaxy DWH" and "Serving / BI".

### Limitations to state

- `dim_date` is city-agnostic. Weekends differ by city and over time (Egypt: Fri/Sat; UAE moved to Sat/Sun in 2022), so both flags exist; a per-city
  weekend or public-holiday table is a future `bridge_city_date` (your `ods.city_holidays` table is a ready source).
- Events are bucketed by **UTC** day. A local-time day for Cairo/Dubai would need a time-zone conversion in the fact.
- `fact_trip_updates` has `-1` for dates, but the other dimension keys still use `NULL` for missing values (backlog item).

## 4. How to apply

1. Run `sql/migrate_semantic_layer.sql` once in SSMS (drops the old `dwh.agg_*` / `dwh.mart_*`, creates the `semantic` schema).
2. From `TransitIQ_dbt/`:
   ```bash
   dbt run  --select dim_date dim_service
   dbt run  --full-refresh --select fact_trip_updates     # backfills the two new date keys (raw events are never deleted)
   dbt run  --select agg_trip_delay_hourly tag:bi_mart
   dbt test
   ```
3. In Airflow, the `transitiq_streamlit_plotly_dashboard` DAG now runs `dbt run --select tag:bi_mart`, `dbt test --select semantic`, then exports
   the four marts to Parquet. The batch DAG builds `dim_date` with the other dimensions.
