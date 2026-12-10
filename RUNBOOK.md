# TransitIQ: step-by-step runbook (Windows / PowerShell)

Pick your starting point:
- **Path A, you already have a working TransitIQ database** (GTFS loaded, dbt run before): do steps 0, 1, 2A, 3, 4, 5, 6A, 7, 8, 9, 10.
- **Path B, brand-new machine or empty database**: do steps 0, 1, 2B, 3, 4, 5, 6B, 7, 8, 9, 10.

All commands run from the project root unless a `cd` is shown.

---

## Step 0. Protect yourself first (5 min)
The old SQL password (`TransitIQ_Airflow_2026!`) and the Airflow secret/admin login were committed to GitHub.
1. In SSMS run: `ALTER LOGIN airflow_user WITH PASSWORD = N'a-new-strong-password';` (skip if the login does not exist yet).
2. Keep that new password for step 3.

## Step 1. Put the new code in your repo
```powershell
cd path\to\TransitIQ_Project-main
git checkout -b v3-fixes
# unzip TransitIQ_Project-v3.zip somewhere, then copy ITS CONTENTS over your repo folder (overwrite all)
git rm -r --cached "dbt Docs_files" "dbt Docs.html" TransitIQ_dbt/.user.yml 2>$null
git status          # review: .env must NOT appear; dbt Docs files are now untracked
```
Do NOT commit yet. Finish steps 2-9 first, so you only push code that works.

## Step 2A. Existing database: migrate to the semantic layer
In SSMS (database `TransitIQ`) run **`sql/migrate_semantic_layer.sql`** once.
It drops the old `dwh.agg_trip_delay_hourly` / `dwh.mart_*` and creates the `semantic` schema.

## Step 2B. New database
1. SSMS: enable mixed authentication: right-click server > Properties > Security > "SQL Server and Windows authentication", then restart the SQL Server service.
2. SQL Server Configuration Manager: Network Configuration > Protocols > enable **TCP/IP**, port **1433**, restart the service. Allow TCP 1433 in Windows Firewall (Docker reaches SQL Server through `host.docker.internal`).
3. Open **`sql/setup.sql`**, replace `CHANGE_ME_STRONG_PASSWORD` with your new password, run it. It creates the database, the `ods`/`stream`/`semantic` schemas, `ods.city`, `stream.trip_updates_raw` and `airflow_user`.

## Step 3. Secrets
```powershell
copy .env.example .env                 # host scripts (loader/producer/consumer/API). Leave DB_USER/DB_PASSWORD empty for Windows login
copy airflow\.env.example airflow\.env
notepad airflow\.env
```
In `airflow\.env` set: `DB_PASSWORD` (same as the SQL login), `AIRFLOW_DB_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, and a random `AIRFLOW_SECRET_KEY`:
```powershell
python -c "import secrets; print(secrets.token_hex(32))"
```

## Step 4. Python environment
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```
Install **ODBC Driver 18 for SQL Server** if you have not (Microsoft download).

## Step 5. Kafka
```powershell
docker compose -f streaming\docker-compose.yml up -d
python -m streaming.create_topic       # prints "Created topic transit.trip_updates" (3 partitions) and the .dlq topic
```
If it warns the topic has 1 partition, recreate the topic (or `docker compose ... down -v` then up again).
Check: `docker ps` shows `transitiq-kafka`.

## Step 6A. Existing database: update only what changed
```powershell
cd TransitIQ_dbt
dbt debug                                                    # must end with "All checks passed"
dbt run --select staging
dbt run --select dim_city dim_date dim_agency dim_route dim_stop dim_trip dim_service
dbt run --full-refresh --select fact_trip_updates            # backfills the two new date keys (raw events are kept)
dbt run --select agg_trip_delay_hourly tag:bi_mart           # builds the semantic layer
dbt test
cd ..
```
`fact_stop_times` / `fact_trips` are unchanged, so you can skip the 13-minute rebuild.

## Step 6B. New database: full load
1. Extract each city's GTFS into `data\raw\<city>\` (folders: `dubai`, `cairo`, `france`, `hong_kong`, `brazil`).
2. Load, then build:
```powershell
python -m ingestion.loader                                   # loads into ods.* (one transaction per file)
cd TransitIQ_dbt
dbt debug
dbt run --select staging
dbt test --select staging
dbt run --select dim_city dim_date dim_agency dim_route dim_stop dim_trip dim_service
dbt run --select fact_stop_times fact_trips                  # about 13 min
dbt test --select marts --exclude fact_trip_updates
dbt run --select stg_trip_updates fact_trip_updates agg_trip_delay_hourly tag:bi_mart
cd ..
```
(`dbt run --select tag:bi_mart` will produce empty delay numbers until streaming data exists; that is expected.)

## Step 7. Test streaming by hand (three terminals, venv active in each)
```powershell
# terminal 1: send 500 events for Cairo
python -m streaming.producer --city-id 2 --max-events 500
# terminal 2: land them in SQL Server, then exit when drained
python -m streaming.consumer --drain
# terminal 3: model + test + marts
cd TransitIQ_dbt
dbt run  --select stg_trip_updates fact_trip_updates agg_trip_delay_hourly
dbt test --select stg_trip_updates fact_trip_updates agg_trip_delay_hourly
dbt run  --select tag:bi_mart
```
Check in SSMS:
```sql
SELECT COUNT(*) FROM stream.trip_updates_raw;
SELECT TOP 5 * FROM dwh.fact_trip_updates ORDER BY received_at DESC;      -- service_date_key / event_date_key filled
SELECT * FROM semantic.mart_city_transit_overview;
SELECT TOP 10 * FROM semantic.mart_daily_delay_trends ORDER BY event_date DESC;
SELECT TOP 10 date_key, full_date, day_name, is_weekend_fri_sat FROM dwh.dim_date WHERE full_date >= '2026-12-01';
```

## Step 8. Airflow (automation)
```powershell
cd airflow
docker compose up -d --build        # first build takes several minutes
docker compose ps                   # webserver + scheduler "running"
```
Open http://localhost:8080 and log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`. Un-pause the DAGs:
| DAG | Use |
|---|---|
| `transitiq_streaming_microbatch` | un-pause: runs every 2 min (producer > consumer > dbt run > dbt test > dashboard refresh) |
| `transitiq_streamlit_plotly_dashboard` | no schedule; triggered by the DAG above. Do not un-pause expecting a schedule |
| `transitiq_dq_monitoring` | un-pause: hourly checks |
| `transitiq_fill_agg_trip_delay_hourly` | manual repair/backfill of `semantic.agg_trip_delay_hourly` (tick *Full Refresh* to rebuild it from all facts). No schedule, so it never competes with the streaming DAG |
| `transitiq_manual_stream_batch` | trigger by hand with parameters |
| `transitiq_batch_pipeline` | **DESTRUCTIVE**: truncates ods (except `ods.city`), dwh, stream and semantic, then reloads. Only for a full reload |

Watch one run in the Graph view: the tasks must run in sequence, left to right.

## Step 9. Dashboard and API
```powershell
streamlit run dashboard\streamlit_plotly_app.py              # http://localhost:8501 (re-renders every 5 s)
uvicorn api.main:app --port 8000                             # Swagger: http://localhost:8000/docs
```
The dashboard needs the Parquet files that the dashboard DAG writes to `data\analytics_cache\`; run the streaming DAG once first.

## Step 10. Commit and push
```powershell
git add -A
git status                          # .env, airflow\.env, *.parquet, data\raw must NOT be listed
git commit -m "Fix DAG chaining, semantic layer, dim_date, secrets, streaming reliability"
git push -u origin v3-fixes         # then open a pull request, or merge into main
```
The old password is still visible in the repo's earlier commit. You already rotated it in step 0, so that is the real protection.
To also remove it from history (optional): `pip install git-filter-repo`, then create `replace.txt` containing
`TransitIQ_Airflow_2026!==>REMOVED` and `transitiq-secret-key==>REMOVED`, run `git filter-repo --replace-text replace.txt`, re-add the remote and `git push --force`.

---

## Troubleshooting
| Symptom | Fix |
|---|---|
| `dbt debug` fails to connect | SQL Server service running? ODBC Driver 18 installed? `windows_login: true` needs you to run from a Windows login that can open `TransitIQ`. |
| Airflow tasks: login failed / timeout to `host.docker.internal` | TCP/IP enabled on 1433, firewall rule, `airflow_user` password equals `DB_PASSWORD` in `airflow\.env`, mixed mode on. |
| `docker compose up` says `set DB_PASSWORD in airflow/.env` | You skipped step 3. Compose refuses to start without secrets (intentional). |
| Consumer exits immediately with "No partitions assigned" | Kafka is not running or `KAFKA_BOOTSTRAP` is wrong (host: `localhost:9092`, Airflow: `host.docker.internal:29092`). |
| `relationships` test fails on `dim_date` | A date is outside 2020-01-01..2035-12-31: change `date_start`/`date_end` in `TransitIQ_dbt/dbt_project.yml`, then `dbt run --select dim_date`. |
| `fact_trip_updates` date keys are NULL | You skipped `dbt run --full-refresh --select fact_trip_updates`. |
| Dashboard shows "file not found" | The dashboard DAG has not completed yet (no Parquet files). Trigger `transitiq_streaming_microbatch`. |
| Old `dwh.mart_*` tables still exist | Run `sql/migrate_semantic_layer.sql`. |
