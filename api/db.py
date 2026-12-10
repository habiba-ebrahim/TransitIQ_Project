"""Small read-only SQL Server helpers: health check, ID validation, lookups for the GUI."""
import pyodbc

from config.config import CONNECTION_STRING

# same formula as the dbt macro sk(): first 8 bytes of SHA2-256 as BIGINT
HASH = "convert(bigint, substring(hashbytes('SHA2_256', cast(? as varchar(400))), 1, 8))"


def _connect():
    return pyodbc.connect(CONNECTION_STRING, timeout=5)


def sql_health():
    try:
        conn = _connect()
        conn.cursor().execute("SELECT 1").fetchone()
        conn.close()
        return {"status": "ok"}
    except Exception as exc:
        return {"status": "down", "error": str(exc)[:200]}


def _exists(sql, *params):
    conn = _connect()
    try:
        return conn.cursor().execute(sql, *params).fetchone() is not None
    finally:
        conn.close()


def trip_exists(city_id, trip_id):
    return _exists(f"SELECT TOP 1 1 FROM dwh.dim_trip WHERE trip_key = {HASH} AND city_key = ?",
                   trip_id, city_id)


def stop_exists(city_id, stop_id):
    return _exists(f"SELECT TOP 1 1 FROM dwh.dim_stop WHERE stop_key = {HASH} AND city_key = ?",
                   stop_id, city_id)


def stop_in_trip(city_id, trip_id, stop_id, stop_sequence=None):
    """True if the scheduled trip really visits this stop (optionally at this sequence)."""
    sql = (f"SELECT TOP 1 1 FROM dwh.fact_stop_times "
           f"WHERE trip_key = {HASH} AND stop_key = {HASH} AND city_key = ?")
    params = [trip_id, stop_id, city_id]
    if stop_sequence is not None:
        sql += " AND stop_sequence = ?"
        params.append(stop_sequence)
    return _exists(sql, *params)


def sample_trips(city_id, limit=25, q=None):
    sql = """
        SELECT TOP (?) t.global_trip_id, r.route_short_name, r.route_long_name, t.trip_headsign
        FROM dwh.dim_trip t
        LEFT JOIN dwh.dim_route r ON r.route_key = t.route_key
        WHERE t.city_key = ?"""
    params = [limit, city_id]
    if q:
        sql += """ AND (t.global_trip_id LIKE ? OR r.route_short_name LIKE ?
                        OR r.route_long_name LIKE ? OR t.trip_headsign LIKE ?)"""
        params += [f"%{q}%"] * 4
    sql += " ORDER BY NEWID()"
    conn = _connect()
    try:
        rows = conn.cursor().execute(sql, *params).fetchall()
    finally:
        conn.close()
    return [{"global_trip_id": r[0], "route_short_name": r[1], "route_long_name": r[2],
             "trip_headsign": r[3]} for r in rows]


def trip_stops(city_id, trip_id):
    sql = f"""
        SELECT f.stop_sequence, s.global_stop_id, s.stop_name, f.arrival_seconds
        FROM dwh.fact_stop_times f
        JOIN dwh.dim_stop s ON s.stop_key = f.stop_key
        WHERE f.trip_key = {HASH} AND f.city_key = ?
        ORDER BY f.stop_sequence"""
    conn = _connect()
    try:
        rows = conn.cursor().execute(sql, trip_id, city_id).fetchall()
    finally:
        conn.close()
    return [{"stop_sequence": r[0], "global_stop_id": r[1], "stop_name": r[2],
             "scheduled_arrival_seconds": r[3]} for r in rows]