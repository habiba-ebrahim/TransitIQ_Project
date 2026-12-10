"""TransitIQ API: manual event publisher + simulator controller (one Kafka topic)."""
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Query

from api import db
from api import kafka_service as ks
from api.schemas import SimulatorConfig, TripUpdateIn, TripUpdateOut
from api.simulator_manager import SimulatorAlreadyRunning, manager

_cache = {}


def cached(name, ttl, fn):
    """Health checks can take seconds when a service is down; reuse the last result for `ttl` seconds."""
    hit = _cache.get(name)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    value = fn()
    _cache[name] = (time.time(), value)
    return value


@asynccontextmanager
async def lifespan(app):
    yield
    manager.stop()                      # do not leave a simulator running when the API exits


app = FastAPI(title="TransitIQ API", version="1.0.0", lifespan=lifespan)


@app.get("/api/health")
def health():
    return {"api": {"status": "ok"},
            "kafka": cached("kafka", 5, ks.kafka_health),
            "sql": cached("sql", 10, db.sql_health)}


@app.post("/api/trip-updates", status_code=201, response_model=TripUpdateOut)
def publish_trip_update(body: TripUpdateIn):
    if not body.skip_id_check:
        try:
            trip_ok = db.trip_exists(body.city_id, body.global_trip_id)
            stop_ok = db.stop_exists(body.city_id, body.global_stop_id)
            on_trip_ok = (not trip_ok or not stop_ok) or db.stop_in_trip(
                body.city_id, body.global_trip_id, body.global_stop_id, body.stop_sequence)
        except Exception as exc:
            raise HTTPException(503, f"ID validation failed (SQL Server): {exc}")
        if not trip_ok:
            raise HTTPException(422, f"Unknown global_trip_id for city {body.city_id}: {body.global_trip_id}")
        if not stop_ok:
            raise HTTPException(422, f"Unknown global_stop_id for city {body.city_id}: {body.global_stop_id}")
        if not on_trip_ok:
            raise HTTPException(422, f"Stop {body.global_stop_id} (sequence {body.stop_sequence}) "
                                     f"is not part of trip {body.global_trip_id}")

    event = ks.build_event(body.model_dump())
    try:
        return ks.publish_event(event)
    except ks.KafkaPublishError as exc:
        raise HTTPException(503, str(exc))


@app.post("/api/simulator/start")
def simulator_start(cfg: SimulatorConfig):
    try:
        return manager.start(cfg.model_dump())
    except SimulatorAlreadyRunning as exc:
        raise HTTPException(409, str(exc))


@app.post("/api/simulator/stop")
def simulator_stop():
    return manager.stop()


@app.get("/api/simulator/status")
def simulator_status():
    return manager.status()


@app.get("/api/stats")
def stats():
    return ks.STATS


@app.get("/api/lookup/trips")
def lookup_trips(city_id: int = Query(..., ge=1, le=5), limit: int = Query(25, ge=1, le=200),
                 q: Optional[str] = None):
    try:
        return {"trips": db.sample_trips(city_id, limit, q)}
    except Exception as exc:
        raise HTTPException(503, f"Lookup failed (SQL Server): {exc}")


@app.get("/api/lookup/stops")
def lookup_stops(city_id: int = Query(..., ge=1, le=5), trip_id: str = Query(..., min_length=1)):
    try:
        return {"stops": db.trip_stops(city_id, trip_id)}
    except Exception as exc:
        raise HTTPException(503, f"Lookup failed (SQL Server): {exc}")