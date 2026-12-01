from typing import Literal, Optional

from pydantic import BaseModel, Field, model_validator

CITIES = {1: "Dubai", 2: "Cairo", 3: "France", 4: "Hong Kong", 5: "Brazil"}


class TripUpdateIn(BaseModel):
    city_id: int = Field(..., ge=1, le=5, description="1 Dubai, 2 Cairo, 3 France, 4 Hong Kong, 5 Brazil")
    global_trip_id: str = Field(..., min_length=1, max_length=400)
    global_stop_id: Optional[str] = Field(None, max_length=400)
    stop_sequence: Optional[int] = Field(None, ge=0, le=100000)
    scheduled_arrival_seconds: Optional[int] = Field(None, ge=0, le=345600)
    delay_seconds: Optional[int] = Field(None, ge=-3600, le=36000)
    schedule_relationship: Literal["SCHEDULED", "SKIPPED"] = "SCHEDULED"
    skip_id_check: bool = False

    @model_validator(mode="after")
    def check_fields(self):
        self.global_trip_id = self.global_trip_id.strip()
        if not self.global_trip_id:
            raise ValueError("global_trip_id cannot be empty")
        if self.global_stop_id is not None:
            self.global_stop_id = self.global_stop_id.strip() or None
        if self.global_stop_id is None:
            raise ValueError("global_stop_id is required")
        if self.stop_sequence is None:
            raise ValueError("stop_sequence is required")
        if self.schedule_relationship == "SCHEDULED":
            if self.delay_seconds is None:
                raise ValueError("delay_seconds is required when schedule_relationship is SCHEDULED")
        else:                                   # SKIPPED stops have no delay
            self.delay_seconds = None
        return self


class TripUpdateOut(BaseModel):
    event_id: str
    topic: str
    partition: int
    offset: int
    event_time: str


class SimulatorConfig(BaseModel):
    city_id: int = Field(2, ge=1, le=5)
    trips: int = Field(300, ge=2, le=5000)
    active: int = Field(40, ge=1, le=500)
    rate: float = Field(20, gt=0, le=500)
    dup_rate: float = Field(0.02, ge=0, le=1)
    late_rate: float = Field(0.03, ge=0, le=1)
    max_events: int = Field(0, ge=0, le=10_000_000, description="0 = run until stopped")