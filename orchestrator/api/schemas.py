
# Import datetime to represent dates and timestamps in API requests and responses.
from datetime import datetime

# Import Any for flexible database records and Literal for restricted choices.
from typing import Any, Literal

# Import Pydantic tools for validating API data.
from pydantic import BaseModel, Field


# -------------------------
# HEALTH CHECK
# -------------------------

class HealthResponse(BaseModel):
    status: str
    scheduler_running: bool
    database_connected: bool


# -------------------------
# DAG RESPONSES
# -------------------------

class DAGInfo(BaseModel):
    dag_id: str
    interval_seconds: float
    is_running: bool
    is_paused: bool
    next_run_in_seconds: float | None = None
    last_run: datetime | None = None
    last_status: str | None = None
    last_run_type: str | None = None


# -------------------------
# DAG TRIGGER RESPONSE
# -------------------------

class TriggerResponse(BaseModel):
    dag_id: str
    message: str


# -------------------------
# EXECUTION HISTORY
# -------------------------

class RunSummary(BaseModel):
    run_id: str
    dag_id: str
    status: str
    logical_date: datetime | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None


class RunDetailsResponse(BaseModel):
    run: RunSummary
    task_executions: list[dict[str, Any]]
    task_attempts: dict[str, list[dict[str, Any]]]


# -------------------------
# BACKFILL REQUEST
# -------------------------

class BackfillRequest(BaseModel):
    mode: Literal["FULL", "INCREMENTAL", "SELECTIVE"] = "FULL"

    start_date: datetime | None = None
    end_date: datetime | None = None

    interval_days: int = Field(default=1, gt=0)

    logical_dates: list[datetime] = Field(default_factory=list)

    selective_mode: Literal["FULL", "INCREMENTAL"] = "FULL"


# -------------------------
# BACKFILL RESPONSES
# -------------------------

# Retained for compatibility with the previous synchronous response.
class BackfillResponse(BaseModel):
    dag_id: str
    mode: str
    total: int
    successful: int
    failed: int
    skipped: int
    results: list[dict[str, Any]]


# Returned immediately after submitting a background job.
class BackfillSubmissionResponse(BaseModel):
    job_id: str
    dag_id: str
    mode: str
    status: str
    message: str


# Returned when checking the status of a background job.
class BackfillJobResponse(BaseModel):
    job_id: str
    dag_id: str
    mode: str

    status: Literal["QUEUED", "RUNNING", "COMPLETED", "FAILED"]

    total: int
    completed: int

    successful: int
    failed: int
    skipped: int

    current_logical_date: datetime | None = None

    results: list[dict[str, Any]] = Field(default_factory=list)

    error: str | None = None

    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
