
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
    # Overall state of the API.
    status: str

    # Indicates whether the scheduler background thread is running.
    scheduler_running: bool

    # Indicates whether PostgreSQL is reachable.
    database_connected: bool


# -------------------------
# DAG RESPONSES
# -------------------------

class DAGInfo(BaseModel):
    # Unique identifier of the DAG.
    dag_id: str

    # Interval between automatic executions, in seconds.
    interval_seconds: float

    # Indicates whether the DAG currently has an active execution.
    is_running: bool

    # Indicates whether automatic scheduling is paused.
    is_paused: bool

    # Seconds remaining before the next automatic execution.
    next_run_in_seconds: float | None = None

    # Timestamp of the latest execution.
    last_run: datetime | None = None

    # Result of the latest execution.
    last_status: str | None = None

    # Indicates whether the latest execution was automatic or manual.
    last_run_type: str | None = None


# -------------------------
# DAG TRIGGER RESPONSE
# -------------------------

class TriggerResponse(BaseModel):
    # DAG that received the trigger request.
    dag_id: str

    # Message describing the result of the request.
    message: str


# -------------------------
# EXECUTION HISTORY
# -------------------------

class RunSummary(BaseModel):
    # Unique identifier of this DAG execution.
    run_id: str

    # DAG associated with this execution.
    dag_id: str

    # Final or current execution status.
    status: str

    # Logical date represented by this execution.
    logical_date: datetime | None = None

    # Actual execution start timestamp.
    start_time: datetime | None = None

    # Actual execution end timestamp.
    end_time: datetime | None = None


class RunDetailsResponse(BaseModel):
    # Basic information about the selected DAG run.
    run: RunSummary

    # Task execution records associated with the run.
    task_executions: list[dict[str, Any]]

    # Attempts associated with each task execution.
    task_attempts: dict[str, list[dict[str, Any]]]


# -------------------------
# BACKFILL REQUEST
# -------------------------

class BackfillRequest(BaseModel):
    # FULL executes every selected logical date.
    # INCREMENTAL skips dates that already have successful runs.
    # SELECTIVE executes only explicitly supplied logical dates.
    mode: Literal["FULL", "INCREMENTAL", "SELECTIVE"] = "FULL"

    # Start of the date range for FULL or INCREMENTAL backfill.
    start_date: datetime | None = None

    # End of the date range for FULL or INCREMENTAL backfill.
    end_date: datetime | None = None

    # Number of days between generated logical dates.
    interval_days: int = Field(default=1, gt=0)

    # Explicit logical dates used by SELECTIVE backfill.
    logical_dates: list[datetime] = Field(default_factory=list)

    # Determines how SELECTIVE backfill handles already successful dates.
    selective_mode: Literal["FULL", "INCREMENTAL"] = "FULL"


# -------------------------
# BACKFILL RESPONSE
# -------------------------

class BackfillResponse(BaseModel):
    # DAG that was backfilled.
    dag_id: str

    # Backfill strategy used.
    mode: str

    # Number of logical dates processed or skipped.
    total: int

    # Number of successful executions.
    successful: int

    # Number of failed executions.
    failed: int

    # Number of skipped executions.
    skipped: int

    # Individual results returned by the BackfillManager.
    results: list[dict[str, Any]]
