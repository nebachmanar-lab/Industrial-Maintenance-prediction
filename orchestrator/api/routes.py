
import logging
import threading
import uuid

from copy import deepcopy
from datetime import datetime, timezone, timedelta

from fastapi import APIRouter, HTTPException, Query, Request

from core.backfill_manager import BackfillManager

from api.schemas import (
    BackfillRequest,
    BackfillSubmissionResponse,
    BackfillJobResponse,
    DAGInfo,
    RunDetailsResponse,
    RunSummary,
    TriggerResponse,
)


router = APIRouter()

logger = logging.getLogger(__name__)


# -------------------------
# BACKFILL JOB REGISTRY
# -------------------------

# In-memory storage for background backfill jobs.
_BACKFILL_JOBS = {}

# Protects concurrent access to job information.
_BACKFILL_LOCK = threading.RLock()

# Prevents simultaneous backfills for the same DAG.
_DAG_BACKFILL_LOCKS = {}


# -------------------------
# SHARED HELPER FUNCTIONS
# -------------------------

def get_scheduler(request: Request):

    scheduler = getattr(
        request.app.state,
        "scheduler",
        None
    )

    if scheduler is None:
        raise HTTPException(
            status_code=503,
            detail="Scheduler is not available."
        )

    return scheduler


def get_metadata_store(scheduler):

    metadata_store = scheduler.metadata_store

    if metadata_store is None:
        raise HTTPException(
            status_code=503,
            detail="Metadata store is not configured."
        )

    return metadata_store


def get_registered_dag(scheduler, dag_id: str):

    if dag_id not in scheduler.scheduled_dags:
        raise HTTPException(
            status_code=404,
            detail=f"DAG '{dag_id}' was not found."
        )

    return scheduler.scheduled_dags[dag_id]["dag"]


def validate_timezone(value, parameter_name: str):

    if value is None:
        raise HTTPException(
            status_code=400,
            detail=f"{parameter_name} is required."
        )

    if value.tzinfo is None or value.utcoffset() is None:
        raise HTTPException(
            status_code=400,
            detail=f"{parameter_name} must include a timezone."
        )


def convert_run_to_summary(run: dict) -> RunSummary:

    return RunSummary(
        run_id=str(run["run_id"]),
        dag_id=run["dag_id"],
        status=run["status"],
        logical_date=run.get("logical_date"),
        start_time=run.get("start_time"),
        end_time=run.get("end_time"),
    )


# -------------------------
# HEALTH CHECK
# -------------------------

@router.get("/health")
def health_check(request: Request):

    scheduler = get_scheduler(request)

    scheduler_running = (
        scheduler.scheduler_thread is not None
        and scheduler.scheduler_thread.is_alive()
    )

    database_connected = False

    if scheduler.metadata_store is not None:

        try:
            database_connected = bool(
                scheduler.metadata_store.test_connection()
            )

        except Exception:
            logger.exception("Database health check failed.")

    overall_status = (
        "healthy"
        if scheduler_running and database_connected
        else "degraded"
    )

    return {
        "status": overall_status,
        "scheduler_running": scheduler_running,
        "database_connected": database_connected,
    }


# -------------------------
# DAG ENDPOINTS
# -------------------------

@router.get("/dags", response_model=list[DAGInfo])
def list_dags(request: Request):

    scheduler = get_scheduler(request)

    schedules = scheduler.get_schedule_info()

    return [
        DAGInfo(dag_id=dag_id, **information)
        for dag_id, information in schedules.items()
    ]


@router.get("/dags/{dag_id}", response_model=DAGInfo)
def get_dag(dag_id: str, request: Request):

    scheduler = get_scheduler(request)

    get_registered_dag(scheduler, dag_id)

    information = scheduler.get_schedule_info().get(dag_id)

    if information is None:
        raise HTTPException(
            status_code=404,
            detail=f"Schedule information for '{dag_id}' was not found."
        )

    return DAGInfo(
        dag_id=dag_id,
        **information
    )


@router.post(
    "/dags/{dag_id}/trigger",
    response_model=TriggerResponse
)
def trigger_dag(dag_id: str, request: Request):

    scheduler = get_scheduler(request)

    get_registered_dag(scheduler, dag_id)

    try:
        scheduler.trigger_dag(dag_id)

    except RuntimeError as error:
        raise HTTPException(
            status_code=409,
            detail=str(error)
        )

    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    return TriggerResponse(
        dag_id=dag_id,
        message="DAG trigger request accepted."
    )


@router.post("/dags/{dag_id}/pause")
def pause_dag(dag_id: str, request: Request):

    scheduler = get_scheduler(request)

    get_registered_dag(scheduler, dag_id)

    try:
        scheduler.pause_dag(dag_id)

    except RuntimeError as error:
        raise HTTPException(
            status_code=409,
            detail=str(error)
        )

    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    return {
        "dag_id": dag_id,
        "message": "Automatic scheduling paused."
    }


@router.post("/dags/{dag_id}/resume")
def resume_dag(dag_id: str, request: Request):

    scheduler = get_scheduler(request)

    get_registered_dag(scheduler, dag_id)

    try:
        scheduler.resume_dag(dag_id)

    except RuntimeError as error:
        raise HTTPException(
            status_code=409,
            detail=str(error)
        )

    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    return {
        "dag_id": dag_id,
        "message": "Automatic scheduling resumed."
    }


# -------------------------
# EXECUTION HISTORY
# -------------------------

@router.get("/runs", response_model=list[RunSummary])
def list_runs(
    request: Request,
    dag_id: str | None = None,
    status: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
):

    scheduler = get_scheduler(request)

    metadata_store = get_metadata_store(scheduler)

    if dag_id is not None:
        get_registered_dag(scheduler, dag_id)

    try:

        runs = metadata_store.get_dag_runs(
            dag_id=dag_id
        )

        if status is not None:
            runs = [
                run for run in runs
                if run["status"].upper() == status.upper()
            ]

        selected_runs = runs[offset:offset + limit]

        return [
            convert_run_to_summary(run)
            for run in selected_runs
        ]

    except HTTPException:
        raise

    except Exception:
        logger.exception("Could not retrieve DAG runs.")

        raise HTTPException(
            status_code=503,
            detail="Could not retrieve execution history."
        )


@router.get(
    "/runs/{run_id}",
    response_model=RunDetailsResponse
)
def get_run_details(run_id: str, request: Request):

    scheduler = get_scheduler(request)

    metadata_store = get_metadata_store(scheduler)

    try:

        run = metadata_store.get_dag_run(run_id)

        if run is None:
            raise HTTPException(
                status_code=404,
                detail=f"Run '{run_id}' was not found."
            )

        task_executions = metadata_store.get_task_executions(run_id)

        task_attempts = {}

        for task_execution in task_executions:

            execution_id = task_execution["id"]

            task_attempts[str(execution_id)] = (
                metadata_store.get_task_attempts(execution_id)
            )

        return RunDetailsResponse(
            run=convert_run_to_summary(run),
            task_executions=task_executions,
            task_attempts=task_attempts,
        )

    except HTTPException:
        raise

    except Exception:
        logger.exception("Could not retrieve run details.")

        raise HTTPException(
            status_code=503,
            detail="Could not retrieve run details."
        )


# -------------------------
# BACKGROUND BACKFILL
# -------------------------

def update_backfill_progress(job_id, event):
    """Update a job after a logical date event."""

    with _BACKFILL_LOCK:

        job = _BACKFILL_JOBS.get(job_id)

        if job is None:
            return

        if event["event"] == "date_started":

            job["current_logical_date"] = event["logical_date"]

        elif event["event"] == "date_completed":

            result = event["result"]

            job["results"].append(result)

            job["completed"] += 1

            job["current_logical_date"] = None

            if result["status"] == "SUCCESS":
                job["successful"] += 1

            elif result["status"] == "FAILED":
                job["failed"] += 1

            elif result["status"] == "SKIPPED":
                job["skipped"] += 1


def execute_backfill_job(
    job_id,
    dag_id,
    mode,
    manager,
    arguments
):
    """Execute the backfill independently of the HTTP request."""

    with _BACKFILL_LOCK:
        dag_lock = _DAG_BACKFILL_LOCKS[dag_id]

    try:

        # Serialize backfill jobs belonging to the same DAG.
        with dag_lock:

            with _BACKFILL_LOCK:

                job = _BACKFILL_JOBS[job_id]

                job["status"] = "RUNNING"

                job["started_at"] = datetime.now(timezone.utc)

            callback = lambda event: update_backfill_progress(
                job_id,
                event
            )

            # SELECTIVE BACKFILL
            if mode == "SELECTIVE":

                manager.selective_backfill(
                    logical_dates=arguments["logical_dates"],
                    mode=arguments["selective_mode"],
                    progress_callback=callback
                )

            # FULL BACKFILL
            elif mode == "FULL":

                manager.full_backfill(
                    start_date=arguments["start_date"],
                    end_date=arguments["end_date"],
                    interval=arguments["interval"],
                    progress_callback=callback
                )

            # INCREMENTAL BACKFILL
            else:

                manager.incremental_backfill(
                    start_date=arguments["start_date"],
                    end_date=arguments["end_date"],
                    interval=arguments["interval"],
                    progress_callback=callback
                )

            with _BACKFILL_LOCK:

                job = _BACKFILL_JOBS[job_id]

                job["status"] = "COMPLETED"

                job["completed_at"] = datetime.now(timezone.utc)

                job["current_logical_date"] = None

    except Exception as error:

        logger.exception(
            "Background backfill job %s failed.",
            job_id
        )

        with _BACKFILL_LOCK:

            job = _BACKFILL_JOBS.get(job_id)

            if job is not None:

                job["status"] = "FAILED"

                job["error"] = str(error)

                job["completed_at"] = datetime.now(timezone.utc)

                job["current_logical_date"] = None


@router.post(
    "/dags/{dag_id}/backfill",
    response_model=BackfillSubmissionResponse,
    status_code=202
)
def backfill_dag(
    dag_id: str,
    backfill_request: BackfillRequest,
    request: Request
):

    scheduler = get_scheduler(request)

    metadata_store = get_metadata_store(scheduler)

    dag = get_registered_dag(scheduler, dag_id)

    try:

        manager = BackfillManager(
            dag=dag,
            metadata_store=metadata_store
        )

        # -------------------------
        # SELECTIVE VALIDATION
        # -------------------------

        if backfill_request.mode == "SELECTIVE":

            if not backfill_request.logical_dates:
                raise HTTPException(
                    status_code=400,
                    detail="SELECTIVE backfill requires logical_dates."
                )

            selected_dates = manager._validate_logical_dates(
                backfill_request.logical_dates
            )

            if not selected_dates:
                raise HTTPException(
                    status_code=400,
                    detail="SELECTIVE backfill requires at least one valid date."
                )

            arguments = {
                "logical_dates": selected_dates,
                "selective_mode": backfill_request.selective_mode
            }

            total = len(selected_dates)

        # -------------------------
        # DATE RANGE VALIDATION
        # -------------------------

        else:

            validate_timezone(
                backfill_request.start_date,
                "start_date"
            )

            validate_timezone(
                backfill_request.end_date,
                "end_date"
            )

            interval = timedelta(
                days=backfill_request.interval_days
            )

            manager._validate_parameters(
                backfill_request.start_date,
                backfill_request.end_date,
                interval
            )

            arguments = {
                "start_date": backfill_request.start_date,
                "end_date": backfill_request.end_date,
                "interval": interval
            }

            total = sum(
                1
                for _ in manager._generate_logical_dates(
                    backfill_request.start_date,
                    backfill_request.end_date,
                    interval
                )
            )

        # -------------------------
        # CREATE BACKFILL JOB
        # -------------------------

        job_id = str(uuid.uuid4())

        with _BACKFILL_LOCK:

            if dag_id not in _DAG_BACKFILL_LOCKS:
                _DAG_BACKFILL_LOCKS[dag_id] = threading.Lock()

            _BACKFILL_JOBS[job_id] = {
                "job_id": job_id,
                "dag_id": dag_id,
                "mode": backfill_request.mode,
                "status": "QUEUED",
                "total": total,
                "completed": 0,
                "successful": 0,
                "failed": 0,
                "skipped": 0,
                "current_logical_date": None,
                "results": [],
                "error": None,
                "created_at": datetime.now(timezone.utc),
                "started_at": None,
                "completed_at": None
            }

        # -------------------------
        # START BACKGROUND THREAD
        # -------------------------

        worker = threading.Thread(
            target=execute_backfill_job,
            args=(
                job_id,
                dag_id,
                backfill_request.mode,
                manager,
                arguments
            ),
            name=f"backfill-{job_id}",
            daemon=True
        )

        try:

            worker.start()

        except Exception:

            with _BACKFILL_LOCK:
                _BACKFILL_JOBS.pop(job_id, None)

            raise

        # Return immediately without waiting for execution.
        return BackfillSubmissionResponse(
            job_id=job_id,
            dag_id=dag_id,
            mode=backfill_request.mode,
            status="QUEUED",
            message="Backfill job accepted and queued."
        )

    except HTTPException:
        raise

    except (ValueError, TypeError) as error:

        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    except Exception:

        logger.exception("Could not submit backfill job.")

        raise HTTPException(
            status_code=500,
            detail="Could not submit backfill job."
        )


# -------------------------
# BACKFILL STATUS
# -------------------------

@router.get(
    "/backfills/{job_id}",
    response_model=BackfillJobResponse
)
def get_backfill_status(job_id: str):

    with _BACKFILL_LOCK:

        job = _BACKFILL_JOBS.get(job_id)

        if job is None:
            raise HTTPException(
                status_code=404,
                detail=f"Backfill job '{job_id}' was not found."
            )

        # Return a safe snapshot of the job.
        job_snapshot = deepcopy(job)

    return BackfillJobResponse(**job_snapshot)
