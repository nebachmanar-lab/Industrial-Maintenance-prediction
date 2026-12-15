
# Import logging to record unexpected API errors.
import logging

# Import timedelta to convert backfill intervals into durations.
from datetime import timedelta

# Import FastAPI tools for defining routes and handling HTTP errors.
from fastapi import APIRouter, HTTPException, Query, Request

# Import the existing backfill component.
from core.backfill_manager import BackfillManager

# Import the API request and response schemas.
from api.schemas import (
    BackfillRequest,
    BackfillResponse,
    DAGInfo,
    RunDetailsResponse,
    RunSummary,
    TriggerResponse,
)


# Create the API router that groups all orchestrator endpoints.
router = APIRouter()

# Create a logger for this module.
logger = logging.getLogger(__name__)


# -------------------------
# SHARED HELPER FUNCTIONS
# -------------------------

def get_scheduler(request: Request):
    # Retrieve the existing scheduler from the FastAPI application.
    scheduler = request.app.state.scheduler

    # Ensure that the application has a scheduler configured.
    if scheduler is None:
        raise HTTPException(
            status_code=503,
            detail="Scheduler is not available."
        )

    # Return the existing scheduler instance.
    return scheduler


def get_metadata_store(scheduler):
    # Retrieve the database metadata store from the scheduler.
    metadata_store = scheduler.metadata_store

    # Ensure that database persistence is configured.
    if metadata_store is None:
        raise HTTPException(
            status_code=503,
            detail="Metadata store is not configured."
        )

    # Return the existing metadata store.
    return metadata_store


def get_registered_dag(scheduler, dag_id: str):
    # Check whether the requested DAG is registered.
    if dag_id not in scheduler.scheduled_dags:
        raise HTTPException(
            status_code=404,
            detail=f"DAG '{dag_id}' was not found."
        )

    # Return the actual DAG object stored by the scheduler.
    return scheduler.scheduled_dags[dag_id]["dag"]


def validate_timezone(value, parameter_name: str):
    # Ensure the supplied date exists.
    if value is None:
        raise HTTPException(
            status_code=400,
            detail=f"{parameter_name} is required."
        )

    # Reject naive datetimes because logical dates must include a timezone.
    if value.tzinfo is None or value.utcoffset() is None:
        raise HTTPException(
            status_code=400,
            detail=f"{parameter_name} must include a timezone."
        )


def convert_run_to_summary(run: dict) -> RunSummary:
    # Convert a database record into the public API response format.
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
    # Retrieve the scheduler configured in the application.
    scheduler = get_scheduler(request)

    # Check whether the scheduler thread is currently alive.
    scheduler_running = (
        scheduler.scheduler_thread is not None
        and scheduler.scheduler_thread.is_alive()
    )

    # Check database connectivity without exposing database credentials.
    database_connected = False

    if scheduler.metadata_store is not None:
        try:
            database_connected = bool(
                scheduler.metadata_store.test_connection()
            )
        except Exception:
            # Keep the API available so its health response can report failure.
            logger.exception("Database health check failed.")

    # Report an overall state based on the two dependencies.
    overall_status = (
        "healthy"
        if scheduler_running and database_connected
        else "degraded"
    )

    # Return the health information.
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
    # Retrieve the scheduler.
    scheduler = get_scheduler(request)

    # Get the information of all registered DAGs.
    schedules = scheduler.get_schedule_info()

    # Convert each schedule record into its API schema.
    return [
        DAGInfo(dag_id=dag_id, **information)
        for dag_id, information in schedules.items()
    ]


@router.get("/dags/{dag_id}", response_model=DAGInfo)
def get_dag(dag_id: str, request: Request):
    # Retrieve the scheduler.
    scheduler = get_scheduler(request)

    # Ensure the requested DAG exists.
    get_registered_dag(scheduler, dag_id)

    # Retrieve the schedule information for this DAG.
    information = scheduler.get_schedule_info().get(dag_id)

    # Return a 404 if schedule information is unexpectedly missing.
    if information is None:
        raise HTTPException(
            status_code=404,
            detail=f"Schedule information for '{dag_id}' was not found."
        )

    # Return the DAG information.
    return DAGInfo(dag_id=dag_id, **information)


@router.post(
    "/dags/{dag_id}/trigger",
    response_model=TriggerResponse
)
def trigger_dag(dag_id: str, request: Request):
    # Retrieve the scheduler.
    scheduler = get_scheduler(request)

    # Ensure the requested DAG is registered.
    get_registered_dag(scheduler, dag_id)

    try:
        # Request a manual execution through the existing scheduler.
        scheduler.trigger_dag(dag_id)

    except RuntimeError as error:
        # A DAG that is already running cannot be triggered again.
        raise HTTPException(
            status_code=409,
            detail=str(error)
        )

    except ValueError as error:
        # Convert invalid scheduler requests into HTTP 400 responses.
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    # Confirm that the trigger request was accepted.
    return TriggerResponse(
        dag_id=dag_id,
        message="DAG trigger request accepted."
    )


@router.post("/dags/{dag_id}/pause")
def pause_dag(dag_id: str, request: Request):
    # Retrieve the scheduler.
    scheduler = get_scheduler(request)

    # Ensure the requested DAG is registered.
    get_registered_dag(scheduler, dag_id)

    try:
        # Pause automatic scheduling for this DAG.
        scheduler.pause_dag(dag_id)

    except RuntimeError as error:
        # Report conflicting states, such as an already paused DAG.
        raise HTTPException(
            status_code=409,
            detail=str(error)
        )

    except ValueError as error:
        # Report invalid requests.
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    # Confirm the operation.
    return {
        "dag_id": dag_id,
        "message": "Automatic scheduling paused."
    }


@router.post("/dags/{dag_id}/resume")
def resume_dag(dag_id: str, request: Request):
    # Retrieve the scheduler.
    scheduler = get_scheduler(request)

    # Ensure the requested DAG is registered.
    get_registered_dag(scheduler, dag_id)

    try:
        # Resume automatic scheduling for this DAG.
        scheduler.resume_dag(dag_id)

    except RuntimeError as error:
        # Report conflicting states, such as a DAG that is not paused.
        raise HTTPException(
            status_code=409,
            detail=str(error)
        )

    except ValueError as error:
        # Report invalid requests.
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    # Confirm the operation.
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
    # Retrieve the scheduler and its metadata store.
    scheduler = get_scheduler(request)
    metadata_store = get_metadata_store(scheduler)

    # If a DAG ID is supplied, ensure that it exists.
    if dag_id is not None:
        get_registered_dag(scheduler, dag_id)

    try:
        # Retrieve execution records from PostgreSQL.
        runs = metadata_store.get_dag_runs(dag_id=dag_id)

        # Optionally filter the results by execution status.
        if status is not None:
            runs = [
                run for run in runs
                if run["status"].upper() == status.upper()
            ]

        # Apply pagination after filtering.
        selected_runs = runs[offset:offset + limit]

        # Convert database records into API response objects.
        return [
            convert_run_to_summary(run)
            for run in selected_runs
        ]

    except HTTPException:
        # Preserve intentional HTTP errors.
        raise

    except Exception:
        # Log database or retrieval failures.
        logger.exception("Could not retrieve DAG runs.")

        # Return a service error without exposing internal details.
        raise HTTPException(
            status_code=503,
            detail="Could not retrieve execution history."
        )


@router.get(
    "/runs/{run_id}",
    response_model=RunDetailsResponse
)
def get_run_details(run_id: str, request: Request):
    # Retrieve the scheduler and its metadata store.
    scheduler = get_scheduler(request)
    metadata_store = get_metadata_store(scheduler)

    try:
        # Retrieve the requested DAG run.
        run = metadata_store.get_dag_run(run_id)

        # Check whether the run exists.
        if run is None:
            raise HTTPException(
                status_code=404,
                detail=f"Run '{run_id}' was not found."
            )

        # Retrieve every task execution belonging to this run.
        task_executions = metadata_store.get_task_executions(run_id)

        # Prepare a dictionary containing the attempts of each task.
        task_attempts = {}

        # Retrieve the attempts for each task execution.
        for task_execution in task_executions:
            execution_id = task_execution["id"]

            task_attempts[str(execution_id)] = (
                metadata_store.get_task_attempts(execution_id)
            )

        # Return the run, task executions, and attempt history.
        return RunDetailsResponse(
            run=convert_run_to_summary(run),
            task_executions=task_executions,
            task_attempts=task_attempts,
        )

    except HTTPException:
        # Preserve intentional HTTP errors.
        raise

    except Exception:
        # Log unexpected retrieval failures.
        logger.exception("Could not retrieve run details.")

        # Return a service error.
        raise HTTPException(
            status_code=503,
            detail="Could not retrieve run details."
        )


# -------------------------
# BACKFILL
# -------------------------

@router.post(
    "/dags/{dag_id}/backfill",
    response_model=BackfillResponse
)
def backfill_dag(
    dag_id: str,
    backfill_request: BackfillRequest,
    request: Request
):
    # Retrieve the scheduler and database connection manager.
    scheduler = get_scheduler(request)
    metadata_store = get_metadata_store(scheduler)

    # Retrieve the DAG object that will be backfilled.
    dag = get_registered_dag(scheduler, dag_id)

    # Create the backfill manager using the existing orchestrator components.
    manager = BackfillManager(
        dag=dag,
        metadata_store=metadata_store
    )

    try:
        # SELECTIVE backfill uses explicitly supplied logical dates.
        if backfill_request.mode == "SELECTIVE":

            # Ensure that at least one date was supplied.
            if not backfill_request.logical_dates:
                raise HTTPException(
                    status_code=400,
                    detail="SELECTIVE backfill requires logical_dates."
                )

            # Validate each supplied logical date.
            for logical_date in backfill_request.logical_dates:
                validate_timezone(logical_date, "logical_date")

            # Execute selective backfill using the requested strategy.
            results = manager.selective_backfill(
                logical_dates=backfill_request.logical_dates,
                mode=backfill_request.selective_mode
            )

        else:
            # FULL and INCREMENTAL backfills require a date range.
            validate_timezone(
                backfill_request.start_date,
                "start_date"
            )

            validate_timezone(
                backfill_request.end_date,
                "end_date"
            )

            # Convert the requested interval into a timedelta.
            interval = timedelta(
                days=backfill_request.interval_days
            )

            # Execute a full backfill when requested.
            if backfill_request.mode == "FULL":
                results = manager.full_backfill(
                    start_date=backfill_request.start_date,
                    end_date=backfill_request.end_date,
                    interval=interval
                )

            # Otherwise execute an incremental backfill.
            else:
                results = manager.incremental_backfill(
                    start_date=backfill_request.start_date,
                    end_date=backfill_request.end_date,
                    interval=interval
                )

        # Count the results by execution status.
        successful = sum(
            result["status"] == "SUCCESS"
            for result in results
        )

        failed = sum(
            result["status"] == "FAILED"
            for result in results
        )

        skipped = sum(
            result["status"] == "SKIPPED"
            for result in results
        )

        # Return the backfill summary and individual execution results.
        return BackfillResponse(
            dag_id=dag_id,
            mode=backfill_request.mode,
            total=len(results),
            successful=successful,
            failed=failed,
            skipped=skipped,
            results=results
        )

    except HTTPException:
        # Preserve intentional HTTP errors.
        raise

    except ValueError as error:
        # Convert invalid backfill parameters into HTTP 400 responses.
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    except Exception:
        # Log unexpected execution or persistence failures.
        logger.exception("Backfill request failed.")

        # Return a server error without exposing internal details.
        raise HTTPException(
            status_code=500,
            detail="Backfill execution failed."
        )
