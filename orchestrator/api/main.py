# Import required modules.
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

# Import orchestrator components.
from core.metadata_store import MetadataStore
from core.scheduler import Scheduler

# Import the API router.
from api.routes import router

# Import the function that builds the real pipeline DAG.
from run_pipeline import build_dag
from pipeline.api_ingestion import ingest_api
from pipeline.sql_etl_elt import ingest_sql, etl_summary, elt_summary
from pipeline.daily_summary import daily_summary
from core.execution_engine import LOGICAL_DATE
from core.dag_manager import DAG
from core.task import Task


# -------------------------
# LOGGING
# -------------------------

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# -------------------------
# SCHEDULER CONFIGURATION
# -------------------------

def create_scheduler():

    # Create PostgreSQL metadata storage (execution history).
    metadata_store = MetadataStore()

    # Create the scheduler.
    scheduler = Scheduler(
        check_interval=0.5,
        metadata_store=metadata_store
    )

    # Register the real pipeline: runs every hour, or manually from the API.
    scheduler.register_dag(
        build_dag("batch"),
        interval_seconds=3600,
        run_immediately=False
    )

    # Simulated streaming: every 60 seconds, process the next micro-batch.
    scheduler.register_dag(
        build_dag("stream"),
        interval_seconds=60,
        run_immediately=False
    )

    # API ingestion: read the sensor simulator and UPSERT into PostgreSQL.
    api_dag = DAG("sensor_api_ingestion")
    api_dag.add_task(Task("ingest_api", ingest_api, max_retries=2))
    scheduler.register_dag(api_dag, interval_seconds=60, run_immediately=False)

    # SQL ingestion, then ETL and ELT side by side.
    sql_dag = DAG("sql_etl_elt")
    sql_dag.add_task(Task("ingest_sql", ingest_sql, max_retries=2))
    sql_dag.add_task(Task("etl_summary", etl_summary))
    sql_dag.add_task(Task("elt_summary", elt_summary))
    sql_dag.add_dependency("ingest_sql", "etl_summary")
    sql_dag.add_dependency("ingest_sql", "elt_summary")
    scheduler.register_dag(sql_dag, interval_seconds=3600, run_immediately=False)

    # Daily summary: each run handles the day of its logical date (backfill).
    daily_dag = DAG("daily_summary")
    daily_dag.add_task(Task("summarize_day", lambda: daily_summary(LOGICAL_DATE.get().date())))
    scheduler.register_dag(daily_dag, interval_seconds=86400, run_immediately=False)

    # Recovery demo: a slow middle step that can be interrupted.
    def slow_step():
        import time
        print("Slow step started: kill the server now (30 s)")
        time.sleep(30)
        print("Slow step finished")

    demo_dag = DAG("recovery_demo")
    demo_dag.add_task(Task("step_1", lambda: print("Step 1 done")))
    demo_dag.add_task(Task("step_2_slow", slow_step))
    demo_dag.add_task(Task("step_3", lambda: print("Step 3 done")))
    demo_dag.add_dependency("step_1", "step_2_slow")
    demo_dag.add_dependency("step_2_slow", "step_3")
    scheduler.register_dag(demo_dag, interval_seconds=86400, run_immediately=False)

    return scheduler


# -------------------------
# FASTAPI APPLICATION
# -------------------------

# Create the scheduler.
scheduler = create_scheduler()


# Manage application startup and shutdown.
@asynccontextmanager
async def lifespan(app: FastAPI):

    # Make the scheduler accessible to API routes.
    app.state.scheduler = scheduler

    # Recover interrupted DAG runs before starting normal scheduling.
    recovered_runs = scheduler.recover_interrupted_runs()

    logger.info(
        "Startup recovery completed. Recovered %s run(s).",
        len(recovered_runs)
    )

    # Start automatic scheduling.
    scheduler.start()

    try:
        yield

    finally:
        # Stop the scheduler safely during shutdown.
        scheduler.stop(wait=True)


# Create the FastAPI application.
app = FastAPI(
    title="Custom Data Orchestrator API",
    description=(
        "API for managing DAGs, scheduling executions, "
        "monitoring execution history, and performing backfills."
    ),
    version="1.0.0",
    lifespan=lifespan
)


# -------------------------
# PROMETHEUS METRICS
# -------------------------

@app.get("/metrics", include_in_schema=False)
def metrics():

    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST
    )


# Register API endpoints.
app.include_router(router)