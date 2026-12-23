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