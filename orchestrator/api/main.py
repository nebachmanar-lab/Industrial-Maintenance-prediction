
# Import required modules.
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

# Import orchestrator components.
from core.metadata_store import MetadataStore
from core.task import Task
from core.dag_manager import DAG
from core.scheduler import Scheduler

# Import the API router.
from api.routes import router


# -------------------------
# LOGGING
# -------------------------

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# -------------------------
# TASK DEFINITIONS
# -------------------------

# Simulate retrieving sensor data.
def fetch_sensor_data():
    print("Fetching industrial sensor data...")


# Simulate validating sensor measurements.
def validate_sensor_data():
    print("Validating sensor measurements...")


# Simulate storing sensor measurements.
def store_sensor_data():
    print("Saving measurements...")


# -------------------------
# SCHEDULER CONFIGURATION
# -------------------------

def create_scheduler():

    # Create the predictive maintenance DAG.
    dag = DAG(
        dag_id="predictive_maintenance",
        description="Scheduled predictive maintenance workflow"
    )

    # Register tasks.
    dag.add_task(
        Task("fetch_data", fetch_sensor_data)
    )

    dag.add_task(
        Task("validate_data", validate_sensor_data)
    )

    dag.add_task(
        Task("store_data", store_sensor_data)
    )

    # Define task dependencies.
    dag.add_dependency("fetch_data", "validate_data")
    dag.add_dependency("validate_data", "store_data")

    # Create PostgreSQL metadata storage.
    metadata_store = MetadataStore()

    # Create the scheduler.
    scheduler = Scheduler(
        check_interval=0.5,
        metadata_store=metadata_store
    )

    # Register the DAG.
    scheduler.register_dag(
        dag,
        interval_seconds=5,
        run_immediately=True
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
