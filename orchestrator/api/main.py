
# Import asynccontextmanager to manage application startup and shutdown.
from contextlib import asynccontextmanager

# Import FastAPI to create the API application.
from fastapi import FastAPI

# Import the existing MetadataStore.
from core.metadata_store import MetadataStore

# Import the Task class.
from core.task import Task

# Import the DAG class.
from core.dag_manager import DAG

# Import the Scheduler class.
from core.scheduler import Scheduler

# Import the API router.
from api.routes import router


# -------------------------
# TASK DEFINITIONS
# -------------------------

# Define the first task: simulate retrieving sensor data.
def fetch_sensor_data():
    print("Fetching industrial sensor data...")


# Define the second task: simulate validating sensor measurements.
def validate_sensor_data():
    print("Validating sensor measurements...")


# Define the third task: simulate storing sensor measurements.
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

    # Add the first task to the DAG.
    dag.add_task(
        Task("fetch_data", fetch_sensor_data)
    )

    # Add the second task to the DAG.
    dag.add_task(
        Task("validate_data", validate_sensor_data)
    )

    # Add the third task to the DAG.
    dag.add_task(
        Task("store_data", store_sensor_data)
    )

    # Define the execution order between tasks.
    dag.add_dependency("fetch_data", "validate_data")
    dag.add_dependency("validate_data", "store_data")

    # Create the PostgreSQL metadata store.
    metadata_store = MetadataStore()

    # Create the scheduler and connect it to PostgreSQL.
    scheduler = Scheduler(
        check_interval=0.5,
        metadata_store=metadata_store
    )

    # Register the DAG for automatic execution every five seconds.
    scheduler.register_dag(
        dag,
        interval_seconds=5,
        run_immediately=True
    )

    # Return the configured scheduler.
    return scheduler


# -------------------------
# FASTAPI APPLICATION
# -------------------------

# Create the scheduler once when the application module is loaded.
scheduler = create_scheduler()


# Define the application lifecycle.
@asynccontextmanager
async def lifespan(app: FastAPI):

    # Make the scheduler accessible to all API routes.
    app.state.scheduler = scheduler

    # Start automatic DAG scheduling when the API starts.
    scheduler.start()

    try:
        # Keep the API running and accepting requests.
        yield

    finally:
        # Stop the scheduler safely when the API shuts down.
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

# Register all API endpoints.
app.include_router(router)
