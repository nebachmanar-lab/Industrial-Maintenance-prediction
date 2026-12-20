
# Import logging to display orchestration events.
import logging

# Import time to wait for the scheduler to finish execution.
import time

# Import MetadataStore to verify PostgreSQL persistence.
from core.metadata_store import MetadataStore

# Import Task to define executable tasks.
from core.task import Task

# Import DAG to organize tasks and dependencies.
from core.dag_manager import DAG

# Import Scheduler to launch the workflow.
from core.scheduler import Scheduler


# Configure logging to display execution information.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


# Track how many times the unreliable task has executed.
retry_attempts = 0


# Define the first task.
def fetch_sensor_data():
    print("Fetching sensor data...")
    return "sensor_data"


# Define a task that fails once, then succeeds.
def validate_sensor_data():
    global retry_attempts

    # Increment the number of executions.
    retry_attempts += 1

    print(f"Validation attempt: {retry_attempts}")

    # Simulate a temporary failure on the first attempt.
    if retry_attempts == 1:
        raise ConnectionError("Temporary sensor connection failure")

    # Return successfully on the second attempt.
    print("Sensor data validated successfully.")
    return "validated_data"


# Define the final dependent task.
def store_sensor_data():
    print("Saving validated sensor data...")


# Create a DAG for the complete orchestration test.
dag = DAG(
    dag_id="complete_orchestrator_test",
    description="End-to-end test of the custom orchestration engine"
)


# Add the first task to the DAG.
dag.add_task(
    Task("fetch_data", fetch_sensor_data)
)

# Add the validation task with retry configuration.
dag.add_task(
    Task(
        "validate_data",
        validate_sensor_data,
        max_retries=2,
        retry_delay=1,
        backoff_factor=1
    )
)

# Add the final storage task.
dag.add_task(
    Task("store_data", store_sensor_data)
)


# Define the execution dependencies.
dag.add_dependency("fetch_data", "validate_data")
dag.add_dependency("validate_data", "store_data")


# Create the PostgreSQL metadata store.
metadata_store = MetadataStore()


# Create the scheduler using the metadata store.
scheduler = Scheduler(
    check_interval=0.5,
    metadata_store=metadata_store
)


# Register the DAG for immediate execution.
scheduler.register_dag(
    dag,
    interval_seconds=3600,
    run_immediately=True
)


# Execute the test when the file is launched directly.
if __name__ == "__main__":

    try:
        # Start the scheduler.
        scheduler.start()

        # Wait for the DAG execution and retry to finish.
        time.sleep(8)

    finally:
        # Stop the scheduler and wait for active executions.
        scheduler.stop()

    # Retrieve the persisted DAG executions.
    stored_runs = metadata_store.get_dag_runs(
        dag_id=dag.dag_id
    )

    # Ensure that at least one execution was stored.
    assert stored_runs, "No DAG run was persisted."

    # Retrieve the latest execution.
    latest_run = stored_runs[0]

    # Verify that the DAG completed successfully.
    assert latest_run["status"] == "SUCCESS", (
        f"Unexpected DAG status: {latest_run['status']}"
    )

    # Retrieve all task executions for this DAG run.
    task_executions = metadata_store.get_task_executions(
        latest_run["run_id"]
    )

    # Verify that all three tasks have execution records.
    assert len(task_executions) == 3, (
        f"Expected 3 task executions, got {len(task_executions)}"
    )

    # Retrieve the validation task execution.
    validation_execution = next(
        execution
        for execution in task_executions
        if execution["task_id"] == "validate_data"
    )

    # Retrieve all attempts made by the validation task.
    validation_attempts = metadata_store.get_task_attempts(
        validation_execution["id"]
    )

    # Verify that the first attempt failed.
    assert validation_attempts[0]["status"] == "FAILED"

    # Verify that the retry succeeded.
    assert validation_attempts[-1]["status"] == "SUCCESS"

    # Verify that the validation task was executed twice.
    assert len(validation_attempts) == 2

    # Display the final test results.
    print("\n========== COMPLETE ORCHESTRATOR TEST ==========")
    print(f"DAG status: {latest_run['status']}")
    print(f"Persisted task executions: {len(task_executions)}")
    print(f"Validation attempts: {len(validation_attempts)}")
    print(f"First attempt: {validation_attempts[0]['status']}")
    print(f"Second attempt: {validation_attempts[-1]['status']}")
    print("PostgreSQL persistence: SUCCESS")
    print("END-TO-END TEST PASSED!")
