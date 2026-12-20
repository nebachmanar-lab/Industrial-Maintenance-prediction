
# Import logging to display scheduler execution information.
import logging

# Import time to control how long the scheduler runs during the test.
import time

# Import the PostgreSQL Metadata Store.
from core.metadata_store import MetadataStore

# Import the Task class.
from core.task import Task

# Import the DAG class.
from core.dag_manager import DAG

# Import the Scheduler class.
from core.scheduler import Scheduler


# Configure the logging format and level.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


# Define the first task: simulate retrieving sensor data.
def fetch_sensor_data():
    print("Fetching industrial sensor data...")


# Define the second task: simulate validating sensor measurements.
def validate_sensor_data():
    print("Validating sensor measurements...")


# Define the third task: simulate storing sensor measurements.
def store_sensor_data():
    print("Saving measurements...")


# Create the predictive maintenance DAG.
dag = DAG(
    dag_id="predictive_maintenance",
    description="Scheduled predictive maintenance workflow"
)


# Add the three tasks to the DAG.
dag.add_task(Task("fetch_data", fetch_sensor_data))
dag.add_task(Task("validate_data", validate_sensor_data))
dag.add_task(Task("store_data", store_sensor_data))


# Define the execution order through task dependencies.
dag.add_dependency("fetch_data", "validate_data")
dag.add_dependency("validate_data", "store_data")


# Create the PostgreSQL Metadata Store.
metadata_store = MetadataStore()


# Create the Scheduler and give it access to the Metadata Store.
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


# Run the test only when this file is executed directly.
if __name__ == "__main__":

    try:

        # Start automatic scheduling.
        scheduler.start()

        # Allow the scheduler to execute the DAG.
        time.sleep(7)

        # Pause automatic scheduling.
        print("\n--- PAUSING DAG ---")
        scheduler.pause_dag("predictive_maintenance")

        # Display the current scheduling information.
        print(scheduler.get_schedule_info())

        # Keep the DAG paused for three seconds.
        time.sleep(3)

        # Manually execute the DAG while it is paused.
        print("\n--- MANUAL TRIGGER ---")
        scheduler.trigger_dag("predictive_maintenance")

        # Allow the manual execution to finish.
        time.sleep(3)

        # Resume automatic scheduling.
        print("\n--- RESUMING DAG ---")
        scheduler.resume_dag("predictive_maintenance")

        # Display the updated scheduling information.
        print(scheduler.get_schedule_info())

        # Allow another automatic execution.
        time.sleep(7)

    except KeyboardInterrupt:

        # Handle a manual interruption.
        print("Stopping scheduler...")

    finally:

        # Stop the scheduler and wait for active executions.
        scheduler.stop()

        # Retrieve all persisted runs for this DAG.
        stored_runs = metadata_store.get_dag_runs(
            dag_id=dag.dag_id
        )

        # Display the number of executions saved in PostgreSQL.
        print("\n--- SCHEDULER PERSISTENCE TEST ---")
        print(f"Stored DAG runs: {len(stored_runs)}")

        # Display the details of each stored execution.
        for run in stored_runs:
            print(
                f"Run ID: {run['run_id']} | "
                f"Status: {run['status']} | "
                f"Logical date: {run['logical_date']}"
            )

        # Verify that at least one execution was persisted.
        assert len(stored_runs) > 0, (
            "No scheduler executions were saved in PostgreSQL."
        )

        # Confirm that the persistence test passed.
        print("Scheduler persistence test passed!")
