
import logging

from core.dag_manager import DAG
from core.task import Task
from core.execution_engine import ExecutionEngine
from core.metadata_store import MetadataStore


# --------------------------------------------------
# Define task functions
# --------------------------------------------------

def fetch_sensor_data():
    print("Fetching sensor data...")
    return True


def validate_sensor_data():
    print("Validating sensor data...")
    return True


def save_sensor_data():
    print("Saving sensor data...")
    return True


# --------------------------------------------------
# Build the DAG
# --------------------------------------------------

def build_dag():

    dag = DAG(
        dag_id="predictive_maintenance",
        description="Persistent execution history test"
    )

    dag.add_task(
        Task(
            task_id="fetch_sensor_data",
            function=fetch_sensor_data
        )
    )

    dag.add_task(
        Task(
            task_id="validate_sensor_data",
            function=validate_sensor_data
        )
    )

    dag.add_task(
        Task(
            task_id="save_sensor_data",
            function=save_sensor_data
        )
    )

    dag.add_dependency(
        "fetch_sensor_data",
        "validate_sensor_data"
    )

    dag.add_dependency(
        "validate_sensor_data",
        "save_sensor_data"
    )

    return dag


# --------------------------------------------------
# Execute DAG and test PostgreSQL persistence
# --------------------------------------------------

def main():

    print("\nCreating DAG...")

    dag = build_dag()

    print("Connecting to PostgreSQL...")

    metadata_store = MetadataStore()

    print("Starting execution engine...")

    engine = ExecutionEngine(
        dag,
        metadata_store=metadata_store
    )

    print("\nExecuting DAG...\n")

    dag_run = engine.execute()

    print("\n========== EXECUTION RESULT ==========")

    print("DAG ID:", dag_run.dag_id)
    print("Run ID:", dag_run.run_id)
    print("DAG Status:", dag_run.status)
    print("Duration:", dag_run.duration, "seconds")

    print("\n========== TASK HISTORY ==========")

    for execution in engine.task_executions:

        if execution.run_id == dag_run.run_id:

            print(
                f"Task: {execution.task_id} | "
                f"Status: {execution.status} | "
                f"Retries: {execution.retry_count} | "
                f"Error: {execution.error}"
            )

    print("\n========== POSTGRESQL VERIFICATION ==========")

    saved_runs = metadata_store.get_dag_runs(
        dag_run.dag_id
    )

    saved_tasks = metadata_store.get_task_executions(
        dag_run.run_id
    )

    print("\nSaved DAG runs:")

    for run in saved_runs:
        print(run)

    print("\nSaved task executions:")

    for task in saved_tasks:
        print(task)

    print("\nPersistence errors:", engine.persistence_errors)

    print("\nPersistent execution test completed!")


# IMPORTANT: Required for multiprocessing with spawn.
# It also makes this file safe to import without executing the DAG.
if __name__ == "__main__":
    main()
