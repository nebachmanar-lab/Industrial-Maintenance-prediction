
# Import datetime utilities for defining the historical date range.
from datetime import datetime, timedelta, timezone

# Import the backfill manager.
from core.backfill_manager import BackfillManager

# Import the metadata store.
from core.metadata_store import MetadataStore

# Import the DAG definition.
from core.dag_manager import DAG

# Import the Task definition.
from core.task import Task


# Define a simple task for testing the orchestrator.
def sample_task():

    # Display a message whenever the task executes.
    print("Executing historical task...")


def main():

    # Create a DAG for testing backfill.
    dag = DAG("backfill_test")

    # Create a task belonging to this DAG.
    task = Task(
        task_id="sample_task",
        function=sample_task
    )

    # Register the task inside the DAG.
    dag.add_task(task)

    # Initialize the PostgreSQL metadata store.
    metadata_store = MetadataStore()

    # Create the backfill manager.
    backfill_manager = BackfillManager(
        dag,
        metadata_store
    )

    # Define a timezone-aware historical start date.
    start_date = datetime(
        2026, 12, 10, 0, 0,
        tzinfo=timezone.utc
    )

    # Define a timezone-aware historical end date.
    end_date = datetime(
        2026, 12, 13, 0, 0,
        tzinfo=timezone.utc
    )

    # Execute a full backfill over four daily logical dates.
    print("\n========== FULL BACKFILL ==========")

    full_results = backfill_manager.full_backfill(
        start_date,
        end_date
    )

    # Display the results of the full backfill.
    for result in full_results:
        print(result)

    # Execute incremental backfill over the same date range.
    print("\n========== INCREMENTAL BACKFILL ==========")

    incremental_results = backfill_manager.incremental_backfill(
        start_date,
        end_date
    )

    # Display the results of incremental backfill.
    for result in incremental_results:
        print(result)


# Execute the example when the file is run directly.
if __name__ == "__main__":
    main()
