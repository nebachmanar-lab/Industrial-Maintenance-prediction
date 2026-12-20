
# Import datetime utilities to define the selected logical dates.
from datetime import datetime, timezone

# Import the DAG and Task classes.
from core.dag_manager import DAG
from core.task import Task

# Import the metadata store and backfill manager.
from core.metadata_store import MetadataStore
from core.backfill_manager import BackfillManager


# Define a simple task to test DAG execution.
def sample_task():
    # Print a message whenever the task executes.
    print("Sample task executed successfully.")


# Create a DAG dedicated to this test.
dag = DAG(
    dag_id="selective_backfill_test",
    description="Testing selective backfilling."
)

# Create the task and add it to the DAG.
task = Task(
    task_id="sample_task",
    function=sample_task
)

dag.add_task(task)

# Connect the backfill manager to PostgreSQL.
metadata_store = MetadataStore()

# Create the backfill manager.
backfill_manager = BackfillManager(
    dag=dag,
    metadata_store=metadata_store
)

# Define two specific logical dates.
selected_dates = [
    datetime(2026, 12, 11, tzinfo=timezone.utc),
    datetime(2026, 12, 13, tzinfo=timezone.utc)
]

# Execute a selective backfill for those dates.
results = backfill_manager.selective_backfill(
    logical_dates=selected_dates,
    mode="FULL"
)

# Display the results.
print("\nSELECTIVE BACKFILL RESULTS")

# Display each selected date and its execution status.
for result in results:
    print(
        f"Date: {result['logical_date']} | "
        f"Status: {result['status']} | "
        f"Run ID: {result['run_id']}"
    )
