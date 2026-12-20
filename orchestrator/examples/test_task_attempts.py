
# Import Task and DAG classes to construct a test workflow.
from core.task import Task
from core.dag_manager import DAG

# Import the execution engine.
from core.execution_engine import ExecutionEngine

# Import the PostgreSQL metadata manager.
from core.metadata_store import MetadataStore

# Import the execution history manager.
from core.execution_history import ExecutionHistory


# Keep track of how many times the test function is called.
attempt_counter = 0


# Define a task that fails twice before succeeding.
def flaky_sensor_task():

    # Allow the function to update the global counter.
    global attempt_counter

    # Increment the number of execution attempts.
    attempt_counter += 1

    # Display the current attempt number.
    print(f"Executing sensor task: attempt {attempt_counter}")

    # Simulate a temporary failure on the first two attempts.
    if attempt_counter <= 2:

        # Raise a retryable exception.
        raise ConnectionError(
            f"Simulated connection failure on attempt {attempt_counter}"
        )

    # Allow the third attempt to complete successfully.
    print("Sensor task completed successfully.")


# Build the test DAG.
def build_dag():

    # Create a DAG dedicated to testing attempt history.
    dag = DAG(
        dag_id="attempt_history_test",
        description="Test individual task attempt persistence"
    )

    # Create the task with two allowed retries.
    task = Task(
        task_id="flaky_sensor_task",
        function=flaky_sensor_task,
        max_retries=2,
        retry_delay=1,
        backoff_factor=1
    )

    # Add the task to the DAG.
    dag.add_task(task)

    # Return the completed DAG.
    return dag


# Execute the test.
def main():

    # Display the test title.
    print("\n========== TASK ATTEMPT TEST ==========")

    # Build the DAG.
    dag = build_dag()

    # Initialize the PostgreSQL metadata store.
    metadata_store = MetadataStore()

    # Create the execution engine with persistence enabled.
    engine = ExecutionEngine(
        dag,
        metadata_store=metadata_store
    )

    # Execute the DAG.
    dag_run = engine.execute()

    # Display the final DAG status.
    print("\nDAG status:", dag_run.status)

    # Create the history manager.
    history = ExecutionHistory(metadata_store)

    # Retrieve the individual attempts for the task.
    attempts = history.get_task_attempts(
        dag_run.run_id,
        "flaky_sensor_task"
    )

    # Display the saved attempts.
    print("\n========== SAVED ATTEMPTS ==========")

    # Iterate through the attempts.
    for attempt in attempts:

        # Print the attempt's details.
        print(
            f"Attempt: {attempt['attempt_number']} | "
            f"Status: {attempt['status']} | "
            f"Error: {attempt['error']}"
        )

    # Display the complete formatted report.
    print(history.format_run(dag_run.run_id))

    # Verify that the task succeeded.
    assert dag_run.status == "SUCCESS"

    # Verify that exactly three attempts were saved.
    assert len(attempts) == 3

    # Verify that the first attempt failed.
    assert attempts[0]["status"] == "FAILED"

    # Verify that the second attempt failed.
    assert attempts[1]["status"] == "FAILED"

    # Verify that the third attempt succeeded.
    assert attempts[2]["status"] == "SUCCESS"

    # Confirm that all expected results were obtained.
    print("\nAll task attempt tests passed!")


# Run the test only when this file is executed directly.
if __name__ == "__main__":
    main()
