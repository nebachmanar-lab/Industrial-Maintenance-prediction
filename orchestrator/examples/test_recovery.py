# Import the DAG class used to define the workflow.
from core.dag_manager import DAG

# Import the task class used to define executable tasks.
from core.task import Task

# Import the DAG run model to create a simulated interrupted run.
from core.dag_run import DAGRun

# Import the task execution model to seed task history in PostgreSQL.
from core.task_execution import TaskExecution

# Import the task attempt model to create an unfinished attempt.
from core.task_attempt import TaskAttempt

# Import the PostgreSQL metadata store.
from core.metadata_store import MetadataStore

# Import the execution engine that contains the recovery method.
from core.execution_engine import ExecutionEngine


# Keep track of task functions that actually execute during recovery.
executed_tasks = []


# Define the first task, which should already be completed before recovery.
def task_a():

    # Record execution so the test can detect an unwanted rerun.
    executed_tasks.append("task_a")


# Define the second task, which should run during recovery.
def task_b():

    # Record execution so the test can verify that recovery resumed it.
    executed_tasks.append("task_b")


# Run the recovery test when this file is executed directly.
if __name__ == "__main__":

    # Connect to the existing PostgreSQL metadata database.
    metadata_store = MetadataStore()

    # Confirm that PostgreSQL is reachable before creating test records.
    print("Connected to:", metadata_store.test_connection().split(",")[0])

    # Create a DAG containing the two test tasks.
    dag = DAG(
        dag_id="recovery_test_dag",
        description="Tests recovery of an interrupted DAG run"
    )

    # Register the first task with no retries needed for this test.
    dag.add_task(
        Task(
            task_id="task_a",
            function=task_a,
            max_retries=2,
            retry_delay=0,
            backoff_factor=1
        )
    )

    # Register the second task with a retry allowance for the interrupted attempt.
    dag.add_task(
        Task(
            task_id="task_b",
            function=task_b,
            max_retries=2,
            retry_delay=0,
            backoff_factor=1
        )
    )

    # Make task_b depend on task_a so dependency-aware recovery is tested.
    dag.add_dependency("task_a", "task_b")

    # Create a DAG run and leave it in RUNNING status in PostgreSQL.
    interrupted_run = DAGRun(dag.dag_id)
    interrupted_run.start()
    metadata_store.save_dag_run(interrupted_run)

    # Create a successful historical execution for task_a.
    completed_execution = TaskExecution(
        interrupted_run.run_id,
        "task_a"
    )
    completed_execution.start()
    completed_execution.finish("SUCCESS")
    metadata_store.save_task_execution(completed_execution)

    # Create a RUNNING historical execution for task_b.
    interrupted_execution = TaskExecution(
        interrupted_run.run_id,
        "task_b"
    )
    interrupted_execution.start()
    interrupted_execution_id = metadata_store.save_task_execution(
        interrupted_execution
    )

    # Create an attempt for task_b and leave it RUNNING to simulate interruption.
    interrupted_attempt = TaskAttempt(
        run_id=interrupted_run.run_id,
        task_id="task_b",
        attempt_number=1,
        task_execution_id=interrupted_execution_id
    )
    interrupted_attempt.start()
    metadata_store.save_task_attempt(interrupted_attempt)

    # Build the engine using the same DAG definition and PostgreSQL store.
    engine = ExecutionEngine(
        dag=dag,
        metadata_store=metadata_store
    )

    # Resume the original run using its existing database run ID.
    recovered_run = engine.resume(str(interrupted_run.run_id))

    # Retrieve the persisted task executions after recovery.
    saved_executions = metadata_store.get_task_executions(
        str(interrupted_run.run_id)
    )

    # Index task execution records by task ID for clear assertions.
    saved_executions_by_task = {
        execution["task_id"]: execution
        for execution in saved_executions
    }

    # Retrieve the attempt history for task_b using its database execution ID.
    saved_task_b_attempts = metadata_store.get_task_attempts(
        saved_executions_by_task["task_b"]["id"]
    )

    # Verify that recovery kept the original DAG run ID.
    assert str(recovered_run.run_id) == str(interrupted_run.run_id)

    # Verify that the previously successful task was not executed again.
    assert "task_a" not in executed_tasks

    # Verify that the interrupted task was executed during recovery.
    assert executed_tasks == ["task_b"]

    # Verify that the overall DAG run completed successfully.
    assert recovered_run.status == "SUCCESS"

    # Verify that both task execution records are now successful.
    assert saved_executions_by_task["task_a"]["status"] == "SUCCESS"
    assert saved_executions_by_task["task_b"]["status"] == "SUCCESS"

    # Verify that the interrupted attempt was marked as failed.
    assert saved_task_b_attempts[0]["attempt_number"] == 1
    assert saved_task_b_attempts[0]["status"] == "FAILED"

    # Verify that recovery created a new successful second attempt.
    assert saved_task_b_attempts[1]["attempt_number"] == 2
    assert saved_task_b_attempts[1]["status"] == "SUCCESS"

    # Display the final result and the attempt history.
    print("\nRecovered DAG run:", recovered_run.run_id)
    print("DAG status:", recovered_run.status)
    print("Tasks actually executed during recovery:", executed_tasks)
    print("Task A status:", saved_executions_by_task["task_a"]["status"])
    print("Task B status:", saved_executions_by_task["task_b"]["status"])
    print("Task B attempts:")

    # Print each persisted attempt in its execution order.
    for attempt in saved_task_b_attempts:
        print(
            f"  Attempt {attempt['attempt_number']}: "
            f"{attempt['status']} - {attempt['error']}"
        )

    # Confirm that every recovery assertion passed.
    print("\nAll recovery tests passed!")
