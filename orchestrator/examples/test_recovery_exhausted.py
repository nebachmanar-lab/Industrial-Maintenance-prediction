
# Import the DAG class used to define the workflow.
from core.dag_manager import DAG

# Import the Task class used to define executable tasks.
from core.task import Task

# Import the DAG run model.
from core.dag_run import DAGRun

# Import the task execution history model.
from core.task_execution import TaskExecution

# Import the individual task attempt model.
from core.task_attempt import TaskAttempt

# Import the PostgreSQL metadata store.
from core.metadata_store import MetadataStore

# Import the execution engine.
from core.execution_engine import ExecutionEngine


# Track tasks that actually execute during recovery.
executed_tasks = []


# Define a task that must already be completed.
def task_a():

    # Record execution if recovery incorrectly reruns this task.
    executed_tasks.append("task_a")


# Define a task whose retry allowance has been exhausted.
def task_b():

    # Record execution if recovery incorrectly starts another attempt.
    executed_tasks.append("task_b")


# Define a downstream task that must remain blocked.
def task_c():

    # Record execution if a blocked task runs unexpectedly.
    executed_tasks.append("task_c")


# Run the test when this file is executed directly.
if __name__ == "__main__":

    # Connect to PostgreSQL.
    metadata_store = MetadataStore()

    # Verify that the database is reachable.
    print(
        "Connected to:",
        metadata_store.test_connection().split(",")[0]
    )

    # Create a DAG for the exhausted-retry recovery test.
    dag = DAG(
        dag_id="recovery_exhausted_test_dag",
        description="Tests recovery when the retry allowance is exhausted"
    )

    # Register Task A with no retry allowance.
    dag.add_task(
        Task(
            task_id="task_a",
            function=task_a,
            max_retries=0,
            retry_delay=0
        )
    )

    # Register Task B with two retries.
    dag.add_task(
        Task(
            task_id="task_b",
            function=task_b,
            max_retries=2,
            retry_delay=0,
            backoff_factor=1
        )
    )

    # Register Task C with no retry allowance.
    dag.add_task(
        Task(
            task_id="task_c",
            function=task_c,
            max_retries=0,
            retry_delay=0
        )
    )

    # Make Task B depend on Task A.
    dag.add_dependency("task_a", "task_b")

    # Make Task C depend on Task B.
    dag.add_dependency("task_b", "task_c")

    # Create a DAG run that remains marked as RUNNING.
    interrupted_run = DAGRun(dag.dag_id)
    interrupted_run.start()
    metadata_store.save_dag_run(interrupted_run)

    # Create the historical execution for Task A.
    completed_execution = TaskExecution(
        interrupted_run.run_id,
        "task_a"
    )

    # Mark Task A as started.
    completed_execution.start()

    # Mark Task A as successfully completed.
    completed_execution.finish("SUCCESS")

    # Persist Task A's successful execution.
    metadata_store.save_task_execution(completed_execution)

    # Create the historical execution for Task B.
    interrupted_execution = TaskExecution(
        interrupted_run.run_id,
        "task_b"
    )

    # Mark Task B as started.
    interrupted_execution.start()

    # Record the two retries already consumed.
    interrupted_execution.record_retry()
    interrupted_execution.record_retry()

    # Persist Task B and retrieve its database ID.
    task_b_execution_id = metadata_store.save_task_execution(
        interrupted_execution
    )

    # Create the first two failed attempts.
    for attempt_number in (1, 2):

        # Create an individual attempt.
        attempt = TaskAttempt(
            run_id=interrupted_run.run_id,
            task_id="task_b",
            attempt_number=attempt_number,
            task_execution_id=task_b_execution_id
        )

        # Mark the attempt as started.
        attempt.start()

        # Mark the attempt as failed.
        attempt.finish(
            "FAILED",
            error=f"Simulated failure on attempt {attempt_number}"
        )

        # Persist the failed attempt.
        metadata_store.save_task_attempt(attempt)

    # Create the third attempt, which will simulate interruption.
    interrupted_attempt = TaskAttempt(
        run_id=interrupted_run.run_id,
        task_id="task_b",
        attempt_number=3,
        task_execution_id=task_b_execution_id
    )

    # Start the third attempt.
    interrupted_attempt.start()

    # Leave it RUNNING to simulate an unexpected interruption.
    metadata_store.save_task_attempt(interrupted_attempt)

    # Build the execution engine using the existing DAG and database.
    engine = ExecutionEngine(
        dag=dag,
        metadata_store=metadata_store
    )

    # Attempt to recover the original DAG run.
    recovered_run = engine.resume(str(interrupted_run.run_id))

    # Retrieve all persisted task executions.
    saved_executions = metadata_store.get_task_executions(
        str(interrupted_run.run_id)
    )

    # Index execution records by task ID.
    executions_by_task = {
        execution["task_id"]: execution
        for execution in saved_executions
    }

    # Retrieve Task B's individual attempt history.
    task_b_attempts = metadata_store.get_task_attempts(
        executions_by_task["task_b"]["id"]
    )

    # Verify that recovery preserved the original run ID.
    assert str(recovered_run.run_id) == str(interrupted_run.run_id)

    # Verify that Task A was not executed again.
    assert "task_a" not in executed_tasks

    # Verify that Task B was not executed after exhausting retries.
    assert "task_b" not in executed_tasks

    # Verify that Task C was not executed.
    assert "task_c" not in executed_tasks

    # Verify that the DAG finished with FAILED status.
    assert recovered_run.status == "FAILED"

    # Verify that Task A remains successful.
    assert executions_by_task["task_a"]["status"] == "SUCCESS"

    # Verify that Task B is marked as failed.
    assert executions_by_task["task_b"]["status"] == "FAILED"

    # Verify that Task C was blocked.
    assert executions_by_task["task_c"]["status"] == "BLOCKED"

    # Verify that all three attempts are present.
    assert len(task_b_attempts) == 3

    # Verify that the first two attempts remain failed.
    assert task_b_attempts[0]["status"] == "FAILED"
    assert task_b_attempts[1]["status"] == "FAILED"

    # Verify that the interrupted third attempt was marked as failed.
    assert task_b_attempts[2]["status"] == "FAILED"

    # Display the final recovery result.
    print("\nRecovered DAG run:", recovered_run.run_id)
    print("DAG status:", recovered_run.status)
    print("Tasks executed during recovery:", executed_tasks)

    # Display each task's final status.
    print("\nTask statuses:")

    for task_id, execution in executions_by_task.items():
        print(f"  {task_id}: {execution['status']}")

    # Display Task B's attempt history.
    print("\nTask B attempts:")

    for attempt in task_b_attempts:
        print(
            f"  Attempt {attempt['attempt_number']}: "
            f"{attempt['status']} - {attempt['error']}"
        )

    # Confirm that every assertion passed.
    print("\nAll exhausted-retry recovery tests passed!")
