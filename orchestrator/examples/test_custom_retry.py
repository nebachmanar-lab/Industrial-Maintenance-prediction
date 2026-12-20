
from core.task import Task
from core.dag_manager import DAG
from core.execution_engine import ExecutionEngine


class TemporaryDataError(Exception):
    """Simulates a temporary data-source error."""


attempt_counter = 0


def flaky_data_task():
    global attempt_counter
    attempt_counter += 1

    print(f"Executing task: attempt {attempt_counter}")

    if attempt_counter == 1:
        raise TemporaryDataError("Temporary data-source failure")

    print("Data retrieved successfully.")


def main():
    global attempt_counter
    attempt_counter = 0

    print("\n========== CUSTOM RETRY TEST ==========")

    dag = DAG(
        dag_id="custom_retry_test",
        description="Test configurable retryable exceptions"
    )

    task = Task(
        task_id="fetch_data",
        function=flaky_data_task,
        max_retries=2,
        retry_delay=1,
        backoff_factor=1,
        retryable_exceptions=(TemporaryDataError,)
    )

    dag.add_task(task)

    engine = ExecutionEngine(dag)
    dag_run = engine.execute()

    print("\nDAG status:", dag_run.status)
    print("Total attempts:", len(engine.task_attempts))

    assert dag_run.status == "SUCCESS"
    assert attempt_counter == 2
    assert len(engine.task_attempts) == 2

    assert engine.task_attempts[0].status == "FAILED"
    assert engine.task_attempts[1].status == "SUCCESS"

    print("\nCUSTOM RETRY TEST PASSED!")


if __name__ == "__main__":
    main()
