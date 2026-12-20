
import time

from core.task import Task
from core.dag_manager import DAG
from core.execution_engine import ExecutionEngine


def slow_task():
    print("Starting slow task...")
    time.sleep(5)
    print("Slow task completed.")


def main():
    print("\n========== TIMEOUT TEST ==========")

    dag = DAG(
        dag_id="timeout_test",
        description="Test task execution timeout"
    )

    task = Task(
        task_id="slow_task",
        function=slow_task,
        max_retries=1,
        retry_delay=0,
        backoff_factor=1,
        timeout=1
    )

    dag.add_task(task)

    engine = ExecutionEngine(dag)
    dag_run = engine.execute()

    print("\nDAG status:", dag_run.status)
    print("Total attempts:", len(engine.task_attempts))

    assert dag_run.status == "FAILED"
    assert len(engine.task_attempts) == 2

    for attempt in engine.task_attempts:
        assert attempt.status == "FAILED"

    print("\nTIMEOUT TEST PASSED!")


if __name__ == "__main__":
    main()
