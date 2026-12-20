
from core.task import Task
from core.dag_manager import DAG
from core.execution_engine import ExecutionEngine


def fetch_data():
    print("Fetching sensor data...")


def validate_data():
    print("Validating sensor data...")

    raise ValueError("Invalid sensor measurements")


def save_data():
    print("Saving sensor data...")


if __name__ == "__main__":

    dag = DAG("failure_test")

    dag.add_task(Task("fetch_data", fetch_data))
    dag.add_task(Task("validate_data", validate_data))
    dag.add_task(Task("save_data", save_data))

    dag.add_dependency("fetch_data", "validate_data")
    dag.add_dependency("validate_data", "save_data")

    engine = ExecutionEngine(dag)

    dag_run = engine.execute()

    print("\n========== DAG RUN HISTORY ==========")

    print("DAG ID:", dag_run.dag_id)
    print("Status:", dag_run.status)
    print("Duration:", dag_run.duration)

    print("\n========== TASK EXECUTION HISTORY ==========")

    for execution in engine.task_executions:

        print("\nTask:", execution.task_id)
        print("Status:", execution.status)
        print("Retries:", execution.retry_count)
        print("Error:", execution.error)
