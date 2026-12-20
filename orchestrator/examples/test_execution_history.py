
from core.execution_history import ExecutionHistory


def main():

    history = ExecutionHistory()

    print("\n========== ALL DAG RUNS ==========")

    runs = history.get_runs("predictive_maintenance")

    for run in runs:
        print(
            f"DAG: {run['dag_id']} | "
            f"Status: {run['status']} | "
            f"Run ID: {run['run_id']}"
        )

    if not runs:
        print("No executions found.")
        return

    # Retrieve the most recent run.
    latest_run = runs[0]

    print("\n========== SPECIFIC RUN ==========")

    selected_run = history.get_run(
        latest_run["run_id"]
    )

    print(selected_run)

    # Retrieve its task executions.
    print("\n========== TASK EXECUTIONS ==========")

    tasks = history.get_task_executions(
        latest_run["run_id"]
    )

    for task in tasks:
        print(
            f"Task: {task['task_id']} | "
            f"Status: {task['status']} | "
            f"Retries: {task['retry_count']}"
        )

    # Retrieve failed runs.
    print("\n========== FAILED RUNS ==========")

    failed_runs = history.get_failed_runs(
        "predictive_maintenance"
    )

    for run in failed_runs:
        print(
            f"Run ID: {run['run_id']} | "
            f"Status: {run['status']}"
        )

    if not failed_runs:
        print("No failed runs found.")

    # Generate a complete report.
    print(history.format_run(latest_run["run_id"]))


if __name__ == "__main__":
    main()
