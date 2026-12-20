
from core.metadata_store import MetadataStore
from core.dag_run import DAGRun
from core.task_execution import TaskExecution


def main():
    store = MetadataStore()

    # 1. Create and save a DAG run
    dag_run = DAGRun("predictive_maintenance")

    dag_run.start()
    store.save_dag_run(dag_run)

    print("DAG run saved:", dag_run.run_id)

    # 2. Create and save a task execution
    task = TaskExecution(
        run_id=dag_run.run_id,
        task_id="fetch_sensor_data"
    )

    task.start()
    store.save_task_execution(task)

    # 3. Finish the task and update its database record
    task.finish("SUCCESS")
    store.save_task_execution(task)

    print("Task execution saved:", task.status)

    # 4. Finish the DAG run and update its record
    dag_run.finish("SUCCESS")
    store.save_dag_run(dag_run)

    print("DAG run finished:", dag_run.status)

    # 5. Retrieve saved records
    print("\n--- DAG RUNS ---")
    runs = store.get_dag_runs("predictive_maintenance")

    for run in runs:
        print(run)

    print("\n--- TASK EXECUTIONS ---")
    executions = store.get_task_executions(dag_run.run_id)

    for execution in executions:
        print(execution)

    print("\nPostgreSQL metadata test completed successfully!")


if __name__ == "__main__":
    main()
