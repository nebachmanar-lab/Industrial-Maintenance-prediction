
# Import the classes required to build and recover the DAG.
from core.task import Task
from core.dag_manager import DAG
from core.dag_run import DAGRun
from core.task_execution import TaskExecution
from core.task_attempt import TaskAttempt
from core.execution_engine import ExecutionEngine
from core.metadata_store import MetadataStore
from core.execution_history import ExecutionHistory


# Track which tasks are actually executed during recovery.
executed_tasks = []


# Define Task A.
def task_a():
    executed_tasks.append("task_a")
    print("Task A executed")


# Define Task B.
def task_b():
    executed_tasks.append("task_b")
    print("Task B executed")


# Define Task C.
def task_c():
    executed_tasks.append("task_c")
    print("Task C executed")


# Define Task D.
def task_d():
    executed_tasks.append("task_d")
    print("Task D executed")


# Create the DAG.
dag = DAG("recovery_partial_branch_test_dag")

# Register all four tasks.
dag.add_task(Task("task_a", task_a))
dag.add_task(Task("task_b", task_b))
dag.add_task(Task("task_c", task_c))
dag.add_task(Task("task_d", task_d))

# Define the dependencies.
dag.add_dependency("task_a", "task_b")
dag.add_dependency("task_b", "task_c")
dag.add_dependency("task_b", "task_d")


# Connect to the PostgreSQL metadata database.
metadata_store = MetadataStore()
print("Connected to PostgreSQL")


# Create a DAG run and mark it as RUNNING.
dag_run = DAGRun(dag.dag_id)
dag_run.start()
metadata_store.save_dag_run(dag_run)


# Simulate Tasks A, B and C as already completed successfully.
for task_id in ["task_a", "task_b", "task_c"]:

    # Create and start the task execution record.
    execution = TaskExecution(dag_run.run_id, task_id)
    execution.start()

    # Mark the task execution as successful.
    execution.finish("SUCCESS")

    # Save the completed execution in PostgreSQL.
    metadata_store.save_task_execution(execution)


# Simulate Task D as an interrupted execution.
execution_d = TaskExecution(dag_run.run_id, "task_d")
execution_d.start()

# Persist Task D as RUNNING and retrieve its database ID.
task_d_execution_id = metadata_store.save_task_execution(execution_d)


# Create the first attempt for Task D.
attempt_d1 = TaskAttempt(
    dag_run.run_id,
    "task_d",
    task_execution_id=task_d_execution_id,
    attempt_number=1
)

# Start the attempt but do not finish it.
# This simulates the orchestrator stopping during execution.
attempt_d1.start()
metadata_store.save_task_attempt(attempt_d1)


# Create the execution engine.
engine = ExecutionEngine(dag, metadata_store)


# Resume the original DAG run.
recovered_run = engine.resume(dag_run.run_id)


# Retrieve the final task execution and attempt history.
history = ExecutionHistory(metadata_store)
task_executions = history.get_task_executions(dag_run.run_id)
task_attempts = history.get_task_attempts(dag_run.run_id)


# Display the recovery results.
print("\nRecovered DAG run:", recovered_run.run_id)
print("DAG status:", recovered_run.status)

print("\nTasks executed during recovery:", executed_tasks)

print("\nFinal task statuses:")

for execution in task_executions:
    print(f"  {execution['task_id']}: {execution['status']}")

print("\nTask D attempts:")

for attempt in task_attempts:
    if attempt["task_id"] == "task_d":
        print(
            f"  Attempt {attempt['attempt_number']}: "
            f"{attempt['status']} - {attempt['error']}"
        )


# Verify that completed tasks were not executed again.
assert "task_a" not in executed_tasks
assert "task_b" not in executed_tasks
assert "task_c" not in executed_tasks

# Verify that only Task D was executed.
assert executed_tasks == ["task_d"]

# Verify the final status of every task.
statuses = {
    execution["task_id"]: execution["status"]
    for execution in task_executions
}

assert statuses["task_a"] == "SUCCESS"
assert statuses["task_b"] == "SUCCESS"
assert statuses["task_c"] == "SUCCESS"
assert statuses["task_d"] == "SUCCESS"

# Verify that Task D has two attempts.
task_d_attempts = [
    attempt for attempt in task_attempts
    if attempt["task_id"] == "task_d"
]

assert len(task_d_attempts) == 2
assert task_d_attempts[0]["status"] == "FAILED"
assert task_d_attempts[1]["status"] == "SUCCESS"

# Verify that the recovered DAG completed successfully.
assert recovered_run.status == "SUCCESS"

print("\nAll partial branch recovery tests passed!")
