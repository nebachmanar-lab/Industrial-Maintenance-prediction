
# Import the classes needed to build and execute the DAG.
from core.task import Task
from core.dag_manager import DAG
from core.dag_run import DAGRun
from core.task_execution import TaskExecution
from core.task_attempt import TaskAttempt
from core.execution_engine import ExecutionEngine
from core.metadata_store import MetadataStore
from core.execution_history import ExecutionHistory


# Store the names of tasks actually executed during recovery.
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


# Build a DAG containing four tasks.
dag = DAG("recovery_branching_test_dag")

dag.add_task(Task("task_a", task_a))
dag.add_task(Task("task_b", task_b))
dag.add_task(Task("task_c", task_c))
dag.add_task(Task("task_d", task_d))

# Define the branching dependencies.
dag.add_dependency("task_a", "task_b")
dag.add_dependency("task_b", "task_c")
dag.add_dependency("task_b", "task_d")


# Connect to PostgreSQL metadata storage.
metadata_store = MetadataStore()
print("Connected to PostgreSQL")


# Create a DAG run representing an interrupted execution.
dag_run = DAGRun(dag.dag_id)
dag_run.start()

# Save the original DAG run in RUNNING status.
metadata_store.save_dag_run(dag_run)


# Simulate Task A having already completed successfully.
execution_a = TaskExecution(dag_run.run_id, "task_a")
execution_a.start()
execution_a.finish("SUCCESS")
metadata_store.save_task_execution(execution_a)


# Simulate Task B having started but not finished.
execution_b = TaskExecution(dag_run.run_id, "task_b")
execution_b.start()

# Persist Task B as RUNNING.
task_b_execution_id = metadata_store.save_task_execution(execution_b)


# Create the first attempt for Task B.
attempt_b1 = TaskAttempt(
    dag_run.run_id,
    "task_b",
    task_execution_id=task_b_execution_id,
    attempt_number=1
)

# Mark the attempt as RUNNING to simulate interruption.
attempt_b1.start()
metadata_store.save_task_attempt(attempt_b1)


# Create the execution engine using the existing DAG.
engine = ExecutionEngine(dag, metadata_store)


# Resume the interrupted DAG run.
recovered_run = engine.resume(dag_run.run_id)


# Retrieve the final execution history from PostgreSQL.
history = ExecutionHistory(metadata_store)

task_executions = history.get_task_executions(dag_run.run_id)
task_attempts = history.get_task_attempts(dag_run.run_id)


# Display the recovery results.
print("\nRecovered DAG run:", recovered_run.run_id)
print("DAG status:", recovered_run.status)

print("\nTasks executed during recovery:", executed_tasks)

print("\nTask statuses:")

for execution in task_executions:
    print(f"  {execution['task_id']}: {execution['status']}")

print("\nTask B attempts:")

for attempt in task_attempts:
    if attempt["task_id"] == "task_b":
        print(
            f"  Attempt {attempt['attempt_number']}: "
            f"{attempt['status']} - {attempt['error']}"
        )


# Verify that the original successful task was not executed again.
assert "task_a" not in executed_tasks

# Verify that Task B was resumed.
assert "task_b" in executed_tasks

# Verify that both downstream branches were executed.
assert "task_c" in executed_tasks
assert "task_d" in executed_tasks

# Verify that every task completed successfully.
statuses = {
    execution["task_id"]: execution["status"]
    for execution in task_executions
}

assert statuses["task_a"] == "SUCCESS"
assert statuses["task_b"] == "SUCCESS"
assert statuses["task_c"] == "SUCCESS"
assert statuses["task_d"] == "SUCCESS"

# Verify that Task B has two attempts.
task_b_attempts = [
    attempt for attempt in task_attempts
    if attempt["task_id"] == "task_b"
]

assert len(task_b_attempts) == 2
assert task_b_attempts[0]["status"] == "FAILED"
assert task_b_attempts[1]["status"] == "SUCCESS"

# Verify the final DAG status.
assert recovered_run.status == "SUCCESS"

print("\nAll branching recovery tests passed!")
