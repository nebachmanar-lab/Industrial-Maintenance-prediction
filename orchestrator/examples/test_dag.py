from core.task import Task
from core.dag_manager import DAG


# Dummy functions for testing
def extract_data():
    pass


def transform_data():
    pass


# Test 1: Create a DAG
dag = DAG("predictive_maintenance")

assert dag.dag_id == "predictive_maintenance"
print("Test 1 passed: DAG created successfully")


# Test 2: Add Task objects
extract_task = Task("extract", extract_data)
transform_task = Task("transform", transform_data)

dag.add_task(extract_task)
dag.add_task(transform_task)

assert "extract" in dag.tasks
assert "transform" in dag.tasks
print("Test 2 passed: Tasks registered successfully")


# Test 3: Check Task Manager registration
assert "extract" in dag.task_manager.tasks
assert "transform" in dag.task_manager.tasks
print("Test 3 passed: Task Manager registration successful")


# Test 4: Add a dependency
dag.add_dependency("extract", "transform")

assert ("extract", "transform") in dag.dependencies
print("Test 4 passed: Dependency added successfully")


# Test 5: Reject duplicate dependencies
try:
    dag.add_dependency("extract", "transform")
    assert False, "Duplicate dependency was not rejected"
except ValueError:
    print("Test 5 passed: Duplicate dependency rejected")


# Test 6: Reject unknown tasks
try:
    dag.add_dependency("extract", "load")
    assert False, "Unknown task was not rejected"
except ValueError:
    print("Test 6 passed: Unknown task rejected")


# Test 7: Reject non-Task objects
try:
    dag.add_task("load")
    assert False, "Invalid task was not rejected"
except TypeError:
    print("Test 7 passed: Invalid task object rejected")