from core.task import Task
from core.dag_manager import DAG
from core.dependency_resolver import DependencyResolver


def dummy_task():
    pass


# Test 1: Independent tasks
dag = DAG("independent_tasks")

dag.add_task(Task("extract", dummy_task))
dag.add_task(Task("load", dummy_task))
dag.add_task(Task("validate", dummy_task))

resolver = DependencyResolver(dag)

order = resolver.get_execution_order()

assert len(order) == 3
assert set(order) == {"extract", "load", "validate"}

print("Test 1 passed: Independent tasks handled correctly")


# Test 2: Circular dependency detection
dag = DAG("circular_workflow")

dag.add_task(Task("extract", dummy_task))
dag.add_task(Task("transform", dummy_task))
dag.add_task(Task("load", dummy_task))

dag.add_dependency("extract", "transform")
dag.add_dependency("transform", "load")
dag.add_dependency("load", "extract")

resolver = DependencyResolver(dag)

try:
    resolver.get_execution_order()
    assert False, "Cycle was not detected"

except ValueError as error:
    assert str(error) == "Cycle detected in DAG dependencies"
    print("Test 2 passed: Circular dependency detected")

def test_get_downstream_tasks():

    dag = DAG("test_dag")

    for task_id in ["extract", "validate", "transform", "load"]:
        dag.add_task(Task(task_id, lambda: None))

    dag.add_dependency("extract", "validate")
    dag.add_dependency("validate", "transform")
    dag.add_dependency("transform", "load")

    resolver = DependencyResolver(dag)

    result = resolver.get_downstream_tasks("validate")

    assert result == {"transform", "load"}

test_get_downstream_tasks()
print("Test 3 passed: Downstream tasks identified correctly")