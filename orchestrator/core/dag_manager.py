# Import TaskManager to manage the tasks belonging to each DAG
from core.task_manager import TaskManager

# Import Task to check that we are adding valid Task objects
from core.task import Task


class DAG:
    def __init__(self, dag_id, description=None):

        # Make sure the DAG has an ID
        if not dag_id:
            raise ValueError("DAG ID cannot be empty")

        # Store the DAG's unique identifier
        self.dag_id = dag_id

        # Store the DAG's optional description
        self.description = description

        # Create a separate Task Manager for this DAG
        self.task_manager = TaskManager()

        # Store the Task objects registered in this DAG
        self.tasks = {}

        # Store the dependencies between tasks
        self.dependencies = []

    def add_task(self, task):

        # Check that the received object is an instance of Task
        if not isinstance(task, Task):
            raise TypeError("Expected a Task object")

        # Register the task in the Task Manager
        self.task_manager.add_task(task)

        # Store the same task in the DAG dictionary using its ID as the key
        self.tasks[task.task_id] = task

    def add_dependency(self, upstream_task, downstream_task):

        # Check that the upstream task exists in this DAG
        if upstream_task not in self.tasks:
            raise ValueError(f"Task '{upstream_task}' does not exist")

        # Check that the downstream task exists in this DAG
        if downstream_task not in self.tasks:
            raise ValueError(f"Task '{downstream_task}' does not exist")

        # Prevent a task from depending on itself
        if upstream_task == downstream_task:
            raise ValueError("A task cannot depend on itself")

        # Represent the dependency as a tuple (prerequisite, dependent)
        dependency = (upstream_task, downstream_task)

        # Check that this dependency has not already been added
        if dependency in self.dependencies:
            raise ValueError("Dependency already exists")

        # Add the dependency to the DAG's dependency list
        self.dependencies.append(dependency)