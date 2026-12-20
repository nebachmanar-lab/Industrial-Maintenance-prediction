
class TaskManager:
    def __init__(self):
        self.tasks = {}

    def add_task(self, task):
        if task.task_id in self.tasks: #Check for  duplicates
            raise ValueError(
                f"Task '{task.task_id}' already exists"
            )

        self.tasks[task.task_id] = task

    def get_task(self, task_id):
        if task_id not in self.tasks:
            raise ValueError(
                f"Task '{task_id}' does not exist"
            )

        return self.tasks[task_id]


"""
This module defines the TaskManager class, which is responsible
for managing the Task objects created within the orchestrator.

It maintains a dictionary that stores registered tasks, using
each task's unique ID as the dictionary key and the corresponding
Task object as its value.

The TaskManager provides two main operations:

- add_task(): Registers a Task object after checking that its
  ID has not already been registered. If a duplicate is found,
  it raises an error to prevent duplicate task registration.

- get_task(): Retrieves a registered Task object using its ID.
  If the requested ID does not exist, it raises an error.

The TaskManager centralizes task registration and retrieval,
but it does not determine dependencies, execution order,
scheduling, or execute the tasks themselves.

Those responsibilities belong to other components of the
orchestration engine.
"""
