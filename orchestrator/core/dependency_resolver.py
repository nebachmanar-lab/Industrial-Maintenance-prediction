
class DependencyResolver:

    def __init__(self, dag):
        self.dag = dag

    def get_execution_order(self):
        # Calculate the execution order with KAHN'S ALGORITHM:
        # A topological sorting algorithm used to determine
        # the order of execution for tasks in a DAG.

        # Step 1: Initialize the in-degree of every task
        in_degree = {
            task_id: 0
            for task_id in self.dag.tasks
        }

        # Step 2: Calculate incoming dependencies
        for upstream, downstream in self.dag.dependencies:
            in_degree[downstream] += 1

        # Step 3: Find tasks with no dependencies
        ready_tasks = [
            task_id
            for task_id in in_degree
            if in_degree[task_id] == 0
        ]

        execution_order = []

        # Step 4: Process tasks
        while ready_tasks:

            current_task = ready_tasks.pop(0)
            execution_order.append(current_task)

            # Step 5: Find tasks depending on the current task
            for upstream, downstream in self.dag.dependencies:

                if upstream == current_task:

                    in_degree[downstream] -= 1

                    if in_degree[downstream] == 0:
                        ready_tasks.append(downstream)

        # Step 6: Detect cycles
        if len(execution_order) != len(self.dag.tasks):
            raise ValueError("Cycle detected in DAG dependencies")

        return execution_order

    
    def get_downstream_tasks(self, task_id):
        """
        Return all tasks that depend directly or indirectly
        on the given task.
        """

        # Step 1: Initialize a set to store all dependent tasks
        downstream_tasks = set()

        # Step 2: Initialize a list with the starting task
        to_visit = [task_id]

        # Step 3: Explore all tasks in the dependency chain
        while to_visit:

            # Get the next task to examine
            current_task = to_visit.pop(0)

            # Step 4: Check all dependencies in the DAG
            for upstream, downstream in self.dag.dependencies:

                # Find tasks that depend on the current task
                if upstream == current_task:

                    # Avoid adding the same task more than once
                    if downstream not in downstream_tasks:

                        # Add the dependent task to the result
                        downstream_tasks.add(downstream)

                        # Add it to the list to explore its dependents
                        to_visit.append(downstream)

        # Step 5: Return all direct and indirect dependent tasks
        return downstream_tasks


# This class determines the correct execution order of tasks based on
# their dependencies using Kahn's algorithm (topological sorting).
# It first calculates the number of incoming dependencies (in-degree)
# for each task, then identifies tasks with no pending dependencies.
# These tasks are added to the execution order one by one. Whenever a
# task is processed, the algorithm decreases the in-degree of the tasks
# that depend on it. A task becomes ready when its in-degree reaches zero.
# Finally, it checks whether all tasks have been processed. If not,
# a circular dependency exists, meaning that some tasks depend on each
# other in a way that prevents a valid execution order.



