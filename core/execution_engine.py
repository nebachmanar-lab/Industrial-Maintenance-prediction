
# Import logging to record execution events.
import logging

# Import multiprocessing to support task timeouts.
import multiprocessing

# Import time to implement retry delays.
import time

# Import builtins to reconstruct standard exceptions from worker processes.
import builtins

# Import os to create the logging directory.
import os

# Import datetime utilities to timestamp interrupted attempts.
from datetime import datetime, timezone

# Import the dependency resolver.
from core.dependency_resolver import DependencyResolver

# Import the DAG execution history model.
from core.dag_run import DAGRun

# Import the task execution history model.
from core.task_execution import TaskExecution

# Import the individual attempt model.
from core.task_attempt import TaskAttempt


# Define exceptions that are considered temporary and retryable.
RETRYABLE_EXCEPTIONS = (
    TimeoutError,
    ConnectionError
)


# Define the worker function used by timeout-enabled tasks.
def execute_task_worker(function, connection):

    # Try to execute the task function in the worker process.
    try:

        # Execute the task function.
        function()

        # Send a successful result to the parent process.
        connection.send(("SUCCESS", None, None, None))

    # Capture exceptions raised by the task.
    except Exception as error:

        # Send exception information to the parent process.
        connection.send((
            "ERROR",
            type(error).__module__,
            type(error).__name__,
            str(error)
        ))

    # Always close the worker's communication connection.
    finally:

        # Release the pipe connection.
        connection.close()


# Create the logs directory if it does not already exist.
os.makedirs("logs", exist_ok=True)


# Configure the logging system.
logging.basicConfig(

    # Include informational, warning and error messages.
    level=logging.INFO,

    # Define the format of each log message.
    format="%(asctime)s - %(levelname)s - %(message)s",

    # Send logs both to a file and to the terminal.
    handlers=[

        # Save logs in the orchestrator log file.
        logging.FileHandler(
            "logs/orchestrator.log",
            encoding="utf-8"
        ),

        # Also display logs in the terminal.
        logging.StreamHandler()
    ]
)


# Create a logger for this module.
logger = logging.getLogger(__name__)


# Define the main execution engine.
class ExecutionEngine:

    # Initialize the engine with a DAG and optional metadata storage.
    def __init__(self, dag, metadata_store=None):

        # Store the DAG that the engine will execute.
        self.dag = dag

        # Create the component responsible for resolving dependencies.
        self.resolver = DependencyResolver(dag)

        # Store the optional PostgreSQL metadata manager.
        self.metadata_store = metadata_store

        # Keep track of database persistence errors.
        self.persistence_errors = []

        # Keep all DAG run objects in memory.
        self.dag_runs = []

        # Keep all task execution objects in memory.
        self.task_executions = []

        # Keep all individual task attempts in memory.
        self.task_attempts = []

    # --------------------------------------------------
    # Persist DAG run metadata
    # --------------------------------------------------

    # Save or update a DAG run in PostgreSQL.
    def _save_dag_run(self, dag_run):

        # Skip persistence if no metadata store was provided.
        if self.metadata_store is None:
            return

        # Attempt to save the DAG run.
        try:

            # Send the DAG run to PostgreSQL.
            self.metadata_store.save_dag_run(dag_run)

        # Handle database errors without stopping execution.
        except Exception as error:

            # Keep the persistence error for later inspection.
            self.persistence_errors.append(str(error))

            # Record the complete exception in the logs.
            logger.exception(
                f"Could not persist DAG run {dag_run.run_id}"
            )

    # --------------------------------------------------
    # Persist task execution metadata
    # --------------------------------------------------

    # Save or update a task execution and return its database ID.
    def _save_task_execution(self, task_execution):

        # Return None when persistence is disabled.
        if self.metadata_store is None:
            return None

        # Attempt to save the task execution.
        try:

            # Save the record and retrieve its PostgreSQL ID.
            return self.metadata_store.save_task_execution(
                task_execution
            )

        # Handle database errors without interrupting task execution.
        except Exception as error:

            # Store the persistence error.
            self.persistence_errors.append(str(error))

            # Write the exception to the log file.
            logger.exception(
                f"Could not persist task execution "
                f"{task_execution.task_id}"
            )

            # Indicate that the database ID could not be retrieved.
            return None

    # --------------------------------------------------
    # Persist individual task attempts
    # --------------------------------------------------

    # Save an individual attempt in PostgreSQL.
    def _save_task_attempt(self, task_attempt):

        # Skip persistence if no metadata store was provided.
        if self.metadata_store is None:
            return

        # An attempt needs a persisted parent task execution.
        if task_attempt.task_execution_id is None:

            # Record why this attempt could not be saved.
            message = (
                f"Cannot persist attempt {task_attempt.attempt_number} "
                f"for task {task_attempt.task_id}: "
                "parent task execution ID is unavailable."
            )

            # Keep the problem for later inspection.
            self.persistence_errors.append(message)

            # Record the problem in the logs.
            logger.error(message)

            # Stop this persistence operation without stopping execution.
            return

        # Attempt to save the individual attempt.
        try:

            # Insert or update the attempt in PostgreSQL.
            self.metadata_store.save_task_attempt(task_attempt)

        # Handle database errors without stopping the task.
        except Exception as error:

            # Store the persistence error.
            self.persistence_errors.append(str(error))

            # Record the complete exception in the logs.
            logger.exception(
                f"Could not persist attempt "
                f"{task_attempt.attempt_number} "
                f"for task {task_attempt.task_id}"
            )

    # --------------------------------------------------
    # Execute a task with an optional timeout
    # --------------------------------------------------

    # Execute a task directly or inside a separate process when timed.
    def _execute_task(self, task):

        # Execute directly when the task has no timeout.
        if task.timeout is None:

            # Call the task's function.
            task.function()

            # Return after successful execution.
            return

        # Use spawn to create a fresh worker process.
        context = multiprocessing.get_context("spawn")

        # Create a one-way communication pipe.
        parent_connection, child_connection = context.Pipe(
            duplex=False
        )

        # Create the worker process.
        process = context.Process(
            target=execute_task_worker,
            args=(task.function, child_connection)
        )

        # Start the worker process.
        try:

            # Launch the task in the separate process.
            process.start()

        # Clean up the pipe if process startup fails.
        except Exception:

            # Close the parent connection.
            parent_connection.close()

            # Close the child connection.
            child_connection.close()

            # Propagate the startup exception.
            raise

        # Close the parent's copy of the child connection.
        child_connection.close()

        # Wait for the task result or timeout.
        try:

            # Check whether a result arrives within the timeout.
            if parent_connection.poll(task.timeout):

                # Receive the worker result.
                result = parent_connection.recv()

                # Wait for the worker process to finish.
                process.join()

                # Extract the result status.
                status = result[0]

                # Handle a successful worker result.
                if status == "SUCCESS":

                    # Ensure the worker did not exit unexpectedly.
                    if process.exitcode != 0:

                        # Raise an error if the worker exited abnormally.
                        raise RuntimeError(
                            "Task process exited unexpectedly"
                        )

                    # Return after successful execution.
                    return

                # Extract the exception module.
                error_module = result[1]

                # Extract the exception class name.
                error_name = result[2]

                # Extract the exception message.
                error_message = result[3]

                # Reconstruct standard Python exceptions when possible.
                if error_module == "builtins":

                    # Find the corresponding built-in exception class.
                    error_class = getattr(
                        builtins,
                        error_name,
                        RuntimeError
                    )

                    # Verify that the retrieved class is an exception.
                    if (
                        isinstance(error_class, type)
                        and issubclass(error_class, Exception)
                    ):

                        # Raise the reconstructed exception.
                        raise error_class(error_message)

                # Convert unknown exceptions into RuntimeError.
                raise RuntimeError(
                    f"{error_name}: {error_message}"
                )

            # Log the timeout event.
            logger.warning(
                f"Task {task.task_id} exceeded its timeout "
                f"of {task.timeout} seconds"
            )

            # Terminate the worker process.
            process.terminate()

            # Wait for the worker to stop.
            process.join()

            # Raise a retryable timeout exception.
            raise TimeoutError(
                f"Task exceeded timeout of {task.timeout} seconds"
            )

        # Always release the communication pipe.
        finally:

            # Close the parent connection.
            parent_connection.close()

            # Terminate the worker if it is still running.
            if process.is_alive():

                # Stop the remaining worker process.
                process.terminate()

                # Wait for its termination.
                process.join()

    # --------------------------------------------------
    # Execute the complete DAG and record its history
    # --------------------------------------------------

    # Execute the DAG using an optional logical date.
    def execute(self, logical_date=None):

        # Resolve task dependencies before starting execution.
        execution_order = self.resolver.get_execution_order()

        # Create a new DAG run with the supplied logical date.
        # If no date is supplied, DAGRun assigns the current UTC date and time.
        dag_run = DAGRun(
            self.dag.dag_id,
            logical_date=logical_date
        )

        # Mark the DAG run as RUNNING.
        dag_run.start()

        # Add the DAG run to in-memory history.
        self.dag_runs.append(dag_run)

        # Persist the initial DAG run status and logical date.
        self._save_dag_run(dag_run)

        # Track tasks that must be blocked after an upstream failure.
        blocked_tasks = set()

        # Keep task executions belonging to this DAG run.
        run_task_executions = []

        # Execute tasks in dependency order.
        try:

            # Iterate over the resolved execution order.
            for task_id in execution_order:

                # Retrieve the corresponding task object.
                task = self.dag.tasks[task_id]

                # Create one overall history record for this task.
                task_execution = TaskExecution(
                    dag_run.run_id,
                    task_id
                )

                # Add it to the current DAG run's history.
                run_task_executions.append(task_execution)

                # Add it to the engine's complete in-memory history.
                self.task_executions.append(task_execution)

                # Check whether an upstream task has failed.
                if task_id in blocked_tasks:

                    # Mark the task as blocked.
                    task.status = "BLOCKED"

                    # Mark its execution history as blocked.
                    task_execution.block()

                    # Persist the blocked task execution.
                    self._save_task_execution(task_execution)

                    # Record the reason for blocking.
                    logger.warning(
                        f"Task {task_id} blocked because "
                        f"an upstream dependency failed"
                    )

                    # Move to the next task.
                    continue

                # Reset the retry counter for this DAG run.
                task.retry_count = 0

                # Initialize the task success indicator.
                task_succeeded = False

                # Start the overall task execution record.
                task_execution.start()

                # Persist it and retrieve its PostgreSQL ID.
                task_execution_db_id = self._save_task_execution(
                    task_execution
                )

                # Record the start of the task.
                logger.info(f"Task {task_id} started")

                # Keep executing until success or final failure.
                while True:

                    # Calculate the current attempt number.
                    attempt_number = task.retry_count + 1

                    # Create an individual attempt record.
                    task_attempt = TaskAttempt(
                        run_id=dag_run.run_id,
                        task_id=task_id,
                        attempt_number=attempt_number,
                        task_execution_id=task_execution_db_id
                    )

                    # Add the attempt to in-memory history.
                    self.task_attempts.append(task_attempt)

                    # Mark the attempt as RUNNING.
                    task_attempt.start()

                    # Persist the initial attempt status.
                    self._save_task_attempt(task_attempt)

                    # Try to execute the task.
                    try:

                        # Update the task's current status.
                        task.status = "RUNNING"

                        # Execute the actual task function.
                        self._execute_task(task)

                        # Mark the task as successful.
                        task.status = "SUCCESS"

                        # Mark the individual attempt as successful.
                        task_attempt.finish("SUCCESS")

                        # Persist the successful attempt.
                        self._save_task_attempt(task_attempt)

                        # Finish the overall task execution.
                        task_execution.finish("SUCCESS")

                        # Persist the final task execution status.
                        self._save_task_execution(task_execution)

                        # Record the successful completion.
                        logger.info(
                            f"Task {task_id} completed successfully "
                            f"on attempt {attempt_number}"
                        )

                        # Mark the task as successfully completed.
                        task_succeeded = True

                        # Leave the retry loop.
                        break

                    # Handle temporary errors that can be retried.
                    except RETRYABLE_EXCEPTIONS as error:

                        # Mark this individual attempt as failed.
                        task_attempt.finish("FAILED", error=error)

                        # Persist the failed attempt before retrying.
                        self._save_task_attempt(task_attempt)

                        # Check whether additional retries are available.
                        if task.retry_count < task.max_retries:

                            # Increment the number of retries performed.
                            task.retry_count += 1

                            # Update the overall execution retry count.
                            task_execution.record_retry()

                            # Persist the updated retry count.
                            self._save_task_execution(task_execution)

                            # Mark the task as waiting for another attempt.
                            task.status = "RETRYING"

                            # Calculate exponential backoff delay.
                            delay = (
                                task.retry_delay
                                * task.backoff_factor
                                ** (task.retry_count - 1)
                            )

                            # Log the failure and the next retry.
                            logger.warning(
                                f"Task {task_id} encountered a temporary "
                                f"error: {error}. Retry "
                                f"{task.retry_count}/{task.max_retries} "
                                f"in {delay} seconds"
                            )

                            # Wait before creating the next attempt.
                            time.sleep(delay)

                        # Handle the case where no retries remain.
                        else:

                            # Mark the task as permanently failed.
                            task.status = "FAILED"

                            # Finish the overall task execution as failed.
                            task_execution.finish(
                                "FAILED",
                                error=error
                            )

                            # Persist the final task failure.
                            self._save_task_execution(task_execution)

                            # Log the exhausted retry limit.
                            logger.error(
                                f"Task {task_id} failed after exhausting "
                                f"{task.max_retries} retries: {error}"
                            )

                            # Leave the retry loop.
                            break

                    # Handle errors that are not considered retryable.
                    except Exception as error:

                        # Mark the individual attempt as failed.
                        task_attempt.finish("FAILED", error=error)

                        # Persist the failed attempt.
                        self._save_task_attempt(task_attempt)

                        # Mark the task as failed.
                        task.status = "FAILED"

                        # Finish the overall task execution as failed.
                        task_execution.finish(
                            "FAILED",
                            error=error
                        )

                        # Persist the final task failure.
                        self._save_task_execution(task_execution)

                        # Log the permanent failure.
                        logger.error(
                            f"Task {task_id} failed due to a permanent "
                            f"error: {error}"
                        )

                        # Leave the retry loop.
                        break

                # Block downstream tasks after a final task failure.
                if not task_succeeded:

                    # Retrieve all tasks that depend on this task.
                    downstream_tasks = (
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    # Add those tasks to the blocked set.
                    blocked_tasks.update(downstream_tasks)

            # Determine whether any task in this run failed.
            dag_status = (
                "FAILED"
                if any(
                    execution.status == "FAILED"
                    for execution in run_task_executions
                )
                else "SUCCESS"
            )

            # Finish the DAG run with its final status.
            dag_run.finish(dag_status)

            # Persist the final DAG run status.
            self._save_dag_run(dag_run)

            # Log the final DAG result.
            logger.info(
                f"DAG {self.dag.dag_id} finished with status "
                f"{dag_run.status}"
            )

            # Return the completed DAG run.
            return dag_run

        # Handle unexpected errors outside normal task failure handling.
        except Exception:

            # Ensure that the DAG run is not left marked as RUNNING.
            if dag_run.status == "RUNNING":

                # Mark the DAG run as failed.
                dag_run.finish("FAILED")

                # Persist the failed DAG run.
                self._save_dag_run(dag_run)

            # Propagate the unexpected exception to the caller.
            raise

    # --------------------------------------------------
    # Recover an interrupted DAG run
    # --------------------------------------------------

    # Resume a previously interrupted DAG run using its existing history.
    def resume(self, run_id):

        # Recovery requires PostgreSQL because the previous run is stored there.
        if self.metadata_store is None:
            raise ValueError(
                "Recovery requires a configured metadata store"
            )

        # Retrieve the requested DAG run from PostgreSQL.
        stored_run = self.metadata_store.get_dag_run(run_id)

        # Stop if the requested run does not exist.
        if stored_run is None:
            raise ValueError(f"DAG run '{run_id}' was not found")

        # Ensure that this engine is recovering the correct DAG.
        if stored_run["dag_id"] != self.dag.dag_id:
            raise ValueError(
                f"Run '{run_id}' belongs to DAG "
                f"'{stored_run['dag_id']}', not '{self.dag.dag_id}'"
            )

        # Only unfinished runs can be recovered.
        if stored_run["status"] != "RUNNING":
            raise ValueError(
                f"Cannot recover a DAG run with status "
                f"'{stored_run['status']}'. Only RUNNING runs can be resumed."
            )

        # Resolve the DAG dependencies before resuming execution.
        execution_order = self.resolver.get_execution_order()

        # Reconstruct the original DAG run and restore its logical date.
        dag_run = DAGRun(
            self.dag.dag_id,
            logical_date=stored_run["logical_date"]
        )

        # Replace the generated ID with the original database ID.
        dag_run.run_id = str(stored_run["run_id"])

        # Restore the persisted run status.
        dag_run.status = "RUNNING"

        # Restore the original start timestamp.
        dag_run.start_time = stored_run["start_time"]

        # A recovered run has not finished yet.
        dag_run.end_time = None

        # Keep the recovered run in the engine's in-memory history.
        self.dag_runs.append(dag_run)

        # Retrieve all task execution records for this DAG run.
        stored_executions = self.metadata_store.get_task_executions(
            run_id
        )

        # Index stored task executions by task ID for quick lookup.
        stored_executions_by_task = {
            execution["task_id"]: execution
            for execution in stored_executions
        }

        # Keep reconstructed task execution objects by task ID.
        execution_objects = {}

        # Keep database IDs for the parent task execution records.
        execution_database_ids = {}

        # Keep individual attempt objects grouped by task ID.
        attempts_by_task = {}

        # Reconstruct every persisted task execution and its attempts.
        for stored_execution in stored_executions:

            # Extract the task ID from the database record.
            task_id = stored_execution["task_id"]

            # Retrieve the database ID of the task execution.
            execution_database_id = stored_execution["id"]

            # Rebuild the task execution history object.
            task_execution = TaskExecution(
                dag_run.run_id,
                task_id
            )

            # Restore its persisted status.
            task_execution.status = stored_execution["status"]

            # Restore its retry count.
            task_execution.retry_count = stored_execution["retry_count"]

            # Restore its original start timestamp.
            task_execution.start_time = stored_execution["start_time"]

            # Restore its end timestamp.
            task_execution.end_time = stored_execution["end_time"]

            # Restore its recorded error.
            task_execution.error = stored_execution["error"]

            # Store the reconstructed execution object.
            execution_objects[task_id] = task_execution

            # Store the database ID needed by individual attempts.
            execution_database_ids[task_id] = execution_database_id

            # Add the execution to the engine's in-memory history.
            self.task_executions.append(task_execution)

            # Retrieve all attempts belonging to this task execution.
            stored_attempts = self.metadata_store.get_task_attempts(
                execution_database_id
            )

            # Prepare the in-memory attempt collection.
            attempts_by_task[task_id] = []

            # Reconstruct every individual attempt.
            for stored_attempt in stored_attempts:

                # Create an attempt object linked to its parent execution.
                task_attempt = TaskAttempt(
                    run_id=dag_run.run_id,
                    task_id=task_id,
                    attempt_number=stored_attempt["attempt_number"],
                    task_execution_id=execution_database_id
                )

                # Restore the attempt's status.
                task_attempt.status = stored_attempt["status"]

                # Restore the attempt's start timestamp.
                task_attempt.start_time = stored_attempt["start_time"]

                # Restore the attempt's end timestamp.
                task_attempt.end_time = stored_attempt["end_time"]

                # Restore the attempt's error.
                task_attempt.error = stored_attempt["error"]

                # Add the attempt to the task-specific collection.
                attempts_by_task[task_id].append(task_attempt)

                # Add the attempt to the engine's complete history.
                self.task_attempts.append(task_attempt)

        # Track tasks that must not run because an upstream task failed.
        blocked_tasks = set()

        # Process tasks in dependency order.
        try:

            # Iterate through the resolved task execution order.
            for task_id in execution_order:

                # Retrieve the task definition from the current DAG.
                task = self.dag.tasks[task_id]

                # Retrieve the previous execution record, if one exists.
                task_execution = execution_objects.get(task_id)

                # Retrieve the previous database ID, if one exists.
                task_execution_db_id = execution_database_ids.get(task_id)

                # Retrieve the previous attempts for this task.
                task_attempts = attempts_by_task.get(task_id, [])

                # Check whether an upstream task has failed.
                if task_id in blocked_tasks:

                    # Create a history record if this task was not reached before.
                    if task_execution is None:

                        # Create a task execution for the blocked task.
                        task_execution = TaskExecution(
                            dag_run.run_id,
                            task_id
                        )

                        # Keep the new execution in the in-memory history.
                        self.task_executions.append(task_execution)

                        # Index the new execution by task ID.
                        execution_objects[task_id] = task_execution

                    # Mark the task as blocked if it is not already blocked.
                    if task_execution.status != "BLOCKED":

                        # Record the current time for the blocked task.
                        blocked_time = datetime.now(timezone.utc)

                        # Set the blocked status directly for restored records.
                        task_execution.status = "BLOCKED"

                        # Preserve an existing start time when available.
                        if task_execution.start_time is None:
                            task_execution.start_time = blocked_time

                        # Record when the task became blocked.
                        task_execution.end_time = blocked_time

                        # Explain why the task did not run.
                        task_execution.error = (
                            "Blocked because an upstream task failed"
                        )

                        # Persist the blocked task execution.
                        task_execution_db_id = self._save_task_execution(
                            task_execution
                        )

                        # Keep its database ID for consistency.
                        execution_database_ids[task_id] = (
                            task_execution_db_id
                        )

                    # Update the task definition's current status.
                    task.status = "BLOCKED"

                    # Do not execute a blocked task.
                    continue

                # Skip tasks that were already completed successfully.
                if (
                    task_execution is not None
                    and task_execution.status == "SUCCESS"
                ):

                    # Restore the task's successful status in memory.
                    task.status = "SUCCESS"

                    # Continue without repeating completed work.
                    continue

                # Preserve previously completed permanent failures.
                if (
                    task_execution is not None
                    and task_execution.status == "FAILED"
                ):

                    # Restore the failed task status.
                    task.status = "FAILED"

                    # Mark all descendants as blocked.
                    blocked_tasks.update(
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    # Do not automatically retry a previously finalized failure.
                    continue

                # Create a task execution record for a task not previously reached.
                if task_execution is None:

                    # Create the task-level history record.
                    task_execution = TaskExecution(
                        dag_run.run_id,
                        task_id
                    )

                    # Add it to the engine's in-memory history.
                    self.task_executions.append(task_execution)

                    # Register it for the rest of the recovery process.
                    execution_objects[task_id] = task_execution

                    # Start the task execution record.
                    task_execution.start()

                    # Persist it and retrieve its database ID.
                    task_execution_db_id = self._save_task_execution(
                        task_execution
                    )

                    # Store the database ID for its attempts.
                    execution_database_ids[task_id] = (
                        task_execution_db_id
                    )

                    # Initialize the task's attempt collection.
                    attempts_by_task[task_id] = []

                    # Keep the local reference synchronized.
                    task_attempts = []

                # Recover an execution that was still marked RUNNING.
                elif task_execution.status == "RUNNING":

                    # Find the most recent attempt, if any.
                    latest_attempt = (
                        max(
                            task_attempts,
                            key=lambda attempt: attempt.attempt_number
                        )
                        if task_attempts
                        else None
                    )

                    # A successful attempt may have been saved just before a crash.
                    if (
                        latest_attempt is not None
                        and latest_attempt.status == "SUCCESS"
                    ):

                        # Complete the task execution from its successful attempt.
                        task_execution.status = "SUCCESS"

                        # Use the attempt's end time when it is available.
                        task_execution.end_time = (
                            latest_attempt.end_time
                            or datetime.now(timezone.utc)
                        )

                        # Clear any stale task-level error.
                        task_execution.error = None

                        # Persist the recovered successful status.
                        self._save_task_execution(task_execution)

                        # Restore the task's successful status.
                        task.status = "SUCCESS"

                        # Skip re-executing this task.
                        continue

                    # Convert an unfinished attempt into a recorded failure.
                    if (
                        latest_attempt is not None
                        and latest_attempt.status == "RUNNING"
                    ):

                        # Explain that the orchestrator stopped unexpectedly.
                        interruption_error = (
                            "Attempt interrupted because the orchestrator "
                            "stopped before the task completed"
                        )

                        # Finish the attempt as failed.
                        latest_attempt.finish(
                            "FAILED",
                            error=interruption_error
                        )

                        # Persist the interrupted attempt.
                        self._save_task_attempt(latest_attempt)

                        # Record the interruption in the logs.
                        logger.warning(
                            f"Task {task_id}, attempt "
                            f"{latest_attempt.attempt_number}, was interrupted"
                        )

                    # Count all recorded failed attempts as consumed retries.
                    failed_attempt_numbers = [
                        attempt.attempt_number
                        for attempt in task_attempts
                        if attempt.status == "FAILED"
                    ]

                    # Preserve the larger of the stored and reconstructed retry counts.
                    task_execution.retry_count = max(
                        task_execution.retry_count,
                        max(failed_attempt_numbers, default=0)
                    )

                    # Persist the reconstructed retry count.
                    self._save_task_execution(task_execution)

                # A BLOCKED record can only be reconsidered if no upstream
                # failure was found while traversing the dependency order.
                elif task_execution.status == "BLOCKED":

                    # Reset the old blocked record so it can be evaluated again.
                    task_execution.status = "PENDING"

                    # Clear timestamps from the previous blocked state.
                    task_execution.start_time = None
                    task_execution.end_time = None

                    # Clear the previous blocking explanation.
                    task_execution.error = None

                    # Persist the reset task execution.
                    task_execution_db_id = self._save_task_execution(
                        task_execution
                    )

                    # Keep the database ID available for new attempts.
                    execution_database_ids[task_id] = (
                        task_execution_db_id
                    )

                # Start task executions that were still PENDING.
                if task_execution.status == "PENDING":

                    # Start the task-level execution record.
                    task_execution.start()

                    # Persist its RUNNING status.
                    task_execution_db_id = self._save_task_execution(
                        task_execution
                    )

                    # Update the stored database ID.
                    execution_database_ids[task_id] = (
                        task_execution_db_id
                    )

                # Restore the retry count from persistent history.
                task.retry_count = task_execution.retry_count

                # Check whether interrupted or previous failures exhausted retries.
                if task.retry_count > task.max_retries:

                    # Mark the task as failed because no attempts remain.
                    task.status = "FAILED"

                    # Finish the still-running task execution with a recovery error.
                    task_execution.finish(
                        "FAILED",
                        error="Retry limit was exhausted before recovery"
                    )

                    # Persist the final failed status.
                    self._save_task_execution(task_execution)

                    # Log that recovery cannot execute another attempt.
                    logger.error(
                        f"Task {task_id} cannot be resumed because its "
                        f"retry limit of {task.max_retries} was exhausted"
                    )

                    # Block all downstream tasks.
                    blocked_tasks.update(
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    # Continue with the next task in the DAG.
                    continue

                # Mark the task as ready to execute.
                task.status = "RUNNING"

                # Log the recovery execution.
                logger.info(f"Resuming task {task_id}")

                # Assume the task will fail until an attempt succeeds.
                task_succeeded = False

                # Continue attempts until success or final failure.
                while True:

                    # Determine the next attempt number from the retry count.
                    attempt_number = task.retry_count + 1

                    # Create the next individual attempt record.
                    task_attempt = TaskAttempt(
                        run_id=dag_run.run_id,
                        task_id=task_id,
                        attempt_number=attempt_number,
                        task_execution_id=task_execution_db_id
                    )

                    # Add the attempt to in-memory history.
                    self.task_attempts.append(task_attempt)

                    # Add the attempt to the task-specific collection.
                    task_attempts.append(task_attempt)

                    # Mark the attempt as RUNNING.
                    task_attempt.start()

                    # Persist the initial attempt status.
                    self._save_task_attempt(task_attempt)

                    # Try to execute the task function.
                    try:

                        # Execute the task with its configured timeout.
                        self._execute_task(task)

                        # Mark the task as successful.
                        task.status = "SUCCESS"

                        # Mark the attempt as successful.
                        task_attempt.finish("SUCCESS")

                        # Persist the successful attempt.
                        self._save_task_attempt(task_attempt)

                        # Finish the overall task execution successfully.
                        task_execution.finish("SUCCESS")

                        # Persist the final task execution status.
                        self._save_task_execution(task_execution)

                        # Log the successful recovery.
                        logger.info(
                            f"Task {task_id} completed successfully "
                            f"on attempt {attempt_number}"
                        )

                        # Record that the task succeeded.
                        task_succeeded = True

                        # Leave the attempt loop.
                        break

                    # Retry temporary errors when retries remain.
                    except RETRYABLE_EXCEPTIONS as error:

                        # Mark the current attempt as failed.
                        task_attempt.finish("FAILED", error=error)

                        # Persist the failed attempt.
                        self._save_task_attempt(task_attempt)

                        # Check whether another retry is available.
                        if task.retry_count < task.max_retries:

                            # Increment the task retry counter.
                            task.retry_count += 1

                            # Update the overall task execution retry count.
                            task_execution.record_retry()

                            # Persist the updated retry count.
                            self._save_task_execution(task_execution)

                            # Mark the task as waiting for another attempt.
                            task.status = "RETRYING"

                            # Calculate the exponential backoff delay.
                            delay = (
                                task.retry_delay
                                * task.backoff_factor
                                ** (task.retry_count - 1)
                            )

                            # Log the retry decision.
                            logger.warning(
                                f"Task {task_id} encountered a temporary "
                                f"error: {error}. Retry "
                                f"{task.retry_count}/{task.max_retries} "
                                f"in {delay} seconds"
                            )

                            # Wait before starting the next attempt.
                            time.sleep(delay)

                        # Finish the task when no retries remain.
                        else:

                            # Mark the task as permanently failed.
                            task.status = "FAILED"

                            # Finish the task execution with the final error.
                            task_execution.finish("FAILED", error=error)

                            # Persist the final task failure.
                            self._save_task_execution(task_execution)

                            # Record the exhausted retry limit.
                            logger.error(
                                f"Task {task_id} failed after exhausting "
                                f"{task.max_retries} retries: {error}"
                            )

                            # Leave the attempt loop.
                            break

                    # Do not retry exceptions outside the retryable category.
                    except Exception as error:

                        # Mark the current attempt as failed.
                        task_attempt.finish("FAILED", error=error)

                        # Persist the failed attempt.
                        self._save_task_attempt(task_attempt)

                        # Mark the task as permanently failed.
                        task.status = "FAILED"

                        # Finish the task execution with its error.
                        task_execution.finish("FAILED", error=error)

                        # Persist the final task execution status.
                        self._save_task_execution(task_execution)

                        # Log the permanent failure.
                        logger.error(
                            f"Task {task_id} failed due to a permanent "
                            f"error: {error}"
                        )

                        # Leave the attempt loop.
                        break

                # Block every downstream task after a final failure.
                if not task_succeeded:

                    # Retrieve all descendants of the failed task.
                    downstream_tasks = (
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    # Add descendants to the blocked set.
                    blocked_tasks.update(downstream_tasks)

            # Determine the final DAG status from task execution records.
            dag_status = (
                "FAILED"
                if any(
                    execution.status == "FAILED"
                    for execution in execution_objects.values()
                )
                else "SUCCESS"
            )

            # Finish the original DAG run.
            dag_run.finish(dag_status)

            # Persist the final DAG run status.
            self._save_dag_run(dag_run)

            # Log the recovery result.
            logger.info(
                f"Recovered DAG {self.dag.dag_id} finished with status "
                f"{dag_run.status}"
            )

            # Return the recovered DAG run.
            return dag_run

        # Handle unexpected errors during recovery.
        except Exception:

            # Mark the DAG run as failed if it is still running.
            if dag_run.status == "RUNNING":

                # Finish the recovered run as failed.
                dag_run.finish("FAILED")

                # Persist the failed DAG run.
                self._save_dag_run(dag_run)

            # Re-raise the original exception for the caller.
            raise
