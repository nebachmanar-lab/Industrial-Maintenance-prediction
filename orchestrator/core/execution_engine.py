# Import ContextVar to share the logical date with tasks.
from contextvars import ContextVar

# Import logging to record execution events.
import logging

# Import multiprocessing to support task timeouts.
import multiprocessing

# Import time to implement retry delays and measure durations.
import time

# Import importlib to reconstruct exceptions raised in worker processes.
import importlib

# Import os to create the logging directory.
import os

# Import copy to give every engine its own copy of the tasks.
import copy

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

# Import Prometheus metrics.
from core.metrics import (
    DAG_RUNS_TOTAL,
    TASK_EXECUTIONS_TOTAL,
    TASK_ATTEMPTS_TOTAL,
    TASK_RETRIES_TOTAL,
    TASK_ATTEMPT_DURATION,
    ACTIVE_DAG_RUNS
)


# Define the worker function used by timeout-enabled tasks.
def execute_task_worker(function, connection):

    try:
        function()

        connection.send(("SUCCESS", None, None, None))

    except Exception as error:
        connection.send((
            "ERROR",
            type(error).__module__,
            type(error).__name__,
            str(error)
        ))

    finally:
        connection.close()


# Reconstruct an exception received from a worker process.
def reconstruct_exception(module_name, class_name, message):

    try:
        module = importlib.import_module(module_name)
        exception_class = getattr(module, class_name)

        if (
            isinstance(exception_class, type)
            and issubclass(exception_class, Exception)
        ):
            return exception_class(message)

    except (ImportError, AttributeError, TypeError):
        pass

    return RuntimeError(
        f"{module_name}.{class_name}: {message}"
    )


# Create the logs directory if it does not already exist.
os.makedirs("logs", exist_ok=True)


# Configure the logging system.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(
            "logs/orchestrator.log",
            encoding="utf-8"
        ),
        logging.StreamHandler()
    ]
)


# Create a logger for this module.
logger = logging.getLogger(__name__)

# Logical date of the run being executed, readable by tasks (used by backfill).
LOGICAL_DATE = ContextVar("logical_date")


# Define the main execution engine.
class ExecutionEngine:

    def __init__(self, dag, metadata_store=None):

        self.dag = dag

        # Create private copies of the tasks for this engine.
        self.tasks = {
            task_id: copy.copy(task)
            for task_id, task in dag.tasks.items()
        }

        self.resolver = DependencyResolver(dag)
        self.metadata_store = metadata_store
        self.persistence_errors = []
        self.dag_runs = []
        self.task_executions = []
        self.task_attempts = []

    # --------------------------------------------------
    # Prometheus metric helpers
    # --------------------------------------------------

    def _record_task_execution(self, task_id, status):

        TASK_EXECUTIONS_TOTAL.labels(
            dag_id=self.dag.dag_id,
            task_id=task_id,
            status=status
        ).inc()

    def _record_task_attempt(self, task_id, status):

        TASK_ATTEMPTS_TOTAL.labels(
            dag_id=self.dag.dag_id,
            task_id=task_id,
            status=status
        ).inc()

    def _record_task_retry(self, task_id):

        TASK_RETRIES_TOTAL.labels(
            dag_id=self.dag.dag_id,
            task_id=task_id
        ).inc()

    def _record_dag_run(self, status):

        DAG_RUNS_TOTAL.labels(
            dag_id=self.dag.dag_id,
            status=status
        ).inc()

    # --------------------------------------------------
    # Persist DAG run metadata
    # --------------------------------------------------

    def _save_dag_run(self, dag_run):

        if self.metadata_store is None:
            return

        try:
            self.metadata_store.save_dag_run(dag_run)

        except Exception as error:
            self.persistence_errors.append(str(error))

            logger.exception(
                f"Could not persist DAG run {dag_run.run_id}"
            )

    # --------------------------------------------------
    # Persist task execution metadata
    # --------------------------------------------------

    def _save_task_execution(self, task_execution):

        if self.metadata_store is None:
            return None

        try:
            return self.metadata_store.save_task_execution(
                task_execution
            )

        except Exception as error:
            self.persistence_errors.append(str(error))

            logger.exception(
                f"Could not persist task execution "
                f"{task_execution.task_id}"
            )

            return None

    # --------------------------------------------------
    # Persist individual task attempts
    # --------------------------------------------------

    def _save_task_attempt(self, task_attempt):

        if self.metadata_store is None:
            return

        if task_attempt.task_execution_id is None:

            message = (
                f"Cannot persist attempt {task_attempt.attempt_number} "
                f"for task {task_attempt.task_id}: "
                "parent task execution ID is unavailable."
            )

            self.persistence_errors.append(message)
            logger.error(message)
            return

        try:
            self.metadata_store.save_task_attempt(task_attempt)

        except Exception as error:
            self.persistence_errors.append(str(error))

            logger.exception(
                f"Could not persist attempt "
                f"{task_attempt.attempt_number} "
                f"for task {task_attempt.task_id}"
            )

    # --------------------------------------------------
    # Execute a task with an optional timeout
    # --------------------------------------------------

    def _execute_task(self, task):

        if task.timeout is None:
            task.function()
            return

        context = multiprocessing.get_context("spawn")

        parent_connection, child_connection = context.Pipe(
            duplex=False
        )

        process = context.Process(
            target=execute_task_worker,
            args=(task.function, child_connection)
        )

        try:
            process.start()

        except Exception:
            parent_connection.close()
            child_connection.close()
            raise

        child_connection.close()

        try:
            if parent_connection.poll(task.timeout):

                result = parent_connection.recv()
                process.join()

                status = result[0]

                if status == "SUCCESS":

                    if process.exitcode != 0:
                        raise RuntimeError(
                            "Task process exited unexpectedly"
                        )

                    return

                error_module = result[1]
                error_name = result[2]
                error_message = result[3]

                raise reconstruct_exception(
                    error_module,
                    error_name,
                    error_message
                )

            logger.warning(
                f"Task {task.task_id} exceeded its timeout "
                f"of {task.timeout} seconds"
            )

            process.terminate()
            process.join()

            raise TimeoutError(
                f"Task exceeded timeout of {task.timeout} seconds"
            )

        finally:
            parent_connection.close()

            if process.is_alive():
                process.terminate()
                process.join()

    # --------------------------------------------------
    # Execute the complete DAG and record its history
    # --------------------------------------------------

    def execute(self, logical_date=None):

        execution_order = self.resolver.get_execution_order()

        dag_run = DAGRun(
            self.dag.dag_id,
            logical_date=logical_date
        )

        dag_run.start()
        LOGICAL_DATE.set(dag_run.logical_date)
        self.dag_runs.append(dag_run)
        self._save_dag_run(dag_run)

        blocked_tasks = set()
        run_task_executions = []

        # Track active DAG runs.
        ACTIVE_DAG_RUNS.inc()

        try:
            for task_id in execution_order:

                task = self.tasks[task_id]

                task_execution = TaskExecution(
                    dag_run.run_id,
                    task_id
                )

                run_task_executions.append(task_execution)
                self.task_executions.append(task_execution)

                if task_id in blocked_tasks:

                    task.status = "BLOCKED"
                    task_execution.block()
                    self._save_task_execution(task_execution)

                    self._record_task_execution(
                        task_id,
                        "BLOCKED"
                    )

                    logger.warning(
                        f"Task {task_id} blocked because "
                        f"an upstream dependency failed"
                    )

                    continue

                task.retry_count = 0
                task_succeeded = False

                task_execution.start()

                task_execution_db_id = self._save_task_execution(
                    task_execution
                )

                logger.info(f"Task {task_id} started")

                while True:

                    attempt_number = task.retry_count + 1

                    task_attempt = TaskAttempt(
                        run_id=dag_run.run_id,
                        task_id=task_id,
                        attempt_number=attempt_number,
                        task_execution_id=task_execution_db_id
                    )

                    self.task_attempts.append(task_attempt)
                    task_attempt.start()
                    self._save_task_attempt(task_attempt)

                    try:
                        task.status = "RUNNING"

                        # Measure the duration of this attempt.
                        with TASK_ATTEMPT_DURATION.labels(
                            dag_id=self.dag.dag_id,
                            task_id=task_id
                        ).time():
                            self._execute_task(task)

                        task.status = "SUCCESS"

                        task_attempt.finish("SUCCESS")
                        self._save_task_attempt(task_attempt)

                        self._record_task_attempt(
                            task_id,
                            "SUCCESS"
                        )

                        task_execution.finish("SUCCESS")
                        self._save_task_execution(task_execution)

                        self._record_task_execution(
                            task_id,
                            "SUCCESS"
                        )

                        logger.info(
                            f"Task {task_id} completed successfully "
                            f"on attempt {attempt_number}"
                        )

                        task_succeeded = True
                        break

                    except task.retryable_exceptions as error:

                        task_attempt.finish("FAILED", error=error)
                        self._save_task_attempt(task_attempt)

                        self._record_task_attempt(
                            task_id,
                            "FAILED"
                        )

                        if task.retry_count < task.max_retries:

                            task.retry_count += 1
                            task_execution.record_retry()
                            self._save_task_execution(task_execution)

                            self._record_task_retry(task_id)

                            task.status = "RETRYING"

                            delay = (
                                task.retry_delay
                                * task.backoff_factor
                                ** (task.retry_count - 1)
                            )

                            logger.warning(
                                f"Task {task_id} encountered a temporary "
                                f"error: {error}. Retry "
                                f"{task.retry_count}/{task.max_retries} "
                                f"in {delay} seconds"
                            )

                            time.sleep(delay)

                        else:

                            task.status = "FAILED"

                            task_execution.finish(
                                "FAILED",
                                error=error
                            )

                            self._save_task_execution(task_execution)

                            self._record_task_execution(
                                task_id,
                                "FAILED"
                            )

                            logger.error(
                                f"Task {task_id} failed after exhausting "
                                f"{task.max_retries} retries: {error}"
                            )

                            break

                    except Exception as error:

                        task_attempt.finish("FAILED", error=error)
                        self._save_task_attempt(task_attempt)

                        self._record_task_attempt(
                            task_id,
                            "FAILED"
                        )

                        task.status = "FAILED"

                        task_execution.finish(
                            "FAILED",
                            error=error
                        )

                        self._save_task_execution(task_execution)

                        self._record_task_execution(
                            task_id,
                            "FAILED"
                        )

                        logger.error(
                            f"Task {task_id} failed due to a permanent "
                            f"error: {error}"
                        )

                        break

                if not task_succeeded:

                    downstream_tasks = (
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    blocked_tasks.update(downstream_tasks)

            dag_status = (
                "FAILED"
                if any(
                    execution.status == "FAILED"
                    for execution in run_task_executions
                )
                else "SUCCESS"
            )

            dag_run.finish(dag_status)
            self._save_dag_run(dag_run)

            self._record_dag_run(dag_status)

            logger.info(
                f"DAG {self.dag.dag_id} finished with status "
                f"{dag_run.status}"
            )

            return dag_run

        except Exception:

            if dag_run.status == "RUNNING":
                dag_run.finish("FAILED")
                self._save_dag_run(dag_run)
                self._record_dag_run("FAILED")

            raise

        finally:
            ACTIVE_DAG_RUNS.dec()

    # --------------------------------------------------
    # Recover an interrupted DAG run
    # --------------------------------------------------

    def resume(self, run_id):

        if self.metadata_store is None:
            raise ValueError(
                "Recovery requires a configured metadata store"
            )

        stored_run = self.metadata_store.get_dag_run(run_id)

        if stored_run is None:
            raise ValueError(f"DAG run '{run_id}' was not found")

        if stored_run["dag_id"] != self.dag.dag_id:
            raise ValueError(
                f"Run '{run_id}' belongs to DAG "
                f"'{stored_run['dag_id']}', not '{self.dag.dag_id}'"
            )

        if stored_run["status"] != "RUNNING":
            raise ValueError(
                f"Cannot recover a DAG run with status "
                f"'{stored_run['status']}'. Only RUNNING runs can be resumed."
            )

        execution_order = self.resolver.get_execution_order()

        dag_run = DAGRun(
            self.dag.dag_id,
            logical_date=stored_run["logical_date"]
        )

        dag_run.run_id = str(stored_run["run_id"])
        dag_run.status = "RUNNING"
        dag_run.start_time = stored_run["start_time"]
        dag_run.end_time = None
        LOGICAL_DATE.set(dag_run.logical_date)

        self.dag_runs.append(dag_run)

        stored_executions = self.metadata_store.get_task_executions(
            run_id
        )

        execution_objects = {}
        execution_database_ids = {}
        attempts_by_task = {}

        for stored_execution in stored_executions:

            task_id = stored_execution["task_id"]
            execution_database_id = stored_execution["id"]

            task_execution = TaskExecution(
                dag_run.run_id,
                task_id
            )

            task_execution.status = stored_execution["status"]
            task_execution.retry_count = stored_execution["retry_count"]
            task_execution.start_time = stored_execution["start_time"]
            task_execution.end_time = stored_execution["end_time"]
            task_execution.error = stored_execution["error"]

            execution_objects[task_id] = task_execution
            execution_database_ids[task_id] = execution_database_id

            self.task_executions.append(task_execution)

            stored_attempts = self.metadata_store.get_task_attempts(
                execution_database_id
            )

            attempts_by_task[task_id] = []

            for stored_attempt in stored_attempts:

                task_attempt = TaskAttempt(
                    run_id=dag_run.run_id,
                    task_id=task_id,
                    attempt_number=stored_attempt["attempt_number"],
                    task_execution_id=execution_database_id
                )

                task_attempt.status = stored_attempt["status"]
                task_attempt.start_time = stored_attempt["start_time"]
                task_attempt.end_time = stored_attempt["end_time"]
                task_attempt.error = stored_attempt["error"]

                attempts_by_task[task_id].append(task_attempt)
                self.task_attempts.append(task_attempt)

        blocked_tasks = set()

        # Track this recovered DAG run as active.
        ACTIVE_DAG_RUNS.inc()

        try:
            for task_id in execution_order:

                task = self.tasks[task_id]

                task_execution = execution_objects.get(task_id)
                task_execution_db_id = execution_database_ids.get(task_id)
                task_attempts = attempts_by_task.get(task_id, [])

                if task_id in blocked_tasks:

                    if task_execution is None:

                        task_execution = TaskExecution(
                            dag_run.run_id,
                            task_id
                        )

                        self.task_executions.append(task_execution)
                        execution_objects[task_id] = task_execution

                    if task_execution.status != "BLOCKED":

                        blocked_time = datetime.now(timezone.utc)

                        task_execution.status = "BLOCKED"

                        if task_execution.start_time is None:
                            task_execution.start_time = blocked_time

                        task_execution.end_time = blocked_time

                        task_execution.error = (
                            "Blocked because an upstream task failed"
                        )

                        task_execution_db_id = self._save_task_execution(
                            task_execution
                        )

                        execution_database_ids[task_id] = (
                            task_execution_db_id
                        )

                        self._record_task_execution(
                            task_id,
                            "BLOCKED"
                        )

                    task.status = "BLOCKED"
                    continue

                # Previously completed tasks are not counted again.
                if (
                    task_execution is not None
                    and task_execution.status == "SUCCESS"
                ):

                    task.status = "SUCCESS"
                    continue

                if (
                    task_execution is not None
                    and task_execution.status == "FAILED"
                ):

                    task.status = "FAILED"

                    blocked_tasks.update(
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    continue

                if task_execution is None:

                    task_execution = TaskExecution(
                        dag_run.run_id,
                        task_id
                    )

                    self.task_executions.append(task_execution)
                    execution_objects[task_id] = task_execution

                    task_execution.start()

                    task_execution_db_id = self._save_task_execution(
                        task_execution
                    )

                    execution_database_ids[task_id] = (
                        task_execution_db_id
                    )

                    attempts_by_task[task_id] = []
                    task_attempts = []

                elif task_execution.status == "RUNNING":

                    latest_attempt = (
                        max(
                            task_attempts,
                            key=lambda attempt: attempt.attempt_number
                        )
                        if task_attempts
                        else None
                    )

                    if (
                        latest_attempt is not None
                        and latest_attempt.status == "SUCCESS"
                    ):

                        task_execution.status = "SUCCESS"

                        task_execution.end_time = (
                            latest_attempt.end_time
                            or datetime.now(timezone.utc)
                        )

                        task_execution.error = None
                        self._save_task_execution(task_execution)

                        task.status = "SUCCESS"
                        continue

                    if (
                        latest_attempt is not None
                        and latest_attempt.status == "RUNNING"
                    ):

                        interruption_error = (
                            "Attempt interrupted because the orchestrator "
                            "stopped before the task completed"
                        )

                        latest_attempt.finish(
                            "FAILED",
                            error=interruption_error
                        )

                        self._save_task_attempt(latest_attempt)

                        self._record_task_attempt(
                            task_id,
                            "FAILED"
                        )

                        logger.warning(
                            f"Task {task_id}, attempt "
                            f"{latest_attempt.attempt_number}, was interrupted"
                        )

                    failed_attempt_numbers = [
                        attempt.attempt_number
                        for attempt in task_attempts
                        if attempt.status == "FAILED"
                    ]

                    task_execution.retry_count = max(
                        task_execution.retry_count,
                        max(failed_attempt_numbers, default=0)
                    )

                    self._save_task_execution(task_execution)

                elif task_execution.status == "BLOCKED":

                    task_execution.status = "PENDING"
                    task_execution.start_time = None
                    task_execution.end_time = None
                    task_execution.error = None

                    task_execution_db_id = self._save_task_execution(
                        task_execution
                    )

                    execution_database_ids[task_id] = (
                        task_execution_db_id
                    )

                if task_execution.status == "PENDING":

                    task_execution.start()

                    task_execution_db_id = self._save_task_execution(
                        task_execution
                    )

                    execution_database_ids[task_id] = (
                        task_execution_db_id
                    )

                task.retry_count = task_execution.retry_count

                if task.retry_count > task.max_retries:

                    task.status = "FAILED"

                    task_execution.finish(
                        "FAILED",
                        error="Retry limit was exhausted before recovery"
                    )

                    self._save_task_execution(task_execution)

                    self._record_task_execution(
                        task_id,
                        "FAILED"
                    )

                    logger.error(
                        f"Task {task_id} cannot be resumed because its "
                        f"retry limit of {task.max_retries} was exhausted"
                    )

                    blocked_tasks.update(
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    continue

                task.status = "RUNNING"

                logger.info(f"Resuming task {task_id}")

                task_succeeded = False

                while True:

                    attempt_number = task.retry_count + 1

                    task_attempt = TaskAttempt(
                        run_id=dag_run.run_id,
                        task_id=task_id,
                        attempt_number=attempt_number,
                        task_execution_id=task_execution_db_id
                    )

                    self.task_attempts.append(task_attempt)
                    task_attempts.append(task_attempt)

                    task_attempt.start()
                    self._save_task_attempt(task_attempt)

                    try:
                        # Measure the duration of this recovered attempt.
                        with TASK_ATTEMPT_DURATION.labels(
                            dag_id=self.dag.dag_id,
                            task_id=task_id
                        ).time():
                            self._execute_task(task)

                        task.status = "SUCCESS"

                        task_attempt.finish("SUCCESS")
                        self._save_task_attempt(task_attempt)

                        self._record_task_attempt(
                            task_id,
                            "SUCCESS"
                        )

                        task_execution.finish("SUCCESS")
                        self._save_task_execution(task_execution)

                        self._record_task_execution(
                            task_id,
                            "SUCCESS"
                        )

                        logger.info(
                            f"Task {task_id} completed successfully "
                            f"on attempt {attempt_number}"
                        )

                        task_succeeded = True
                        break

                    except task.retryable_exceptions as error:

                        task_attempt.finish("FAILED", error=error)
                        self._save_task_attempt(task_attempt)

                        self._record_task_attempt(
                            task_id,
                            "FAILED"
                        )

                        if task.retry_count < task.max_retries:

                            task.retry_count += 1
                            task_execution.record_retry()
                            self._save_task_execution(task_execution)

                            self._record_task_retry(task_id)

                            task.status = "RETRYING"

                            delay = (
                                task.retry_delay
                                * task.backoff_factor
                                ** (task.retry_count - 1)
                            )

                            logger.warning(
                                f"Task {task_id} encountered a temporary "
                                f"error: {error}. Retry "
                                f"{task.retry_count}/{task.max_retries} "
                                f"in {delay} seconds"
                            )

                            time.sleep(delay)

                        else:

                            task.status = "FAILED"

                            task_execution.finish(
                                "FAILED",
                                error=error
                            )

                            self._save_task_execution(task_execution)

                            self._record_task_execution(
                                task_id,
                                "FAILED"
                            )

                            logger.error(
                                f"Task {task_id} failed after exhausting "
                                f"{task.max_retries} retries: {error}"
                            )

                            break

                    except Exception as error:

                        task_attempt.finish("FAILED", error=error)
                        self._save_task_attempt(task_attempt)

                        self._record_task_attempt(
                            task_id,
                            "FAILED"
                        )

                        task.status = "FAILED"

                        task_execution.finish(
                            "FAILED",
                            error=error
                        )

                        self._save_task_execution(task_execution)

                        self._record_task_execution(
                            task_id,
                            "FAILED"
                        )

                        logger.error(
                            f"Task {task_id} failed due to a permanent "
                            f"error: {error}"
                        )

                        break

                if not task_succeeded:

                    downstream_tasks = (
                        self.resolver.get_downstream_tasks(task_id)
                    )

                    blocked_tasks.update(downstream_tasks)

            dag_status = (
                "FAILED"
                if any(
                    execution.status == "FAILED"
                    for execution in execution_objects.values()
                )
                else "SUCCESS"
            )

            dag_run.finish(dag_status)
            self._save_dag_run(dag_run)

            self._record_dag_run(dag_status)

            logger.info(
                f"Recovered DAG {self.dag.dag_id} finished with status "
                f"{dag_run.status}"
            )

            return dag_run

        except Exception:

            if dag_run.status == "RUNNING":
                dag_run.finish("FAILED")
                self._save_dag_run(dag_run)

                self._record_dag_run("FAILED")

            raise

        finally:
            ACTIVE_DAG_RUNS.dec()