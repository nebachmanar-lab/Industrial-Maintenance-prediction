
# Import logging to record scheduler activity and errors.
import logging

# Import math to validate numeric scheduling intervals.
import math

# Import time to calculate scheduling intervals and execution timestamps.
import time

# Import threading tools for background execution and synchronization.
from threading import Event, Lock, Thread, current_thread

# Import the execution engine that runs DAG tasks.
from core.execution_engine import ExecutionEngine

# Import Prometheus scheduler metric.
from core.metrics import SCHEDULER_RUNNING


# Create the logger used by this module.
logger = logging.getLogger(__name__)


class Scheduler:
    """
    Automatically schedules and launches DAG executions.

    The Scheduler decides WHEN a DAG runs.
    The ExecutionEngine decides HOW its tasks run.
    The MetadataStore remembers WHAT happened during execution.

    Features:
    - Periodic execution.
    - Manual triggering.
    - Pause and resume.
    - Multiple registered DAGs.
    - Parallel execution of different DAGs.
    - Protection against overlapping executions.
    - PostgreSQL metadata persistence.
    - Execution error handling.
    - Safe scheduler startup and shutdown.
    - Schedule information retrieval.
    """

    def __init__(self, check_interval=1, metadata_store=None):

        if (
            isinstance(check_interval, bool)
            or not isinstance(check_interval, (int, float))
            or not math.isfinite(check_interval)
            or check_interval <= 0
        ):
            raise ValueError("Check interval must be a positive number")

        self.check_interval = check_interval
        self.metadata_store = metadata_store
        self.scheduled_dags = {}
        self.stop_event = Event()
        self.scheduler_thread = None
        self.lock = Lock()

    # ---------------------------------------------------------
    # 1. REGISTER A DAG
    # ---------------------------------------------------------

    def register_dag(self, dag, interval_seconds, run_immediately=False):

        if not hasattr(dag, "dag_id") or not dag.dag_id:
            raise ValueError("A valid DAG with an ID is required")

        if (
            isinstance(interval_seconds, bool)
            or not isinstance(interval_seconds, (int, float))
            or not math.isfinite(interval_seconds)
            or interval_seconds <= 0
        ):
            raise ValueError("Interval must be a positive number")

        if not isinstance(run_immediately, bool):
            raise TypeError("run_immediately must be a boolean")

        with self.lock:

            if dag.dag_id in self.scheduled_dags:
                raise ValueError(
                    f"DAG '{dag.dag_id}' is already registered"
                )

            current_time = time.monotonic()

            next_run = (
                current_time
                if run_immediately
                else current_time + interval_seconds
            )

            self.scheduled_dags[dag.dag_id] = {
                "dag": dag,
                "interval": interval_seconds,
                "next_run": next_run,
                "is_running": False,
                "is_paused": False,
                "last_run": None,
                "last_status": None,
                "last_run_type": None,
                "thread": None
            }

        logger.info(
            "DAG '%s' registered with interval of %s seconds",
            dag.dag_id,
            interval_seconds
        )

    # ---------------------------------------------------------
    # 2. UNREGISTER A DAG
    # ---------------------------------------------------------

    def unregister_dag(self, dag_id):

        with self.lock:

            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            schedule = self.scheduled_dags[dag_id]

            if schedule["is_running"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is currently running"
                )

            del self.scheduled_dags[dag_id]

        logger.info("DAG '%s' unregistered", dag_id)

    # ---------------------------------------------------------
    # 3. INTERNAL DAG EXECUTION
    # ---------------------------------------------------------

    def _execute_dag(self, dag_id, run_type):

        with self.lock:

            if dag_id not in self.scheduled_dags:
                return

            dag = self.scheduled_dags[dag_id]["dag"]

        logger.info(
            "Starting %s execution of DAG '%s'",
            run_type,
            dag_id
        )

        execution_status = "FAILED"

        try:

            engine = ExecutionEngine(
                dag,
                metadata_store=self.metadata_store
            )

            dag_run = engine.execute()
            execution_status = dag_run.status

            logger.info(
                "DAG '%s' finished with status: %s",
                dag_id,
                execution_status
            )

        except Exception:

            logger.exception(
                "Execution failed for DAG '%s'",
                dag_id
            )

        finally:

            with self.lock:

                if dag_id in self.scheduled_dags:

                    schedule = self.scheduled_dags[dag_id]

                    schedule["is_running"] = False
                    schedule["last_run"] = time.time()
                    schedule["last_status"] = execution_status
                    schedule["thread"] = None

                    if not schedule["is_paused"]:
                        schedule["next_run"] = (
                            time.monotonic()
                            + schedule["interval"]
                        )

            logger.info(
                "Execution thread completed for DAG '%s'",
                dag_id
            )

    # ---------------------------------------------------------
    # 4. INTERNAL EXECUTION LAUNCHER
    # ---------------------------------------------------------

    def _launch_dag(self, dag_id, run_type):

        with self.lock:

            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            schedule = self.scheduled_dags[dag_id]

            if schedule["is_running"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is already running"
                )

            schedule["is_running"] = True
            schedule["last_run_type"] = run_type

            execution_thread = Thread(
                target=self._execute_dag,
                args=(dag_id, run_type),
                name=f"DAG-{dag_id}",
                daemon=True
            )

            schedule["thread"] = execution_thread

            try:
                execution_thread.start()

            except Exception:
                schedule["is_running"] = False
                schedule["thread"] = None
                raise

        logger.info(
            "%s execution requested for DAG '%s'",
            run_type,
            dag_id
        )

    # ---------------------------------------------------------
    # 5. MANUAL DAG TRIGGER
    # ---------------------------------------------------------

    def trigger_dag(self, dag_id):
        self._launch_dag(dag_id, "MANUAL")

    # ---------------------------------------------------------
    # 6. PAUSE A DAG
    # ---------------------------------------------------------

    def pause_dag(self, dag_id):

        with self.lock:

            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            schedule = self.scheduled_dags[dag_id]

            if schedule["is_paused"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is already paused"
                )

            schedule["is_paused"] = True

        logger.info(
            "Automatic scheduling paused for DAG '%s'",
            dag_id
        )

    # ---------------------------------------------------------
    # 7. RESUME A DAG
    # ---------------------------------------------------------

    def resume_dag(self, dag_id):

        with self.lock:

            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            schedule = self.scheduled_dags[dag_id]

            if not schedule["is_paused"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is not paused"
                )

            schedule["is_paused"] = False

            schedule["next_run"] = (
                time.monotonic()
                + schedule["interval"]
            )

        logger.info(
            "Automatic scheduling resumed for DAG '%s'",
            dag_id
        )

    # ---------------------------------------------------------
    # 7.5. RECOVER INTERRUPTED DAG RUNS
    # ---------------------------------------------------------

    def recover_interrupted_runs(self):
        """
        Find DAG runs left in RUNNING state and resume them.

        This method must be called before the scheduler starts.
        It assumes that only one application instance is running.
        """

        if self.metadata_store is None:
            logger.warning(
                "Recovery skipped: no Metadata Store configured."
            )
            return []

        with self.lock:

            if (
                self.scheduler_thread is not None
                and self.scheduler_thread.is_alive()
            ):
                raise RuntimeError(
                    "Cannot recover runs after the scheduler has started."
                )

            if any(
                schedule["is_running"]
                for schedule in self.scheduled_dags.values()
            ):
                raise RuntimeError(
                    "Cannot recover while a DAG execution is active."
                )

            registered_dags = {
                dag_id: schedule["dag"]
                for dag_id, schedule in self.scheduled_dags.items()
            }

        dag_runs = self.metadata_store.get_dag_runs()

        recovered_runs = []
        recovery_errors = []

        for run in dag_runs:

            if run["status"].upper() != "RUNNING":
                continue

            dag_id = run["dag_id"]
            run_id = str(run["run_id"])

            if dag_id not in registered_dags:
                logger.warning(
                    "Cannot recover run '%s': DAG '%s' is not registered.",
                    run_id,
                    dag_id
                )
                continue

            try:

                logger.info(
                    "Recovering interrupted run '%s' of DAG '%s'.",
                    run_id,
                    dag_id
                )

                engine = ExecutionEngine(
                    registered_dags[dag_id],
                    metadata_store=self.metadata_store
                )

                engine.resume(run_id)

                updated_run = self.metadata_store.get_dag_run(run_id)

                if (
                    updated_run is None
                    or updated_run["status"].upper() == "RUNNING"
                ):
                    raise RuntimeError(
                        "Recovery finished without updating the run status."
                    )

                recovered_runs.append({
                    "run_id": run_id,
                    "dag_id": dag_id,
                    "status": updated_run["status"]
                })

                logger.info(
                    "Run '%s' recovered with status '%s'.",
                    run_id,
                    updated_run["status"]
                )

            except Exception as error:

                recovery_errors.append({
                    "run_id": run_id,
                    "dag_id": dag_id,
                    "error": str(error)
                })

                logger.exception(
                    "Could not recover run '%s'.",
                    run_id
                )

        if recovery_errors:
            raise RuntimeError(
                f"Recovery failed for {len(recovery_errors)} run(s). "
                "Normal scheduling must not start."
            )

        return recovered_runs

    # ---------------------------------------------------------
    # 8. MAIN SCHEDULING LOOP
    # ---------------------------------------------------------

    def _run(self):

        logger.info("Scheduler started")

        # Set the Prometheus gauge when the scheduler starts.
        SCHEDULER_RUNNING.set(1)

        try:

            while not self.stop_event.is_set():

                current_time = time.monotonic()
                threads_to_start = []

                with self.lock:

                    for dag_id, schedule in self.scheduled_dags.items():

                        is_due = current_time >= schedule["next_run"]
                        is_available = not schedule["is_running"]
                        is_active = not schedule["is_paused"]

                        if is_due and is_available and is_active:

                            schedule["is_running"] = True
                            schedule["last_run_type"] = "SCHEDULED"

                            execution_thread = Thread(
                                target=self._execute_dag,
                                args=(dag_id, "SCHEDULED"),
                                name=f"DAG-{dag_id}",
                                daemon=True
                            )

                            schedule["thread"] = execution_thread

                            threads_to_start.append(
                                (dag_id, execution_thread)
                            )

                for dag_id, execution_thread in threads_to_start:

                    try:

                        execution_thread.start()

                        logger.info(
                            "Scheduled execution launched for DAG '%s'",
                            dag_id
                        )

                    except Exception:

                        with self.lock:

                            if dag_id in self.scheduled_dags:

                                schedule = self.scheduled_dags[dag_id]

                                schedule["is_running"] = False
                                schedule["thread"] = None

                        logger.exception(
                            "Could not start DAG '%s'",
                            dag_id
                        )

                self.stop_event.wait(self.check_interval)

        finally:

            # Always reset the gauge when the scheduling loop exits.
            SCHEDULER_RUNNING.set(0)

            logger.info("Scheduler main loop stopped")

    # ---------------------------------------------------------
    # 9. START THE SCHEDULER
    # ---------------------------------------------------------

    def start(self):

        if (
            self.scheduler_thread is not None
            and self.scheduler_thread.is_alive()
        ):
            raise RuntimeError("Scheduler is already running")

        self.stop_event.clear()

        self.scheduler_thread = Thread(
            target=self._run,
            name="WorkflowScheduler",
            daemon=True
        )

        self.scheduler_thread.start()

        logger.info("Scheduler startup requested")

    # ---------------------------------------------------------
    # 10. STOP THE SCHEDULER
    # ---------------------------------------------------------

    def stop(self, wait=True):

        self.stop_event.set()

        if (
            self.scheduler_thread is not None
            and self.scheduler_thread is not current_thread()
        ):
            self.scheduler_thread.join()

        if wait:

            with self.lock:
                active_threads = [
                    schedule["thread"]
                    for schedule in self.scheduled_dags.values()
                    if schedule["thread"] is not None
                ]

            for thread in active_threads:

                if thread is not current_thread():
                    thread.join()

        logger.info("Scheduler shutdown complete")

    # ---------------------------------------------------------
    # 11. GET SCHEDULE INFORMATION
    # ---------------------------------------------------------

    def get_schedule_info(self, dag_id=None):

        with self.lock:

            if dag_id is not None:

                if dag_id not in self.scheduled_dags:
                    raise ValueError(
                        f"DAG '{dag_id}' is not registered"
                    )

                schedules = {
                    dag_id: self.scheduled_dags[dag_id]
                }

            else:
                schedules = self.scheduled_dags.copy()

            result = {}

            for current_id, schedule in schedules.items():

                remaining_time = max(
                    0,
                    schedule["next_run"] - time.monotonic()
                )

                result[current_id] = {
                    "interval_seconds": schedule["interval"],
                    "is_running": schedule["is_running"],
                    "is_paused": schedule["is_paused"],
                    "next_run_in_seconds": (
                        None
                        if schedule["is_paused"]
                        else round(remaining_time, 2)
                    ),
                    "last_run": schedule["last_run"],
                    "last_status": schedule["last_status"],
                    "last_run_type": schedule["last_run_type"]
                }

            return result
