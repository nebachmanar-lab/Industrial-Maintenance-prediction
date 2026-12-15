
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

    # Initialize the scheduler and optionally connect a Metadata Store.
    def __init__(self, check_interval=1, metadata_store=None):

        # Validate the scheduler checking interval.
        if (
            isinstance(check_interval, bool)
            or not isinstance(check_interval, (int, float))
            or not math.isfinite(check_interval)
            or check_interval <= 0
        ):
            raise ValueError("Check interval must be a positive number")

        # Store the interval between scheduling checks.
        self.check_interval = check_interval

        # Store the PostgreSQL Metadata Store, if one was provided.
        self.metadata_store = metadata_store

        # Store registered DAGs and their scheduling information.
        self.scheduled_dags = {}

        # Create an event that signals the scheduler to stop.
        self.stop_event = Event()

        # Keep a reference to the main scheduler thread.
        self.scheduler_thread = None

        # Protect shared scheduling information from concurrent access.
        self.lock = Lock()

    # ---------------------------------------------------------
    # 1. REGISTER A DAG
    # ---------------------------------------------------------

    # Register a DAG for periodic execution.
    def register_dag(self, dag, interval_seconds, run_immediately=False):

        # Ensure that the provided DAG has a valid identifier.
        if not hasattr(dag, "dag_id") or not dag.dag_id:
            raise ValueError("A valid DAG with an ID is required")

        # Validate the execution interval.
        if (
            isinstance(interval_seconds, bool)
            or not isinstance(interval_seconds, (int, float))
            or not math.isfinite(interval_seconds)
            or interval_seconds <= 0
        ):
            raise ValueError("Interval must be a positive number")

        # Ensure that run_immediately is a boolean.
        if not isinstance(run_immediately, bool):
            raise TypeError("run_immediately must be a boolean")

        # Protect the registration operation with the scheduler lock.
        with self.lock:

            # Prevent the same DAG from being registered twice.
            if dag.dag_id in self.scheduled_dags:
                raise ValueError(
                    f"DAG '{dag.dag_id}' is already registered"
                )

            # Read the current monotonic clock.
            current_time = time.monotonic()

            # Decide when the first execution should happen.
            next_run = (
                current_time
                if run_immediately
                else current_time + interval_seconds
            )

            # Save the DAG and its scheduling information.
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

        # Log the successful registration.
        logger.info(
            "DAG '%s' registered with interval of %s seconds",
            dag.dag_id,
            interval_seconds
        )

    # ---------------------------------------------------------
    # 2. UNREGISTER A DAG
    # ---------------------------------------------------------

    # Remove a DAG from the scheduler.
    def unregister_dag(self, dag_id):

        # Protect the registration dictionary.
        with self.lock:

            # Check that the DAG exists.
            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            # Retrieve its scheduling information.
            schedule = self.scheduled_dags[dag_id]

            # Prevent removal while an execution is active.
            if schedule["is_running"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is currently running"
                )

            # Remove the DAG from the scheduler.
            del self.scheduled_dags[dag_id]

        # Log the removal.
        logger.info("DAG '%s' unregistered", dag_id)

    # ---------------------------------------------------------
    # 3. INTERNAL DAG EXECUTION
    # ---------------------------------------------------------

    # Execute a DAG using the Execution Engine.
    def _execute_dag(self, dag_id, run_type):

        # Safely retrieve the DAG from the registration dictionary.
        with self.lock:

            # Stop if the DAG has somehow been removed.
            if dag_id not in self.scheduled_dags:
                return

            # Retrieve the DAG object.
            dag = self.scheduled_dags[dag_id]["dag"]

        # Log the beginning of this execution.
        logger.info(
            "Starting %s execution of DAG '%s'",
            run_type,
            dag_id
        )

        # Assume failure until the Execution Engine reports otherwise.
        execution_status = "FAILED"

        try:

            # Create the Execution Engine with the shared Metadata Store.
            # This is the main change: executions can now be persisted.
            engine = ExecutionEngine(
                dag,
                metadata_store=self.metadata_store
            )

            # Execute the DAG and receive its run record.
            dag_run = engine.execute()

            # Retrieve the final status from the DAG Run.
            execution_status = dag_run.status

            # Log the final execution status.
            logger.info(
                "DAG '%s' finished with status: %s",
                dag_id,
                execution_status
            )

        except Exception:

            # Log unexpected errors without crashing the scheduler loop.
            logger.exception(
                "Execution failed for DAG '%s'",
                dag_id
            )

        finally:

            # Safely update the scheduling information.
            with self.lock:

                # Check that the DAG is still registered.
                if dag_id in self.scheduled_dags:

                    # Retrieve its scheduling information.
                    schedule = self.scheduled_dags[dag_id]

                    # Mark the DAG as no longer running.
                    schedule["is_running"] = False

                    # Record the execution completion timestamp.
                    schedule["last_run"] = time.time()

                    # Save the final execution status.
                    schedule["last_status"] = execution_status

                    # Clear the reference to the completed thread.
                    schedule["thread"] = None

                    # Schedule the next run if automatic scheduling is active.
                    if not schedule["is_paused"]:
                        schedule["next_run"] = (
                            time.monotonic()
                            + schedule["interval"]
                        )

            # Log the completion of the execution thread.
            logger.info(
                "Execution thread completed for DAG '%s'",
                dag_id
            )

    # ---------------------------------------------------------
    # 4. INTERNAL EXECUTION LAUNCHER
    # ---------------------------------------------------------

    # Reserve a DAG and launch its execution in a background thread.
    def _launch_dag(self, dag_id, run_type):

        # Protect the reservation operation with the lock.
        with self.lock:

            # Ensure that the requested DAG is registered.
            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            # Retrieve its scheduling information.
            schedule = self.scheduled_dags[dag_id]

            # Prevent two executions of the same DAG from overlapping.
            if schedule["is_running"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is already running"
                )

            # Reserve the DAG before starting its execution.
            schedule["is_running"] = True

            # Record whether the execution was manual or scheduled.
            schedule["last_run_type"] = run_type

            # Create the execution thread.
            execution_thread = Thread(
                target=self._execute_dag,
                args=(dag_id, run_type),
                name=f"DAG-{dag_id}",
                daemon=True
            )

            # Store the thread reference.
            schedule["thread"] = execution_thread

            try:

                # Start the execution thread.
                execution_thread.start()

            except Exception:

                # Restore the scheduling state if thread startup fails.
                schedule["is_running"] = False
                schedule["thread"] = None

                # Pass the original startup error to the caller.
                raise

        # Log the execution request.
        logger.info(
            "%s execution requested for DAG '%s'",
            run_type,
            dag_id
        )

    # ---------------------------------------------------------
    # 5. MANUAL DAG TRIGGER
    # ---------------------------------------------------------

    # Trigger a DAG immediately without waiting for its scheduled time.
    def trigger_dag(self, dag_id):

        # Launch the DAG using the MANUAL execution type.
        self._launch_dag(dag_id, "MANUAL")

    # ---------------------------------------------------------
    # 6. PAUSE A DAG
    # ---------------------------------------------------------

    # Temporarily suspend automatic scheduling for a DAG.
    def pause_dag(self, dag_id):

        # Protect the scheduling state.
        with self.lock:

            # Ensure that the DAG exists.
            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            # Retrieve its scheduling information.
            schedule = self.scheduled_dags[dag_id]

            # Prevent pausing a DAG that is already paused.
            if schedule["is_paused"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is already paused"
                )

            # Disable automatic scheduling.
            schedule["is_paused"] = True

        # Log the pause operation.
        logger.info(
            "Automatic scheduling paused for DAG '%s'",
            dag_id
        )

    # ---------------------------------------------------------
    # 7. RESUME A DAG
    # ---------------------------------------------------------

    # Reactivate automatic scheduling for a paused DAG.
    def resume_dag(self, dag_id):

        # Protect the scheduling state.
        with self.lock:

            # Ensure that the DAG exists.
            if dag_id not in self.scheduled_dags:
                raise ValueError(f"DAG '{dag_id}' is not registered")

            # Retrieve its scheduling information.
            schedule = self.scheduled_dags[dag_id]

            # Only resume DAGs that are currently paused.
            if not schedule["is_paused"]:
                raise RuntimeError(
                    f"DAG '{dag_id}' is not paused"
                )

            # Reactivate automatic scheduling.
            schedule["is_paused"] = False

            # Schedule the next run after one complete interval.
            schedule["next_run"] = (
                time.monotonic()
                + schedule["interval"]
            )

        # Log the resume operation.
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

        # Recovery requires a configured Metadata Store.
        if self.metadata_store is None:
            logger.warning(
                "Recovery skipped: no Metadata Store configured."
            )
            return []

        # Recovery must happen before normal scheduling begins.
        with self.lock:

            if (
                self.scheduler_thread is not None
                and self.scheduler_thread.is_alive()
            ):
                raise RuntimeError(
                    "Cannot recover runs after the scheduler has started."
                )

            # Ensure that no DAG is already executing.
            if any(
                schedule["is_running"]
                for schedule in self.scheduled_dags.values()
            ):
                raise RuntimeError(
                    "Cannot recover while a DAG execution is active."
                )

            # Create a snapshot of the registered DAGs.
            registered_dags = {
                dag_id: schedule["dag"]
                for dag_id, schedule in self.scheduled_dags.items()
            }

        # Retrieve persisted DAG runs from PostgreSQL.
        dag_runs = self.metadata_store.get_dag_runs()

        # Keep track of successfully recovered runs.
        recovered_runs = []

        # Keep track of runs that could not be recovered.
        recovery_errors = []

        # Inspect every persisted DAG run.
        for run in dag_runs:

            # Only RUNNING runs are candidates for recovery.
            if run["status"].upper() != "RUNNING":
                continue

            # Retrieve the DAG associated with this run.
            dag_id = run["dag_id"]

            # Retrieve the original run identifier.
            run_id = str(run["run_id"])

            # Ensure that the DAG is registered in this application.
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

                # Create an execution engine for the original DAG.
                engine = ExecutionEngine(
                    registered_dags[dag_id],
                    metadata_store=self.metadata_store
                )

                # Resume the existing run instead of creating a new one.
                engine.resume(run_id)

                # Retrieve the updated run status from PostgreSQL.
                updated_run = self.metadata_store.get_dag_run(run_id)

                # Ensure recovery actually updated the run.
                if (
                    updated_run is None
                    or updated_run["status"].upper() == "RUNNING"
                ):
                    raise RuntimeError(
                        "Recovery finished without updating the run status."
                    )

                # Record the recovered run.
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

                # Record the failure so startup cannot silently ignore it.
                recovery_errors.append({
                    "run_id": run_id,
                    "dag_id": dag_id,
                    "error": str(error)
                })

                logger.exception(
                    "Could not recover run '%s'.",
                    run_id
                )

        # Do not start normal scheduling if a recovery attempt failed.
        if recovery_errors:
            raise RuntimeError(
                f"Recovery failed for {len(recovery_errors)} run(s). "
                "Normal scheduling must not start."
            )

        # Return the successfully recovered runs.
        return recovered_runs

    # ---------------------------------------------------------
    # 8. MAIN SCHEDULING LOOP
    # ---------------------------------------------------------

    # Continuously check registered DAGs and launch those that are due.
    def _run(self):

        # Log the scheduler startup.
        logger.info("Scheduler started")

        # Continue checking until the stop event is signaled.
        while not self.stop_event.is_set():

            # Read the current monotonic time.
            current_time = time.monotonic()

            # Store execution threads that need to be started.
            threads_to_start = []

            # Identify and reserve due DAGs while holding the lock.
            with self.lock:

                # Inspect every registered DAG.
                for dag_id, schedule in self.scheduled_dags.items():

                    # Check whether the next execution time has arrived.
                    is_due = current_time >= schedule["next_run"]

                    # Check whether the DAG is available.
                    is_available = not schedule["is_running"]

                    # Check whether automatic scheduling is enabled.
                    is_active = not schedule["is_paused"]

                    # Launch only DAGs that are due, available and active.
                    if is_due and is_available and is_active:

                        # Reserve the DAG before releasing the lock.
                        schedule["is_running"] = True

                        # Record the execution type.
                        schedule["last_run_type"] = "SCHEDULED"

                        # Create the execution thread.
                        execution_thread = Thread(
                            target=self._execute_dag,
                            args=(dag_id, "SCHEDULED"),
                            name=f"DAG-{dag_id}",
                            daemon=True
                        )

                        # Store the thread reference.
                        schedule["thread"] = execution_thread

                        # Add the thread to the launch list.
                        threads_to_start.append(
                            (dag_id, execution_thread)
                        )

            # Start execution threads outside the lock.
            for dag_id, execution_thread in threads_to_start:

                try:

                    # Start the scheduled execution.
                    execution_thread.start()

                    # Log the successful thread startup.
                    logger.info(
                        "Scheduled execution launched for DAG '%s'",
                        dag_id
                    )

                except Exception:

                    # Restore the scheduling state if startup fails.
                    with self.lock:

                        # Check that the DAG is still registered.
                        if dag_id in self.scheduled_dags:

                            # Retrieve its scheduling information.
                            schedule = self.scheduled_dags[dag_id]

                            # Release the reservation.
                            schedule["is_running"] = False
                            schedule["thread"] = None

                    # Log the thread startup error.
                    logger.exception(
                        "Could not start DAG '%s'",
                        dag_id
                    )

            # Wait before checking schedules again.
            self.stop_event.wait(self.check_interval)

        # Log the end of the scheduling loop.
        logger.info("Scheduler main loop stopped")

    # ---------------------------------------------------------
    # 9. START THE SCHEDULER
    # ---------------------------------------------------------

    # Start the scheduler in a background thread.
    def start(self):

        # Prevent starting a second scheduler thread.
        if (
            self.scheduler_thread is not None
            and self.scheduler_thread.is_alive()
        ):
            raise RuntimeError("Scheduler is already running")

        # Clear a previous stop signal to allow startup.
        self.stop_event.clear()

        # Create the main scheduling thread.
        self.scheduler_thread = Thread(
            target=self._run,
            name="WorkflowScheduler",
            daemon=True
        )

        # Start the scheduling thread.
        self.scheduler_thread.start()

        # Log the startup request.
        logger.info("Scheduler startup requested")

    # ---------------------------------------------------------
    # 10. STOP THE SCHEDULER
    # ---------------------------------------------------------

    # Stop scheduling and optionally wait for active executions.
    def stop(self, wait=True):

        # Signal the main scheduling loop to stop.
        self.stop_event.set()

        # Wait for the scheduling loop to finish.
        if (
            self.scheduler_thread is not None
            and self.scheduler_thread is not current_thread()
        ):
            self.scheduler_thread.join()

        # Wait for active DAG executions if requested.
        if wait:

            # Collect active execution threads safely.
            with self.lock:
                active_threads = [
                    schedule["thread"]
                    for schedule in self.scheduled_dags.values()
                    if schedule["thread"] is not None
                ]

            # Wait for each active execution thread to finish.
            for thread in active_threads:

                # Avoid attempting to join the current thread.
                if thread is not current_thread():
                    thread.join()

        # Log the shutdown.
        logger.info("Scheduler shutdown complete")

    # ---------------------------------------------------------
    # 11. GET SCHEDULE INFORMATION
    # ---------------------------------------------------------

    # Retrieve scheduling information for one or all registered DAGs.
    def get_schedule_info(self, dag_id=None):

        # Protect the scheduling information while reading it.
        with self.lock:

            # Retrieve only the requested DAG if an ID was provided.
            if dag_id is not None:

                # Ensure that the requested DAG exists.
                if dag_id not in self.scheduled_dags:
                    raise ValueError(
                        f"DAG '{dag_id}' is not registered"
                    )

                # Build a dictionary containing only that DAG.
                schedules = {
                    dag_id: self.scheduled_dags[dag_id]
                }

            else:

                # Copy the registration dictionary for inspection.
                schedules = self.scheduled_dags.copy()

            # Prepare the result dictionary.
            result = {}

            # Build the information returned for each DAG.
            for current_id, schedule in schedules.items():

                # Calculate the time remaining before its next run.
                remaining_time = max(
                    0,
                    schedule["next_run"] - time.monotonic()
                )

                # Store the useful scheduling information.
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

            # Return the collected scheduling information.
            return result
