
import logging
from datetime import datetime, timedelta
from collections.abc import Callable

from core.execution_engine import ExecutionEngine


logger = logging.getLogger(__name__)


class BackfillManager:
    """Execute a DAG for one or more logical dates."""

    def __init__(self, dag, metadata_store):
        self.dag = dag
        self.metadata_store = metadata_store

        self.execution_engine = ExecutionEngine(
            dag,
            metadata_store=metadata_store
        )

    # -------------------------
    # VALIDATION
    # -------------------------

    def _validate_parameters(self, start_date, end_date, interval):

        if not isinstance(start_date, datetime):
            raise TypeError("start_date must be a datetime object.")

        if not isinstance(end_date, datetime):
            raise TypeError("end_date must be a datetime object.")

        if start_date.tzinfo is None or start_date.utcoffset() is None:
            raise ValueError("start_date must be timezone-aware.")

        if end_date.tzinfo is None or end_date.utcoffset() is None:
            raise ValueError("end_date must be timezone-aware.")

        if start_date > end_date:
            raise ValueError("start_date cannot be after end_date.")

        if not isinstance(interval, timedelta):
            raise TypeError("interval must be a timedelta object.")

        if interval.total_seconds() <= 0:
            raise ValueError("interval must be greater than zero.")

    # -------------------------
    # LOGICAL DATE GENERATION
    # -------------------------

    def _generate_logical_dates(self, start_date, end_date, interval):

        current_date = start_date

        while current_date <= end_date:
            yield current_date
            current_date += interval

    # -------------------------
    # INCREMENTAL BACKFILL
    # -------------------------

    def _get_successful_dates(self):

        dag_runs = self.metadata_store.get_dag_runs(
            dag_id=self.dag.dag_id
        )

        return {
            run["logical_date"]
            for run in dag_runs
            if run["status"] == "SUCCESS"
            and run.get("logical_date") is not None
        }

    # -------------------------
    # SELECTIVE DATE VALIDATION
    # -------------------------

    def _validate_logical_dates(self, logical_dates):

        if logical_dates is None:
            raise ValueError("logical_dates cannot be None.")

        if isinstance(logical_dates, (str, bytes)):
            raise TypeError(
                "logical_dates must be an iterable of datetime objects."
            )

        try:
            dates = list(logical_dates)

        except TypeError as error:
            raise TypeError(
                "logical_dates must be an iterable of datetime objects."
            ) from error

        for logical_date in dates:

            if not isinstance(logical_date, datetime):
                raise TypeError(
                    "Every selected logical date must be a datetime object."
                )

            if logical_date.tzinfo is None or logical_date.utcoffset() is None:
                raise ValueError(
                    "Every selected logical date must be timezone-aware."
                )

        return sorted(set(dates))

    # -------------------------
    # PROGRESS NOTIFICATION
    # -------------------------

    def _notify_progress(self, callback, event):

        if callback is None:
            return

        try:
            callback(event)

        except Exception:
            # Progress reporting must not interrupt DAG execution.
            logger.exception("Backfill progress callback failed.")

    # -------------------------
    # EXECUTION
    # -------------------------

    def _execute_dates(
        self,
        logical_dates,
        mode,
        progress_callback: Callable | None = None
    ):

        if mode not in ("FULL", "INCREMENTAL"):
            raise ValueError(
                "mode must be either 'FULL' or 'INCREMENTAL'."
            )

        successful_dates = (
            self._get_successful_dates()
            if mode == "INCREMENTAL"
            else set()
        )

        results = []

        for logical_date in logical_dates:

            # Notify that processing of this date has started.
            self._notify_progress(
                progress_callback,
                {
                    "event": "date_started",
                    "logical_date": logical_date
                }
            )

            # Skip dates that already succeeded in incremental mode.
            if logical_date in successful_dates:

                result = {
                    "logical_date": logical_date,
                    "status": "SKIPPED",
                    "run_id": None
                }

                results.append(result)

                logger.info(
                    "Skipping logical date %s because it already succeeded.",
                    logical_date
                )

                self._notify_progress(
                    progress_callback,
                    {
                        "event": "date_completed",
                        "result": result
                    }
                )

                continue

            previous_error_count = len(
                self.execution_engine.persistence_errors
            )

            logger.info(
                "Starting %s backfill for logical date %s.",
                mode,
                logical_date
            )

            try:

                dag_run = self.execution_engine.execute(
                    logical_date=logical_date
                )

                # Check persistence errors generated by this execution.
                new_errors = self.execution_engine.persistence_errors[
                    previous_error_count:
                ]

                if new_errors:
                    raise RuntimeError(
                        f"Metadata persistence failed: {new_errors[-1]}"
                    )

                result = {
                    "logical_date": logical_date,
                    "status": dag_run.status,
                    "run_id": dag_run.run_id
                }

                results.append(result)

                logger.info(
                    "Backfill finished for %s with status %s.",
                    logical_date,
                    dag_run.status
                )

                self._notify_progress(
                    progress_callback,
                    {
                        "event": "date_completed",
                        "result": result
                    }
                )

            except Exception:

                logger.exception(
                    "Backfill failed for logical date %s.",
                    logical_date
                )

                failed_result = {
                    "logical_date": logical_date,
                    "status": "FAILED",
                    "run_id": None
                }

                results.append(failed_result)

                self._notify_progress(
                    progress_callback,
                    {
                        "event": "date_completed",
                        "result": failed_result
                    }
                )

                raise

        return results

    # -------------------------
    # FULL BACKFILL
    # -------------------------

    def full_backfill(
        self,
        start_date,
        end_date,
        interval=timedelta(days=1),
        progress_callback=None
    ):

        self._validate_parameters(
            start_date,
            end_date,
            interval
        )

        logical_dates = list(
            self._generate_logical_dates(
                start_date,
                end_date,
                interval
            )
        )

        return self._execute_dates(
            logical_dates,
            mode="FULL",
            progress_callback=progress_callback
        )

    # -------------------------
    # INCREMENTAL BACKFILL
    # -------------------------

    def incremental_backfill(
        self,
        start_date,
        end_date,
        interval=timedelta(days=1),
        progress_callback=None
    ):

        self._validate_parameters(
            start_date,
            end_date,
            interval
        )

        logical_dates = list(
            self._generate_logical_dates(
                start_date,
                end_date,
                interval
            )
        )

        return self._execute_dates(
            logical_dates,
            mode="INCREMENTAL",
            progress_callback=progress_callback
        )

    # -------------------------
    # SELECTIVE BACKFILL
    # -------------------------

    def selective_backfill(
        self,
        logical_dates,
        mode="FULL",
        progress_callback=None
    ):

        selected_dates = self._validate_logical_dates(
            logical_dates
        )

        return self._execute_dates(
            selected_dates,
            mode=mode,
            progress_callback=progress_callback
        )
