
# Import logging to record backfill events and errors.
import logging

# Import datetime types to validate and generate logical dates.
from datetime import datetime, timedelta

# Import the execution engine responsible for running the DAG.
from core.execution_engine import ExecutionEngine


# Create a logger for the backfill manager.
logger = logging.getLogger(__name__)


class BackfillManager:
    # Initialize the manager with a DAG and a metadata store.
    def __init__(self, dag, metadata_store):
        # Keep a reference to the DAG that will be backfilled.
        self.dag = dag

        # Keep a reference to PostgreSQL metadata persistence.
        self.metadata_store = metadata_store

        # Create an execution engine connected to the metadata store.
        self.execution_engine = ExecutionEngine(
            dag,
            metadata_store=metadata_store
        )

    # Validate the parameters used for date-range backfilling.
    def _validate_parameters(self, start_date, end_date, interval):
        # Make sure the start date is a datetime.
        if not isinstance(start_date, datetime):
            raise TypeError("start_date must be a datetime object.")

        # Make sure the end date is a datetime.
        if not isinstance(end_date, datetime):
            raise TypeError("end_date must be a datetime object.")

        # Make sure the start date includes timezone information.
        if start_date.tzinfo is None or start_date.utcoffset() is None:
            raise ValueError("start_date must be timezone-aware.")

        # Make sure the end date includes timezone information.
        if end_date.tzinfo is None or end_date.utcoffset() is None:
            raise ValueError("end_date must be timezone-aware.")

        # Make sure the start date does not come after the end date.
        if start_date > end_date:
            raise ValueError("start_date cannot be after end_date.")

        # Make sure the interval is a timedelta.
        if not isinstance(interval, timedelta):
            raise TypeError("interval must be a timedelta object.")

        # Make sure the interval is strictly positive.
        if interval.total_seconds() <= 0:
            raise ValueError("interval must be greater than zero.")

    # Generate logical dates between the start and end dates, inclusively.
    def _generate_logical_dates(self, start_date, end_date, interval):
        # Begin with the requested start date.
        current_date = start_date

        # Continue while the current date is inside the requested range.
        while current_date <= end_date:
            # Return the current logical date.
            yield current_date

            # Move forward by the requested interval.
            current_date += interval

    # Retrieve logical dates that already have successful DAG runs.
    def _get_successful_dates(self):
        # Retrieve the stored runs belonging to this DAG.
        dag_runs = self.metadata_store.get_dag_runs(
            dag_id=self.dag.dag_id
        )

        # Keep only logical dates from successful runs.
        successful_dates = {
            run["logical_date"]
            for run in dag_runs
            if run["status"] == "SUCCESS"
        }

        # Return the dates as a set for efficient lookup.
        return successful_dates

    # Validate and normalize a collection of selected logical dates.
    def _validate_logical_dates(self, logical_dates):
        # Reject None because the caller must provide a collection.
        if logical_dates is None:
            raise ValueError("logical_dates cannot be None.")

        # Reject strings because they are iterable but are not date collections.
        if isinstance(logical_dates, (str, bytes)):
            raise TypeError("logical_dates must be an iterable of datetime objects.")

        # Convert the iterable to a list so it can be checked and sorted.
        try:
            dates = list(logical_dates)
        except TypeError as error:
            raise TypeError(
                "logical_dates must be an iterable of datetime objects."
            ) from error

        # Validate every selected logical date.
        for logical_date in dates:
            # Require each selected value to be a datetime.
            if not isinstance(logical_date, datetime):
                raise TypeError(
                    "Every selected logical date must be a datetime object."
                )

            # Require timezone information to avoid ambiguous logical dates.
            if logical_date.tzinfo is None or logical_date.utcoffset() is None:
                raise ValueError(
                    "Every selected logical date must be timezone-aware."
                )

        # Remove duplicate dates and sort them chronologically.
        return sorted(set(dates))

    # Execute a collection of logical dates using the selected backfill mode.
    def _execute_dates(self, logical_dates, mode):
        # Accept only the two supported backfill modes.
        if mode not in ("FULL", "INCREMENTAL"):
            raise ValueError("mode must be either 'FULL' or 'INCREMENTAL'.")

        # Retrieve successful dates only when incremental mode is requested.
        successful_dates = (
            self._get_successful_dates()
            if mode == "INCREMENTAL"
            else set()
        )

        # Store the result of every selected logical date.
        results = []

        # Process the requested dates one by one.
        for logical_date in logical_dates:
            # In incremental mode, do not rerun dates that already succeeded.
            if logical_date in successful_dates:
                # Record that this date was skipped.
                results.append({
                    "logical_date": logical_date,
                    "status": "SKIPPED",
                    "run_id": None
                })

                # Write the skip event to the logs.
                logger.info(
                    "Skipping logical date %s because it already succeeded.",
                    logical_date
                )

                # Move to the next selected date.
                continue

            # Remember how many persistence errors existed before this run.
            previous_error_count = len(
                self.execution_engine.persistence_errors
            )

            # Log the beginning of this logical date's execution.
            logger.info(
                "Starting %s backfill for logical date %s.",
                mode,
                logical_date
            )

            try:
                # Execute the complete DAG for this logical date.
                dag_run = self.execution_engine.execute(
                    logical_date=logical_date
                )

                # Check only persistence errors produced by this execution.
                new_errors = self.execution_engine.persistence_errors[
                    previous_error_count:
                ]

                # Raise an error if this run produced a persistence problem.
                if new_errors:
                    raise RuntimeError(
                        f"Metadata persistence failed: {new_errors[-1]}"
                    )

                # Record the execution result.
                results.append({
                    "logical_date": logical_date,
                    "status": dag_run.status,
                    "run_id": dag_run.run_id
                })

                # Log the final status of this logical date.
                logger.info(
                    "Backfill finished for %s with status %s.",
                    logical_date,
                    dag_run.status
                )

            except Exception:
                # Log the failure while preserving the original exception.
                logger.exception(
                    "Backfill failed for logical date %s.",
                    logical_date
                )

                # Stop processing and pass the error to the caller.
                raise

        # Return the results for all processed or skipped dates.
        return results

    # Run a full backfill over a continuous date range.
    def full_backfill(
        self,
        start_date,
        end_date,
        interval=timedelta(days=1)
    ):
        # Validate the date range and interval.
        self._validate_parameters(start_date, end_date, interval)

        # Generate all logical dates in the requested range.
        logical_dates = list(
            self._generate_logical_dates(
                start_date,
                end_date,
                interval
            )
        )

        # Execute every generated date without skipping successful dates.
        return self._execute_dates(logical_dates, mode="FULL")

    # Run an incremental backfill over a continuous date range.
    def incremental_backfill(
        self,
        start_date,
        end_date,
        interval=timedelta(days=1)
    ):
        # Validate the date range and interval.
        self._validate_parameters(start_date, end_date, interval)

        # Generate all logical dates in the requested range.
        logical_dates = list(
            self._generate_logical_dates(
                start_date,
                end_date,
                interval
            )
        )

        # Execute only dates that do not already have successful runs.
        return self._execute_dates(logical_dates, mode="INCREMENTAL")

    # Run a selective backfill for explicitly chosen logical dates.
    def selective_backfill(self, logical_dates, mode="FULL"):
        # Validate, deduplicate, and sort the selected dates.
        selected_dates = self._validate_logical_dates(logical_dates)

        # Execute only the selected dates using the requested mode.
        return self._execute_dates(selected_dates, mode=mode)
