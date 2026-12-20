
# Import datetime utilities for date validation and duration calculations.
from datetime import datetime, timezone

# Import the metadata store used to retrieve PostgreSQL records.
from core.metadata_store import MetadataStore


# Define the component responsible for accessing execution history.
class ExecutionHistory:

    # Initialize the history manager with an optional metadata store.
    def __init__(self, metadata_store=None):

        # Reuse the supplied store or create a new one.
        self.metadata_store = metadata_store or MetadataStore()

    # Validate that a date is a timezone-aware datetime object.
    @staticmethod
    def _validate_datetime(value, parameter_name):

        # Reject values that are not datetime objects.
        if not isinstance(value, datetime):
            raise TypeError(f"{parameter_name} must be a datetime object")

        # Reject dates without timezone information.
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{parameter_name} must be timezone-aware")

    # Retrieve all DAG runs, optionally filtered by DAG ID.
    def get_runs(self, dag_id=None):

        # Delegate the database retrieval to MetadataStore.
        return self.metadata_store.get_dag_runs(dag_id)

    # Retrieve one DAG run using its run ID.
    def get_run(self, run_id):

        # Retrieve all DAG runs.
        runs = self.metadata_store.get_dag_runs()

        # Search for the requested run.
        for run in runs:

            # Compare IDs as strings to handle UUID objects.
            if str(run["run_id"]) == str(run_id):

                # Return the matching run.
                return run

        # Raise an error if the run does not exist.
        raise LookupError(f"No DAG run found with ID '{run_id}'")

    # Retrieve DAG runs associated with a specific logical date.
    def get_runs_by_logical_date(self, logical_date, dag_id=None):

        # Validate the supplied logical date.
        self._validate_datetime(logical_date, "logical_date")

        # Retrieve runs, optionally restricted to one DAG.
        runs = self.get_runs(dag_id)

        # Keep runs whose logical date matches the requested date.
        return [
            run for run in runs
            if run["logical_date"] == logical_date
        ]

    # Retrieve DAG runs within a logical-date interval.
    def get_runs_by_date_range(
        self,
        start_date,
        end_date,
        dag_id=None
    ):

        # Validate both boundaries.
        self._validate_datetime(start_date, "start_date")
        self._validate_datetime(end_date, "end_date")

        # Reject an invalid date interval.
        if start_date > end_date:
            raise ValueError("start_date cannot be later than end_date")

        # Retrieve the relevant DAG runs.
        runs = self.get_runs(dag_id)

        # Keep runs whose logical dates fall within the interval.
        # Both boundaries are inclusive.
        matching_runs = [
            run for run in runs
            if start_date <= run["logical_date"] <= end_date
        ]

        # Sort results by logical date.
        return sorted(
            matching_runs,
            key=lambda run: run["logical_date"]
        )

    # Retrieve all task executions belonging to a DAG run.
    def get_task_executions(self, run_id):

        # Verify that the requested DAG run exists.
        self.get_run(run_id)

        # Retrieve its task execution records.
        return self.metadata_store.get_task_executions(run_id)

    # Retrieve all failed DAG runs.
    def get_failed_runs(self, dag_id=None):

        # Retrieve the requested DAG runs.
        runs = self.get_runs(dag_id)

        # Keep only runs with FAILED status.
        return [
            run for run in runs
            if run["status"] == "FAILED"
        ]

    # Retrieve all attempts for one run or for one specific task.
    def get_task_attempts(self, run_id, task_id=None):

        # Retrieve all task executions belonging to this DAG run.
        tasks = self.get_task_executions(run_id)

        # Initialize the collection of attempt records.
        attempts = []

        # Iterate over the task executions.
        for task in tasks:

            # Skip tasks that do not match the requested task ID.
            if task_id is not None and task["task_id"] != task_id:
                continue

            # Retrieve attempts using the parent database ID.
            task_attempts = self.metadata_store.get_task_attempts(
                task["id"]
            )

            # Add the retrieved attempts to the result.
            attempts.extend(task_attempts)

        # Return the attempts in task execution order.
        return attempts

    # Retrieve a DAG run together with its task executions.
    def get_run_details(self, run_id):

        # Retrieve the main DAG run record.
        run = self.get_run(run_id)

        # Retrieve all associated task executions.
        tasks = self.get_task_executions(run_id)

        # Return both types of records together.
        return {
            "run": run,
            "tasks": tasks
        }

    # Calculate a duration using two timestamps.
    @staticmethod
    def _calculate_duration(start_time, end_time):

        # Return None when the starting time is unavailable.
        if start_time is None:
            return None

        # Use the current UTC time for unfinished executions.
        if end_time is None:
            end_time = datetime.now(timezone.utc)

        # Return the elapsed time in seconds.
        return (end_time - start_time).total_seconds()

    # Generate a readable report for a specific DAG run.
    def format_run(self, run_id):

        # Retrieve the DAG run and its task executions.
        details = self.get_run_details(run_id)

        # Extract the DAG run record.
        run = details["run"]

        # Extract the task execution records.
        tasks = details["tasks"]

        # Calculate the complete DAG execution duration.
        duration = self._calculate_duration(
            run["start_time"],
            run["end_time"]
        )

        # Initialize the report with DAG run information.
        lines = [
            "\n========== DAG EXECUTION HISTORY ==========",
            f"DAG ID: {run['dag_id']}",
            f"Run ID: {run['run_id']}",
            f"Logical date: {run['logical_date']}",
            f"Status: {run['status']}",
            f"Start time: {run['start_time']}",
            f"End time: {run['end_time']}",
            f"Duration: {duration:.2f} seconds"
            if duration is not None
            else "Duration: Not available",
            "",
            "========== TASK EXECUTIONS =========="
        ]

        # Handle DAG runs that contain no task executions.
        if not tasks:
            lines.append("No task executions found.")

        # Display every task execution.
        for task in tasks:

            # Calculate the overall duration of this task execution.
            task_duration = self._calculate_duration(
                task["start_time"],
                task["end_time"]
            )

            # Add the task's general information to the report.
            lines.extend([
                f"\nTask ID: {task['task_id']}",
                f"Status: {task['status']}",
                f"Retries: {task['retry_count']}",
                f"Duration: {task_duration:.2f} seconds"
                if task_duration is not None
                else "Duration: Not available",
                f"Error: {task['error'] or 'None'}"
            ])

            # Retrieve all attempts for the current task.
            attempts = self.metadata_store.get_task_attempts(
                task["id"]
            )

            # Add a section for individual attempts.
            lines.append("  --- ATTEMPT HISTORY ---")

            # Handle tasks that have no attempt records.
            if not attempts:
                lines.append("  No attempt records found.")

            # Display each individual attempt.
            for attempt in attempts:

                # Calculate the duration of this attempt.
                attempt_duration = self._calculate_duration(
                    attempt["start_time"],
                    attempt["end_time"]
                )

                # Add the attempt details to the report.
                lines.extend([
                    f"  Attempt: {attempt['attempt_number']}",
                    f"  Status: {attempt['status']}",
                    f"  Duration: {attempt_duration:.2f} seconds"
                    if attempt_duration is not None
                    else "  Duration: Not available",
                    f"  Error: {attempt['error'] or 'None'}"
                ])

        # Add the closing separator.
        lines.append("\n==========================================")

        # Return the complete report as a string.
        return "\n".join(lines)
