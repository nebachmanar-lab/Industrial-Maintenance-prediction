
# Import datetime utilities to record execution timestamps.
from datetime import datetime, timezone


# Define the class representing one individual task attempt.
class TaskAttempt:

    # Initialize an attempt with its parent execution and attempt number.
    def __init__(
        self,
        run_id,
        task_id,
        attempt_number,
        task_execution_id=None
    ):

        # Ensure that the DAG run identifier is provided.
        if not run_id:
            raise ValueError("Run ID cannot be empty")

        # Ensure that the task identifier is provided.
        if not task_id:
            raise ValueError("Task ID cannot be empty")

        # Ensure that the attempt number is a positive integer.
        if (
            not isinstance(attempt_number, int)
            or isinstance(attempt_number, bool)
            or attempt_number <= 0
        ):
            raise ValueError("Attempt number must be a positive integer")

        # Store the parent DAG run identifier.
        self.run_id = run_id

        # Store the task identifier.
        self.task_id = task_id

        # Store the database ID of the parent task execution, if available.
        self.task_execution_id = task_execution_id

        # Store the position of this attempt in the retry sequence.
        self.attempt_number = attempt_number

        # Initialize the attempt with PENDING status.
        self.status = "PENDING"

        # Initialize the starting timestamp.
        self.start_time = None

        # Initialize the ending timestamp.
        self.end_time = None

        # Initialize the error information.
        self.error = None

    # Mark the attempt as running and record its start time.
    def start(self):

        # Prevent an attempt from being started more than once.
        if self.status != "PENDING":
            raise ValueError("An attempt can only be started once")

        # Record the current UTC time.
        self.start_time = datetime.now(timezone.utc)

        # Update the attempt status.
        self.status = "RUNNING"

    # Finish the attempt and record its final result.
    def finish(self, status, error=None):

        # Only a running attempt can be finished.
        if self.status != "RUNNING":
            raise ValueError("Only a running attempt can be finished")

        # Accept only the two possible final statuses.
        if status not in ("SUCCESS", "FAILED"):
            raise ValueError("Invalid final attempt status")

        # Record the completion time.
        self.end_time = datetime.now(timezone.utc)

        # Update the final status.
        self.status = status

        # Store the error message, if an error occurred.
        self.error = str(error) if error is not None else None

    # Calculate the duration of this individual attempt.
    @property
    def duration(self):

        # Return None if the attempt has not started.
        if self.start_time is None:
            return None

        # Use the current time if the attempt is still running.
        end = self.end_time or datetime.now(timezone.utc)

        # Return the elapsed time in seconds.
        return (end - self.start_time).total_seconds()
