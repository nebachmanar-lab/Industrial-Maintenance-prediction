
# Import datetime utilities for timestamps and timezone-aware dates.
from datetime import datetime, timezone

# Import uuid4 to generate a unique identifier for every DAG run.
from uuid import uuid4


# Define the class representing one execution of a DAG.
class DAGRun:

    # Initialize a DAG run with its identifier and optional logical date.
    def __init__(self, dag_id, logical_date=None):

        # Reject an empty DAG identifier.
        if not dag_id:
            raise ValueError("DAG ID cannot be empty")

        # Use the current UTC time when no logical date is provided.
        if logical_date is None:
            logical_date = datetime.now(timezone.utc)

        # Ensure the logical date is a datetime object.
        if not isinstance(logical_date, datetime):
            raise TypeError("Logical date must be a datetime object")

        # Reject dates without timezone information.
        if logical_date.tzinfo is None or logical_date.utcoffset() is None:
            raise ValueError("Logical date must be timezone-aware")

        # Generate a unique identifier for this execution.
        self.run_id = str(uuid4())

        # Store the identifier of the DAG being executed.
        self.dag_id = dag_id

        # Store the historical date represented by this execution.
        self.logical_date = logical_date

        # Initialize the execution status.
        self.status = "PENDING"

        # Initialize the actual execution timestamps.
        self.start_time = None
        self.end_time = None

    # Mark the DAG run as started.
    def start(self):

        # A DAG run can only start once.
        if self.status != "PENDING":
            raise ValueError("A DAG run can only be started once")

        # Record the actual start time in UTC.
        self.start_time = datetime.now(timezone.utc)

        # Update the execution status.
        self.status = "RUNNING"

    # Mark the DAG run as completed.
    def finish(self, status):

        # Only a running DAG can be finalized.
        if self.status != "RUNNING":
            raise ValueError("Only a running DAG can be finished")

        # Accept only the two supported final statuses.
        if status not in ("SUCCESS", "FAILED"):
            raise ValueError("Final status must be SUCCESS or FAILED")

        # Record the actual completion time in UTC.
        self.end_time = datetime.now(timezone.utc)

        # Update the final execution status.
        self.status = status

    # Calculate the actual execution duration.
    @property
    def duration(self):

        # Return None if execution has not started.
        if self.start_time is None:
            return None

        # Use the current time if execution is still running.
        end = self.end_time or datetime.now(timezone.utc)

        # Return the elapsed execution time in seconds.
        return (end - self.start_time).total_seconds()
