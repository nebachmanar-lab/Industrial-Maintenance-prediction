
"""
This module defines the Task class, which represents an individual
unit of work within a workflow.

Each task stores its function, execution status, retry configuration,
backoff configuration and optional timeout.

The constructor validates the task configuration before creating
the Task object.
"""


# --------------------------------------------------
# Default configuration
# --------------------------------------------------

DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_DELAY = 2
DEFAULT_BACKOFF_FACTOR = 2


class Task:

    # Constructor: initializes a new task
    def __init__(
        self,
        task_id,
        function,
        max_retries=None,
        retry_delay=DEFAULT_RETRY_DELAY,
        backoff_factor=DEFAULT_BACKOFF_FACTOR,
        timeout=None
    ):

        # Validate the task ID
        if not task_id:
            raise ValueError("Task ID cannot be empty")

        # Validate that the function can actually be called
        if not callable(function):
            raise ValueError("Task function must be callable")

        # Apply the default retry configuration
        if max_retries is None:
            max_retries = DEFAULT_MAX_RETRIES

        # Validate maximum retries
        if (
            not isinstance(max_retries, int)
            or isinstance(max_retries, bool)
            or max_retries < 0
        ):
            raise ValueError(
                "max_retries must be a non-negative integer"
            )

        # Validate retry delay
        if (
            not isinstance(retry_delay, (int, float))
            or isinstance(retry_delay, bool)
            or retry_delay < 0
        ):
            raise ValueError(
                "retry_delay must be a non-negative number"
            )

        # Validate backoff factor
        if (
            not isinstance(backoff_factor, (int, float))
            or isinstance(backoff_factor, bool)
            or backoff_factor < 1
        ):
            raise ValueError(
                "backoff_factor must be greater than or equal to 1"
            )

        # Validate timeout
        if timeout is not None:
            if (
                not isinstance(timeout, (int, float))
                or isinstance(timeout, bool)
                or timeout <= 0
            ):
                raise ValueError(
                    "timeout must be a positive number or None"
                )

        # Store the task's information
        self.task_id = task_id
        self.function = function

        # Every task starts with PENDING status
        self.status = "PENDING"

        # Store retry configuration
        self.max_retries = max_retries
        self.retry_count = 0

        # Store exponential backoff configuration
        self.retry_delay = retry_delay
        self.backoff_factor = backoff_factor

        # Store execution timeout
        self.timeout = timeout
