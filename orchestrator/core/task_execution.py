
"""
This module defines the TaskExecution class.

A TaskExecution represents the execution history
of one task within a specific DAG run.
"""

from datetime import datetime, timezone


class TaskExecution:

    def __init__(self, run_id, task_id):

        if not run_id:
            raise ValueError("Run ID cannot be empty")

        if not task_id:
            raise ValueError("Task ID cannot be empty")

        self.run_id = run_id
        self.task_id = task_id

        self.status = "PENDING"
        self.retry_count = 0

        self.start_time = None
        self.end_time = None

        self.error = None

    def start(self):

        if self.status != "PENDING":
            raise ValueError(
                "A task execution can only be started once"
            )

        self.start_time = datetime.now(timezone.utc)
        self.status = "RUNNING"

    def finish(self, status, error=None):

        if self.status != "RUNNING":
            raise ValueError(
                "Only a running task execution can be finished"
            )

        if status not in ("SUCCESS", "FAILED"):
            raise ValueError(
                "Final status must be SUCCESS or FAILED"
            )

        self.end_time = datetime.now(timezone.utc)
        self.status = status
        self.error = str(error) if error is not None else None

    def record_retry(self):

        if self.status != "RUNNING":
            raise ValueError(
                "A retry can only be recorded during execution"
            )

        self.retry_count += 1

    def block(self):

        if self.status != "PENDING":
            raise ValueError(
                "Only a pending task execution can be blocked"
            )

        now = datetime.now(timezone.utc)

        self.start_time = now
        self.end_time = now
        self.status = "BLOCKED"

    @property
    def duration(self):

        if self.start_time is None:
            return None

        end = self.end_time or datetime.now(timezone.utc)

        return (end - self.start_time).total_seconds()
