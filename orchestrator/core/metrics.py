from prometheus_client import Counter, Gauge, Histogram


# --------------------------------------------------
# DAG METRICS
# --------------------------------------------------

DAG_RUNS_TOTAL = Counter(
    "orchestrator_dag_runs_total",
    "Total number of completed DAG runs",
    ["dag_id", "status"]
)

ACTIVE_DAG_RUNS = Gauge(
    "orchestrator_active_dag_runs",
    "Number of currently active DAG runs"
)


# --------------------------------------------------
# TASK METRICS
# --------------------------------------------------

TASK_EXECUTIONS_TOTAL = Counter(
    "orchestrator_task_executions_total",
    "Total number of completed task executions",
    ["dag_id", "task_id", "status"]
)

TASK_ATTEMPTS_TOTAL = Counter(
    "orchestrator_task_attempts_total",
    "Total number of task attempts",
    ["dag_id", "task_id", "status"]
)

TASK_RETRIES_TOTAL = Counter(
    "orchestrator_task_retries_total",
    "Total number of task retries",
    ["dag_id", "task_id"]
)

TASK_ATTEMPT_DURATION = Histogram(
    "orchestrator_task_attempt_duration_seconds",
    "Duration of individual task attempts in seconds",
    ["dag_id", "task_id"]
)


# --------------------------------------------------
# SCHEDULER METRICS
# --------------------------------------------------

SCHEDULER_RUNNING = Gauge(
    "orchestrator_scheduler_running",
    "Indicates whether the scheduler is running"
)