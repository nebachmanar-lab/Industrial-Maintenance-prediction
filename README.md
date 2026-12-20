# Custom Data Orchestrator — Predictive Maintenance

A lightweight Python-based data orchestrator developed for the **Industrial Predictive Maintenance** semester project.

The orchestrator defines and executes Directed Acyclic Graphs (DAGs), manages task dependencies, schedules recurring workflows, stores execution history in PostgreSQL, exposes a REST API, and publishes Prometheus metrics for monitoring through Grafana.

> **Scope:** This README documents the orchestrator component. The industrial sensor ingestion, data transformations, anomaly detection, and predictive-maintenance dashboard are separate pipeline components that will be integrated with it.

---

## Table of contents

- [Features](#features)
- [Architecture](#architecture)
- [Project structure](#project-structure)
- [Requirements](#requirements)
- [Configuration](#configuration)
- [Database](#database)
- [Run the API and scheduler](#run-the-api-and-scheduler)
- [API endpoints](#api-endpoints)
- [Monitoring with Prometheus and Grafana](#monitoring-with-prometheus-and-grafana)
- [Prometheus metrics](#prometheus-metrics)
- [Run tests and examples](#run-tests-and-examples)
- [Current demo workflow](#current-demo-workflow)
- [Notes and limitations](#notes-and-limitations)

---

## Features

- **DAG management:** define workflows as tasks connected by dependencies.
- **Dependency resolution:** execute tasks in dependency order.
- **Automatic scheduling:** register DAGs for recurring execution.
- **Execution history:** track DAG runs, task executions, and individual task attempts.
- **PostgreSQL persistence:** save execution metadata and retrieve run history.
- **Retry and timeout handling:** manage task failures and execution limits.
- **Recovery and backfill:** resume interrupted work and rerun historical periods.
- **REST API:** inspect DAGs, trigger or pause workflows, review runs, and request backfills.
- **Monitoring:** expose orchestrator metrics for Prometheus and visualize them in Grafana.
- **Logging:** write execution logs to the console and `logs/orchestrator.log`.

---

## Architecture

```text
                         ┌──────────────────────┐
                         │       FastAPI        │
                         │     REST API         │
                         └──────────┬───────────┘
                                    │
                                    ▼
┌────────────────┐       ┌──────────────────────┐
│    Scheduler   │──────▶│   Execution Engine   │
└────────────────┘       └──────────┬───────────┘
                                    │
                                    ▼
                         ┌──────────────────────┐
                         │   DAG / Tasks        │
                         │ Dependency Resolver  │
                         └──────────┬───────────┘
                                    │
                    ┌───────────────┴────────────────┐
                    ▼                                ▼
          ┌──────────────────┐             ┌──────────────────┐
          │    PostgreSQL    │             │ Prometheus       │
          │ Execution history│             │ Metrics scraping │
          └──────────────────┘             └────────┬─────────┘
                                                    ▼
                                            ┌──────────────────┐
                                            │     Grafana      │
                                            │ Monitoring UI    │
                                            └──────────────────┘
```

### Main components

| Component | Responsibility |
|---|---|
| `Task` | Represents an individual operation in a workflow. |
| `DAG` | Groups tasks and defines their dependencies. |
| `DependencyResolver` | Determines which tasks are ready to execute. |
| `ExecutionEngine` | Executes tasks and manages execution state, attempts, retries, and persistence. |
| `Scheduler` | Registers DAGs and launches them according to their schedules. |
| `BackfillManager` | Handles historical workflow executions. |
| `MetadataStore` | Persists DAG runs, task executions, and attempts in PostgreSQL. |
| `FastAPI` | Exposes the orchestrator through HTTP endpoints. |
| `metrics.py` | Defines Prometheus metrics for orchestrator monitoring. |

---

## Project structure

The repository uses an outer project folder and an inner Python application folder:

```text
project-root/
│
├── docker-compose.yml
├── prometheus.yml
├── README.md
│
└── orchestrator/
    ├── api/
    │   ├── main.py
    │   ├── routes.py
    │   └── schemas.py
    │
    ├── core/
    │   ├── backfill_manager.py
    │   ├── dag_manager.py
    │   ├── dag_run.py
    │   ├── dependency_resolver.py
    │   ├── execution_engine.py
    │   ├── execution_history.py
    │   ├── metadata_store.py
    │   ├── metrics.py
    │   ├── scheduler.py
    │   ├── task.py
    │   ├── task_attempt.py
    │   ├── task_execution.py
    │   └── task_manager.py
    │
    ├── examples/
    └── tests/
```

The `docker-compose.yml` and `prometheus.yml` files are located at the project root, alongside the inner `orchestrator/` application directory.

---

## Requirements

- Python 3.10 or newer
- PostgreSQL
- Docker Desktop with the Docker Compose plugin (for Prometheus and Grafana)
- Git

### Python dependencies

The application uses the following packages:

```bash
pip install fastapi "uvicorn[standard]" psycopg[binary] python-dotenv prometheus-client
```

If the project already has a virtual environment named `.pipeline`, activate it before installing dependencies.

**Windows PowerShell:**

```powershell
.\.pipeline\Scripts\Activate.ps1
```

---

## Configuration

Create a `.env` file in the project root (the outer folder) or in the location from which the application loads its environment variables.

Use the following variables:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=your_database_name
DB_USER=your_database_user
DB_PASSWORD=your_database_password
```

Replace the example values with your local PostgreSQL connection details.

Do not commit `.env` files or database credentials to Git.

---

## Database

PostgreSQL stores the orchestrator's execution metadata in three tables:

| Table | Purpose |
|---|---|
| `dag_runs` | One record for each DAG run. |
| `task_executions` | One record for each task execution within a DAG run. |
| `task_attempts` | Individual attempts made while executing a task. |

The metadata store uses UPSERT operations to update existing execution records rather than creating duplicate logical records.

The database must be available and the required tables must exist before starting the API. Use the database schema/migration files maintained by the project if available.

---

## Run the API and scheduler

Open a terminal at the **outer project root**, then move into the inner Python application directory:

```powershell
cd orchestrator
```

Activate the virtual environment if it is stored in the outer project root:

```powershell
..\.pipeline\Scripts\Activate.ps1
```

Start the FastAPI application:

```bash
uvicorn api.main:app --reload
```

The API is available at:

- API base URL: `http://127.0.0.1:8000`
- Interactive Swagger documentation: `http://127.0.0.1:8000/docs`
- ReDoc documentation: `http://127.0.0.1:8000/redoc`
- Health check: `http://127.0.0.1:8000/health`
- Prometheus metrics: `http://127.0.0.1:8000/metrics`

The scheduler starts with the FastAPI application and stops during application shutdown. In the current demonstration configuration, the `predictive_maintenance` DAG is scheduled every **5 seconds**.

For the current implementation, run Uvicorn with a single worker because the scheduler and its state are held in the application process.

---

## API endpoints

The API currently provides endpoints for:

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/health` | Check API health. |
| `GET` | `/dags` | List registered DAGs. |
| `GET` | `/dags/{dag_id}` | Retrieve information about a DAG. |
| `POST` | `/dags/{dag_id}/trigger` | Trigger a DAG run. |
| `POST` | `/dags/{dag_id}/pause` | Pause scheduled execution of a DAG. |
| `POST` | `/dags/{dag_id}/resume` | Resume scheduled execution of a DAG. |
| `GET` | `/runs` | List DAG runs. |
| `GET` | `/runs/{run_id}` | Retrieve details about a DAG run. |
| `POST` | `/dags/{dag_id}/backfill` | Request a historical backfill. |
| `GET` | `/metrics` | Expose Prometheus metrics. |

Check `/docs` for the exact request parameters and response schemas supported by the running version.

---

## Monitoring with Prometheus and Grafana

Prometheus and Grafana are launched with Docker Compose from the **outer project root**.

### 1. Start the monitoring services

Make sure Docker Desktop is running, then execute:

```bash
docker compose up -d
```

Check the containers:

```bash
docker compose ps
```

### 2. Open the monitoring interfaces

- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`

### 3. Check Prometheus scraping

In Prometheus, open **Status → Targets** and verify that the `orchestrator` target is **UP**.

The Prometheus configuration scrapes the API metrics endpoint through:

```yaml
global:
  scrape_interval: 5s

scrape_configs:
  - job_name: "orchestrator"
    metrics_path: /metrics
    static_configs:
      - targets: ["host.docker.internal:8000"]
```

The FastAPI application must be running for Prometheus to scrape its metrics.

### 4. Configure Grafana

1. Open Grafana at `http://localhost:3000`.
2. Add a **Prometheus** data source.
3. Set the Prometheus server URL to:

   ```text
   http://prometheus:9090
   ```

4. Save and test the data source.
5. Create a dashboard and add panels using the PromQL queries below.

### 5. Dashboard panels

The orchestrator monitoring dashboard contains six planned panels:

| Panel | Visualization | PromQL query |
|---|---|---|
| Total DAG Runs | Stat | `sum(orchestrator_dag_runs_total)` |
| Active DAG Runs | Stat | `orchestrator_active_dag_runs` |
| Task Executions by Status | Bar chart | `sum by (status) (orchestrator_task_executions_total)` |
| Total Task Retries | Stat | `sum(orchestrator_task_retries_total) or vector(0)` |
| Scheduler Status | Stat | `orchestrator_scheduler_running` |
| Average Task Duration by Task | Time series | See query below |

Average task duration over the last five minutes, grouped by task:

```promql
sum by (task_id) (rate(orchestrator_task_attempt_duration_seconds_sum[5m]))
/
sum by (task_id) (rate(orchestrator_task_attempt_duration_seconds_count[5m]))
```

For the Scheduler Status panel:

- `1` means the scheduler is running.
- `0` means the scheduler is stopped.

A metric may return **No data** if its labelled time series has not yet been created. For counters that have not recorded an event (such as retries), `or vector(0)` can make a Stat panel display zero instead.

---

## Prometheus metrics

The application exposes the following custom metrics:

| Metric | Type | Labels | Description |
|---|---|---|---|
| `orchestrator_dag_runs_total` | Counter | `dag_id`, `status` | Number of DAG runs by status. |
| `orchestrator_active_dag_runs` | Gauge | — | Number of active DAG runs. |
| `orchestrator_task_executions_total` | Counter | `dag_id`, `task_id`, `status` | Number of logical task executions by status. |
| `orchestrator_task_attempts_total` | Counter | `dag_id`, `task_id`, `status` | Number of individual task attempts by status. |
| `orchestrator_task_retries_total` | Counter | `dag_id`, `task_id` | Number of task retries. |
| `orchestrator_task_attempt_duration_seconds` | Histogram | `dag_id`, `task_id` | Duration of individual task attempts. |
| `orchestrator_scheduler_running` | Gauge | — | Scheduler state: running (`1`) or stopped (`0`). |

Prometheus may also expose its own Python and process metrics. These are separate from the custom orchestrator metrics.

---

## Run tests and examples

The repository contains test modules and example scripts for DAGs, dependencies, execution history, persistence, scheduling, recovery, retries, and backfills.

Run the test suite from the appropriate project environment:

```bash
pytest
```

To run a specific test module:

```bash
pytest path/to/test_file.py -v
```

Run example scripts individually from the application directory when their dependencies and database configuration are available.

---

## Current demo workflow

The current demonstration DAG is named `predictive_maintenance` and contains three sequential tasks:

```text
fetch_data
    │
    ▼
validate_data
    │
    ▼
store_data
```

The demo illustrates task dependencies, scheduled execution, metadata persistence, and monitoring. Its task functions are placeholders for the actual industrial data pipeline, which will be integrated as the project evolves.

---

## Notes and limitations

- The Grafana dashboard described here monitors the **orchestrator**, not the condition of industrial machines.
- The future predictive-maintenance dashboard should display machine measurements, anomaly results, and estimated failure risk. It is a separate application-level visualization.
- The current scheduler is process-local. Use one Uvicorn worker for this implementation; multiple workers would create separate scheduler instances.
- Prometheus metrics are process-local as well. If the application is later deployed with multiple worker processes or replicas, the metrics architecture will need to be adapted.
- Keep credentials in environment variables and never commit `.env` files.
- The monitoring stack requires the FastAPI application to be running and reachable at the configured Prometheus scrape target.

---

## Project objective

The goal is to build a reliable and extensible orchestration layer for an industrial predictive-maintenance data pipeline. The orchestrator focuses on workflow execution, scheduling, persistence, recovery, and observability, while the data pipeline performs ingestion, validation, transformation, and predictive analysis.
