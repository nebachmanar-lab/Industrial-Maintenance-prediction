"""
Pipeline definition: the tasks and their dependency order.

This file only DESCRIBES the pipeline. Nothing runs when it is imported, and it does not
import the orchestrator. The orchestrator reads TASKS (or PIPELINES) to learn what to run
and in which order, and calls each task's function.

Contract for every task
  * `func` is "module:function". It can be called with no argument (task.kwargs are optional
    extras), reads from / writes to data_lake/ or PostgreSQL, and RAISES on failure, so the
    orchestrator can mark the task FAILED and skip everything that depends on it.
  * Calling a task twice is safe (idempotent): ingestion/validation/transformation/load skip
    work already done, and prediction replaces its own tables.
  * A task returns a small JSON-friendly summary (dict or list of dicts).

Run everything from the project root, with DATABASE_URL set for the database tasks.

Dependency graph (arrow = "must finish before")

  BATCH   ingest_batch -> validate_batch -> transform_batch -+
                                                             +-> load_batch -+
  SCHEMA  init_schema -----------------------------------+---+               |
                                                         |                   +-> train_models -> evaluate_models
  STREAM  ingest_stream -> validate_stream -> transform_stream -> load_stream |        |
                                                                        |     |        v
                                                                        +-----+--> predict_all

Handy commands (nothing is executed unless you use `run`):
  python -m pipeline.pipeline show            # order of every pipeline
  python -m pipeline.pipeline show batch
  python -m pipeline.pipeline run batch       # run a pipeline in order, locally
"""

import argparse
import importlib
import sys
from dataclasses import dataclass, field


class PipelineDefinitionError(Exception):
    """The task graph is invalid (unknown dependency, cycle...)."""


@dataclass(frozen=True)
class Task:
    id: str
    func: str                                   # "module:function"
    description: str
    depends_on: tuple = ()
    kwargs: dict = field(default_factory=dict)  # optional extra arguments
    retries: int = 0                            # how many times it is safe to retry on failure
    frequency: str = "every_run"                # "every_run" | "on_demand" (see train_models)
    needs: str = ""                             # human note about external requirements


# =============================================================================
# THE TASKS
# =============================================================================

TASKS = {t.id: t for t in [
    # ---- batch path -------------------------------------------------------
    Task("ingest_batch", "pipeline.ingestion:ingest_batch",
         "Copy the raw CSV files into data_lake/raw/batch (SHA-256 idempotent, lineage columns)."),
    Task("validate_batch", "pipeline.validation:validate_batch",
         "Check the batch data against the data contract; bad rows go to quarantine.",
         depends_on=("ingest_batch",)),
    Task("transform_batch", "pipeline.transformation:transform_batch",
         "Clean and standardise the validated batch data and derive features.",
         depends_on=("validate_batch",)),

    # ---- warehouse --------------------------------------------------------
    Task("init_schema", "pipeline.load:init_schema",
         "Create the PostgreSQL schema, tables and views if they do not exist.",
         retries=2, needs="PostgreSQL running, DATABASE_URL set"),
    Task("load_batch", "pipeline.load:load_batch",
         "Load the transformed batch data into PostgreSQL (atomic replace per batch).",
         depends_on=("transform_batch", "init_schema"), retries=2,
         needs="PostgreSQL running, DATABASE_URL set"),

    # ---- stream path ------------------------------------------------------
    Task("ingest_stream", "pipeline.ingestion:ingest_stream",
         "One streaming tick: emit the next micro-batch of each streamable dataset."),
    Task("validate_stream", "pipeline.validation:validate_stream",
         "Validate new stream micro-batches (duplicates and bad events are rejected).",
         depends_on=("ingest_stream",)),
    Task("transform_stream", "pipeline.transformation:transform_stream",
         "Transform new validated stream micro-batches.",
         depends_on=("validate_stream",)),
    Task("load_stream", "pipeline.load:load_stream",
         "Append new stream events to PostgreSQL (duplicates ignored by _event_id).",
         depends_on=("transform_stream", "init_schema"), retries=2,
         needs="PostgreSQL running, DATABASE_URL set"),

    # ---- machine learning -------------------------------------------------
    Task("train_models", "pipeline.ML.training:run_training",
         "Build train/test CSVs from PostgreSQL, train the 3 models, save the .pkl files.",
         depends_on=("load_batch",), frequency="on_demand",
         needs="scikit-learn, joblib; run once, then only to refresh the models"),
    Task("evaluate_models", "pipeline.ML.evaluation:run_evaluation",
         "Write the metrics tables and figures for the report (ml/reports).",
         depends_on=("train_models",), frequency="on_demand", needs="matplotlib"),
    Task("predict_all", "pipeline.prediction:run_prediction",
         "Score the warehouse data with the saved models; write pred_* tables and v_alerts.",
         depends_on=("load_batch", "load_stream", "train_models"), retries=1,
         needs="ml/models/*.pkl must exist (train_models has run at least once)"),
]}


# Named sub-pipelines. Dependencies that are not inside the chosen pipeline are assumed done.
PIPELINES = {
    "batch": ["ingest_batch", "validate_batch", "transform_batch", "init_schema", "load_batch"],
    "stream": ["ingest_stream", "validate_stream", "transform_stream", "init_schema",
               "load_stream"],
    "training": ["train_models", "evaluate_models"],
    "predict": ["predict_all"],
    "full": list(TASKS),
    # what to run on every scheduled cycle once the models exist
    "refresh": ["ingest_batch", "validate_batch", "transform_batch", "init_schema",
                "load_batch", "ingest_stream", "validate_stream", "transform_stream",
                "load_stream", "predict_all"],
}


# =============================================================================
# HELPERS FOR THE ORCHESTRATOR (pure functions, no side effects)
# =============================================================================

def validate_graph(tasks=None):
    """Raise PipelineDefinitionError if a dependency is unknown or the graph has a cycle."""
    tasks = tasks or TASKS
    for t in tasks.values():
        for dep in t.depends_on:
            if dep not in tasks:
                raise PipelineDefinitionError(f"task {t.id!r} depends on unknown task {dep!r}")
    execution_order(list(tasks), tasks)


def execution_order(task_ids, tasks=None):
    """Task ids in a valid execution order (dependencies first); ties keep the listed order.
    Dependencies outside `task_ids` are ignored."""
    tasks = tasks or TASKS
    wanted = list(task_ids)
    for tid in wanted:
        if tid not in tasks:
            raise PipelineDefinitionError(f"unknown task {tid!r}")
    done, order, visiting = set(), [], set()

    def visit(tid):
        if tid in done:
            return
        if tid in visiting:
            raise PipelineDefinitionError(f"dependency cycle through {tid!r}")
        visiting.add(tid)
        for dep in tasks[tid].depends_on:
            if dep in wanted:
                visit(dep)
        visiting.discard(tid)
        done.add(tid)
        order.append(tid)

    for tid in wanted:
        visit(tid)
    return order


def execution_layers(task_ids, tasks=None):
    """Groups of tasks that can run in parallel; each group needs the previous ones."""
    tasks = tasks or TASKS
    remaining = execution_order(task_ids, tasks)
    layers, finished = [], set()
    while remaining:
        layer = [t for t in remaining
                 if all(d in finished or d not in task_ids for d in tasks[t].depends_on)]
        layers.append(layer)
        finished.update(layer)
        remaining = [t for t in remaining if t not in finished]
    return layers


def pipeline_order(name):
    if name not in PIPELINES:
        raise PipelineDefinitionError(f"unknown pipeline {name!r} (choose from {list(PIPELINES)})")
    return execution_order(PIPELINES[name])


def resolve(task_id):
    """Import and return the callable of a task (imports happen only here)."""
    module, _, function = TASKS[task_id].func.partition(":")
    return getattr(importlib.import_module(module), function)


def models_exist():
    """True if all three .pkl files are present (then train_models can be skipped)."""
    from pipeline.ML import training
    return all((training.MODEL_DIR / f"{n}.pkl").exists() for n in training.MODELS)


def run_task(task_id):
    """Run one task the way the orchestrator would. Raises on failure."""
    task = TASKS[task_id]
    return resolve(task_id)(**task.kwargs)


# =============================================================================
# CLI
# =============================================================================

def main():
    parser = argparse.ArgumentParser(description="Pipeline definition")
    sub = parser.add_subparsers(dest="mode", required=True)
    s = sub.add_parser("show", help="print the execution order (nothing is run)")
    s.add_argument("pipeline", nargs="?", default=None, choices=list(PIPELINES))
    r = sub.add_parser("run", help="run a pipeline sequentially on this machine")
    r.add_argument("pipeline", choices=list(PIPELINES))
    args = parser.parse_args()

    validate_graph()
    if args.mode == "show":
        for name in [args.pipeline] if args.pipeline else PIPELINES:
            print(f"\n[{name}]")
            for i, layer in enumerate(execution_layers(PIPELINES[name]), 1):
                for tid in layer:
                    t = TASKS[tid]
                    deps = ", ".join(d for d in t.depends_on) or "-"
                    print(f"  {i}. {tid:16} after: {deps:40} {t.description}")
        return
    for tid in pipeline_order(args.pipeline):
        print(f"--> {tid}")
        try:
            print(run_task(tid))
        except Exception as error:
            print(f"FAILED {tid}: {error}")
            sys.exit(1)


if __name__ == "__main__":
    main()
