import importlib
import sys
from pathlib import Path

# lets Python find the "pipeline" folder at the project root
sys.path.append(str(Path(__file__).resolve().parents[1]))

from core.dag_manager import DAG
from core.execution_engine import ExecutionEngine
from core.task import Task
from pipeline.pipeline import PIPELINES, TASKS


def make_function(spec):
    module_name, function_name = spec.func.split(":")

    def run():
        function = getattr(importlib.import_module(module_name), function_name)
        try:
            function(**spec.kwargs)
        except Exception as error:
            if spec.retries:  # the engine only retries ConnectionError / TimeoutError
                raise ConnectionError(str(error)) from error
            raise

    return run


def build_dag(name="batch"):
    dag = DAG(f"maintenance_{name}")
    selected = PIPELINES[name]
    for task_id in selected:
        spec = TASKS[task_id]
        dag.add_task(Task(task_id, make_function(spec), max_retries=spec.retries))
    for task_id in selected:
        for upstream in TASKS[task_id].depends_on:
            if upstream in selected:
                dag.add_dependency(upstream, task_id)
    return dag


if __name__ == "__main__":
    print(ExecutionEngine(build_dag()).execute().status)