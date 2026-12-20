
import time

from core.task import Task
from core.dag_manager import DAG
from core.execution_engine import ExecutionEngine


# --------------------------------------------------
# Shared task functions
# --------------------------------------------------

def extract_data():
    print("Extracting sensor data...")


def transform_data():
    print("Transforming sensor data...")


def load_data():
    print("Loading data into database...")


def generate_report():
    print("Generating independent report...")


# --------------------------------------------------
# Helper function: create and execute a test DAG
# --------------------------------------------------

def run_test(
    test_name,
    validate_function,
    max_retries=None,
    retry_delay=0.1,
    backoff_factor=2,
    timeout=None
):

    print("\n" + "=" * 55)
    print(test_name)
    print("=" * 55)

    # Create the validation task
    validate_task = Task(
        "validate",
        validate_function,
        max_retries=max_retries,
        retry_delay=retry_delay,
        backoff_factor=backoff_factor,
        timeout=timeout
    )

    # Create the other tasks
    extract_task = Task("extract", extract_data)
    transform_task = Task("transform", transform_data)
    load_task = Task("load", load_data)
    report_task = Task("generate_report", generate_report)

    # Create a new DAG
    dag = DAG("predictive_maintenance")

    # Register all tasks
    dag.add_task(extract_task)
    dag.add_task(validate_task)
    dag.add_task(transform_task)
    dag.add_task(load_task)
    dag.add_task(report_task)

    # Define dependencies
    dag.add_dependency("extract", "validate")
    dag.add_dependency("validate", "transform")
    dag.add_dependency("transform", "load")

    # Execute the workflow
    engine = ExecutionEngine(dag)
    engine.execute()

    # Display execution summary
    print("\n--- TASK EXECUTION SUMMARY ---")

    for task_id, task in dag.tasks.items():

        print(
            f"{task_id}: {task.status} "
            f"(Retries: {task.retry_count})"
        )


# --------------------------------------------------
# TEST 1: Temporary error followed by success
# --------------------------------------------------

attempts_test_1 = 0


def validate_test_1():

    global attempts_test_1
    attempts_test_1 += 1

    print(f"Validation attempt: {attempts_test_1}")

    if attempts_test_1 < 3:
        raise ConnectionError("Temporary network problem")

    print("Validation successful!")


# --------------------------------------------------
# TEST 2: Permanent error
# --------------------------------------------------

def validate_test_2():

    print("Validating sensor data...")
    raise ValueError("Invalid sensor data")


# --------------------------------------------------
# TEST 3: Temporary error with no retries allowed
# --------------------------------------------------

def validate_test_3():

    print("Connecting to database...")
    raise TimeoutError("Database connection timed out")


# --------------------------------------------------
# TEST 4: Task exceeds its timeout
# --------------------------------------------------

def validate_test_4():

    print(
        "Starting a long-running operation...",
        flush=True
    )

    time.sleep(5)

    print("Operation completed!", flush=True)


# --------------------------------------------------
# RUN ALL FOUR TESTS
# --------------------------------------------------

if __name__ == "__main__":

    # Test 1: Retry twice, then succeed
    run_test(
        "TEST 1 - Temporary error followed by success",
        validate_test_1,
        retry_delay=0.1,
        backoff_factor=2
    )

    # Test 2: Permanent error, no retry
    run_test(
        "TEST 2 - Permanent error",
        validate_test_2
    )

    # Test 3: Temporary error, but retries disabled
    run_test(
        "TEST 3 - No retries allowed",
        validate_test_3,
        max_retries=0
    )

    # Test 4: Timeout followed by one retry
    run_test(
        "TEST 4 - Task timeout",
        validate_test_4,
        max_retries=1,
        retry_delay=0.1,
        backoff_factor=2,
        timeout=2
    )
