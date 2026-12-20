
# Import datetime to verify the logical dates returned by the database.
from datetime import datetime

# Import the execution history component.
from core.execution_history import ExecutionHistory


def main():

    # Initialize the execution history using the existing database configuration.
    history = ExecutionHistory()

    # Retrieve all runs belonging to the predictive maintenance DAG.
    runs = history.get_runs("predictive_maintenance")

    # Stop the test if the database contains no runs.
    if not runs:
        print("No DAG runs found. Execute the DAG before testing logical dates.")
        return

    # Extract the logical dates from the retrieved runs.
    logical_dates = [
        run["logical_date"]
        for run in runs
        if run["logical_date"] is not None
    ]

    # Verify that at least one run has a logical date.
    if not logical_dates:
        print("No logical dates found in the database.")
        return

    # Verify that logical dates are timezone-aware datetime objects.
    for logical_date in logical_dates:
        assert isinstance(logical_date, datetime), (
            "Logical date must be a datetime object."
        )
        assert logical_date.tzinfo is not None, (
            "Logical date must include timezone information."
        )

    print("\n========== TEST 1: EXACT LOGICAL DATE ==========")

    # Select the logical date of the most recent run.
    selected_date = logical_dates[0]

    # Retrieve runs matching that exact logical date.
    matching_runs = history.get_runs_by_logical_date(
        selected_date,
        dag_id="predictive_maintenance"
    )

    # Verify that the selected date returns at least one run.
    assert matching_runs, "No runs found for the selected logical date."

    # Verify that every returned run has the requested logical date.
    for run in matching_runs:
        assert run["logical_date"] == selected_date

    print(f"Logical date: {selected_date}")
    print(f"Matching runs: {len(matching_runs)}")
    print("Exact logical date filtering: PASSED")

    print("\n========== TEST 2: LOGICAL DATE RANGE ==========")

    # Determine the earliest and latest logical dates in the database.
    start_date = min(logical_dates)
    end_date = max(logical_dates)

    # Retrieve runs whose logical dates fall within the selected range.
    range_runs = history.get_runs_by_date_range(
        start_date,
        end_date,
        dag_id="predictive_maintenance"
    )

    # Verify that the returned runs belong to the requested date range.
    for run in range_runs:
        assert start_date <= run["logical_date"] <= end_date

    # Verify that the range query retrieves the expected existing runs.
    expected_run_ids = {
        run["run_id"]
        for run in runs
        if start_date <= run["logical_date"] <= end_date
    }

    actual_run_ids = {
        run["run_id"]
        for run in range_runs
    }

    assert expected_run_ids == actual_run_ids, (
        "The date range query returned unexpected results."
    )

    print(f"Start date: {start_date}")
    print(f"End date: {end_date}")
    print(f"Runs found: {len(range_runs)}")
    print("Logical date range filtering: PASSED")

    # Confirm that both filtering tests completed successfully.
    print("\nALL LOGICAL DATE FILTERING TESTS PASSED.")


# Execute the test only when this file is run directly.
if __name__ == "__main__":
    main()
