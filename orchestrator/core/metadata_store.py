
# Import os to read database configuration from environment variables.
import os

# Import psycopg to communicate with PostgreSQL.
import psycopg

# Import dict_row to retrieve database records as dictionaries.
from psycopg.rows import dict_row

# Import load_dotenv to load configuration from the .env file.
from dotenv import load_dotenv


# Define the class responsible for PostgreSQL metadata persistence.
class MetadataStore:

    # Initialize the database configuration.
    def __init__(self):

        # Load environment variables from the project's .env file.
        load_dotenv()

        # Collect PostgreSQL connection parameters.
        self.db_config = {
            "host": os.getenv("DB_HOST", "localhost"),
            "port": os.getenv("DB_PORT", "5432"),
            "dbname": os.getenv("DB_NAME"),
            "user": os.getenv("DB_USER"),
            "password": os.getenv("DB_PASSWORD") or None,
        }

        # Identify the configuration fields that are mandatory.
        required_fields = ("dbname", "user")

        # Verify that mandatory database settings are provided.
        for field in required_fields:

            # Stop initialization if a required value is missing.
            if not self.db_config[field]:
                raise ValueError(f"Missing database configuration: {field}")

    # Create and return a PostgreSQL connection.
    def _connect(self):

        # Use dictionary rows so database results are easy to access.
        return psycopg.connect(**self.db_config, row_factory=dict_row)

    # Check whether the PostgreSQL server is reachable.
    def test_connection(self):

        # Open a connection and automatically close it afterwards.
        with self._connect() as connection:

            # Create a database cursor.
            with connection.cursor() as cursor:

                # Ask PostgreSQL for its server version.
                cursor.execute("SELECT version();")

                # Return the server version.
                return cursor.fetchone()["version"]

    # Insert or update a DAG run, including its logical date.
    def save_dag_run(self, dag_run):

        # Define the SQL query for saving a DAG run.
        query = """
            INSERT INTO dag_runs (
                run_id, dag_id, logical_date, status, start_time, end_time
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id)
            DO UPDATE SET
                logical_date = EXCLUDED.logical_date,
                status = EXCLUDED.status,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time;
        """

        # Collect the values corresponding to the SQL placeholders.
        values = (
            dag_run.run_id,
            dag_run.dag_id,
            dag_run.logical_date,
            dag_run.status,
            dag_run.start_time,
            dag_run.end_time,
        )

        # Open a connection and execute the query.
        with self._connect() as connection:

            # Create a cursor for executing SQL commands.
            with connection.cursor() as cursor:

                # Save the DAG run in PostgreSQL.
                cursor.execute(query, values)

    # Insert or update a task execution and return its database ID.
    def save_task_execution(self, execution):

        # Define an UPSERT query that returns the task execution ID.
        query = """
            INSERT INTO task_executions (
                run_id, task_id, status, retry_count,
                start_time, end_time, error
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, task_id)
            DO UPDATE SET
                status = EXCLUDED.status,
                retry_count = EXCLUDED.retry_count,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time,
                error = EXCLUDED.error
            RETURNING id;
        """

        # Collect the task execution values.
        values = (
            execution.run_id,
            execution.task_id,
            execution.status,
            execution.retry_count,
            execution.start_time,
            execution.end_time,
            execution.error,
        )

        # Open a database connection.
        with self._connect() as connection:

            # Create a cursor.
            with connection.cursor() as cursor:

                # Execute the insert or update.
                cursor.execute(query, values)

                # Retrieve the database ID of the saved task execution.
                result = cursor.fetchone()

                # Return the ID so individual attempts can reference it.
                return result["id"]

    # Insert or update one individual task attempt.
    def save_task_attempt(self, attempt):

        # Ensure the parent task execution exists in PostgreSQL.
        if attempt.task_execution_id is None:
            raise ValueError(
                "Cannot save an attempt without a task execution ID"
            )

        # Define an UPSERT query for the individual attempt.
        query = """
            INSERT INTO task_attempts (
                task_execution_id,
                attempt_number,
                status,
                start_time,
                end_time,
                error
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (task_execution_id, attempt_number)
            DO UPDATE SET
                status = EXCLUDED.status,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time,
                error = EXCLUDED.error
            RETURNING id;
        """

        # Collect the attempt values.
        values = (
            attempt.task_execution_id,
            attempt.attempt_number,
            attempt.status,
            attempt.start_time,
            attempt.end_time,
            attempt.error,
        )

        # Open a database connection.
        with self._connect() as connection:

            # Create a cursor.
            with connection.cursor() as cursor:

                # Save the attempt.
                cursor.execute(query, values)

                # Retrieve and return the attempt's database ID.
                return cursor.fetchone()["id"]

    # Retrieve all DAG runs, optionally filtered by DAG ID.
    def get_dag_runs(self, dag_id=None):

        # Start with a query that retrieves all DAG runs.
        query = "SELECT * FROM dag_runs"

        # Initialize the SQL parameters.
        values = ()

        # Add a filter when a specific DAG ID is provided.
        if dag_id is not None:
            query += " WHERE dag_id = %s"
            values = (dag_id,)

        # Sort results from newest to oldest.
        query += " ORDER BY created_at DESC"

        # Open a database connection.
        with self._connect() as connection:

            # Create a cursor.
            with connection.cursor() as cursor:

                # Execute the retrieval query.
                cursor.execute(query, values)

                # Return all matching DAG runs.
                return cursor.fetchall()

    # Retrieve task executions belonging to one DAG run.
    def get_task_executions(self, run_id):

        # Define the query that retrieves task executions.
        query = """
            SELECT *
            FROM task_executions
            WHERE run_id = %s
            ORDER BY id;
        """

        # Open a database connection.
        with self._connect() as connection:

            # Create a cursor.
            with connection.cursor() as cursor:

                # Execute the query using the requested run ID.
                cursor.execute(query, (run_id,))

                # Return the matching task executions.
                return cursor.fetchall()

    # Retrieve every attempt belonging to one task execution.
    def get_task_attempts(self, task_execution_id):

        # Join attempts with their parent task execution.
        query = """
            SELECT
                attempts.*,
                executions.task_id
            FROM task_attempts AS attempts
            JOIN task_executions AS executions
                ON attempts.task_execution_id = executions.id
            WHERE attempts.task_execution_id = %s
            ORDER BY attempts.attempt_number;
        """

        # Open a database connection.
        with self._connect() as connection:

            # Create a cursor.
            with connection.cursor() as cursor:

                # Execute the query using the parent execution ID.
                cursor.execute(query, (task_execution_id,))

                # Return attempts in their execution order.
                return cursor.fetchall()

    # Retrieve one specific DAG run using its ID.
    def get_dag_run(self, run_id):

        # Define the query to retrieve the requested DAG run.
        query = """
            SELECT *
            FROM dag_runs
            WHERE run_id = %s;
        """

        # Open a database connection.
        with self._connect() as connection:

            # Create a cursor.
            with connection.cursor() as cursor:

                # Execute the query using the requested run ID.
                cursor.execute(query, (run_id,))

                # Retrieve the matching DAG run.
                return cursor.fetchone()
